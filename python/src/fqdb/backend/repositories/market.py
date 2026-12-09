"""Offline market reads select one verified source per trading day."""

from __future__ import annotations

from bisect import bisect_left
from collections import Counter
from contextlib import ExitStack, closing
from datetime import date

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from fqdb.backend.query_rules import check_dates, probe_price_index, selection
from fqdb.backend.spring import manage
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.planning.planner import package_dates
from fqdb.schema.digest import readable_contract_hashes
from fqdb.publish.paths import resolve_file
from fqdb.schema.market import arrow_schema
from fqdb.schema.trading_days import minute_day_groups
from fqdb.util import FQDBError, day, safe_path
from fqdb.validation.files import parquet_days
from .query import MissingDataError, MissingPackageError


def _unchanged(path, evidence):
    try:
        stat = path.stat()
    except FileNotFoundError:
        return False
    return stat.st_mtime_ns == evidence["mtime_ns"] and stat.st_size == evidence["size"]


def _market_parquet(path, physical):
    try:
        parquet = pq.ParquetFile(path)
    except (ValueError, OSError) as exc:
        raise MissingDataError(f"Invalid Parquet package {path}: {exc}; run check explicitly") from exc
    if not parquet.schema_arrow.remove_metadata().equals(physical):
        parquet.close()
        raise MissingDataError(f"Physical column order/types differ from market contract: {path}")
    return parquet


def _sparse_groups(parquet, entry, frequency, first, last, *, ordered_mixed_groups=None):
    if frequency == "1d":
        return parquet_days(parquet, first, last, ordered_mixed_groups=ordered_mixed_groups)
    groups = minute_day_groups(parquet, entry.start, entry.end)
    return (
        None
        if groups is None
        else {trading_day: indexes for trading_day, indexes in groups.items() if first <= trading_day <= last}
    )


def local_sparse_package_dates(store, descriptor, frequency, active, first=None, last=None):
    """Read footer or row-group dates only for sparse files requested by the planner."""
    physical = arrow_schema(descriptor.for_frequency(frequency))
    observed = {}
    for entry, evidence in active:
        path = resolve_file(store.root, entry, immutable=True)
        dates = {}
        visible = safe_path(store.root, entry.file)
        if _unchanged(visible, evidence) and _unchanged(path, evidence):
            with _market_parquet(path, physical) as parquet:
                dates = _sparse_groups(parquet, entry, frequency, first or entry.start, last or entry.end) or {}
            if _unchanged(visible, evidence) and _unchanged(path, evidence):
                observed[entry.info_hash] = sorted(dates)
    return observed


def local_sparse_dates(store, descriptor, frequency, active):
    dates = local_sparse_package_dates(store, descriptor, frequency, ((e, s) for e, s in active if e.sparse))
    return set().union(*dates.values()) if dates else set()


def _verify_row_groups(parquet, groups, entry, trading_day):
    if (
        not groups
        or len(groups) != len(set(groups))
        or any(not isinstance(g, int) or g < 0 or g >= parquet.num_row_groups for g in groups)
    ):
        raise MissingDataError(f"Missing or invalid trading-day row-group index: {entry.file}, {trading_day}")


def _day_readers(chosen, sparse_groups, physical):
    """Reuse archive footers across a run of dates without retaining every day file."""
    with ExitStack() as reader:
        current = None
        for d, (entry, path) in chosen.items():
            if path != current:
                reader.close()
                parquet = reader.enter_context(_market_parquet(path, physical))
                current = path
            groups = sparse_groups[entry.info_hash].get(d) if entry.sparse else entry.day_groups.get(d)
            _verify_row_groups(parquet, groups, entry, d)
            yield d, entry, parquet, groups


def _instrument_groups(parquet, groups, sorted_ids):
    """Skip row groups whose instrument statistics exclude every requested code."""
    if not sorted_ids:
        return groups
    column = parquet.schema.names.index("instrument")
    matches = []
    for group in groups:
        stats = parquet.metadata.row_group(group).column(column).statistics
        if stats and stats.has_min_max:
            idx = bisect_left(sorted_ids, stats.min)
            if idx == len(sorted_ids) or sorted_ids[idx] > stats.max:
                continue
        matches.append(group)
    return matches


class _DailyGroupReader:
    """Stream a physically date-sorted, multi-day group across successive dates."""

    def __init__(self):
        self.key = None

    def batches(self, parquet, groups, day, columns, ordered_mixed):
        if not ordered_mixed:
            yield from parquet.iter_batches(batch_size=65536, row_groups=groups, columns=columns)
            return
        day_number = date.fromisoformat(day).toordinal() - date(1970, 1, 1).toordinal()
        for group in groups:
            if group not in ordered_mixed:
                yield from parquet.iter_batches(batch_size=65536, row_groups=[group], columns=columns)
                continue
            key = (parquet, group)
            if key != self.key:
                self.key = key
                self.stream = parquet.iter_batches(batch_size=65536, row_groups=[group], columns=columns)
                self._advance()
            while self.batch is not None:
                left = self.dates.searchsorted(day_number)
                right = self.dates.searchsorted(day_number, side="right")
                if right > left:
                    yield self.batch.slice(left, right - left)
                if right < self.batch.num_rows:
                    break
                self._advance()

    def _advance(self):
        self.batch = next(self.stream, None)
        if self.batch is not None:
            self.dates = self.batch.column("trading_date").cast(pa.int32()).to_numpy()


def _all_instrument_page(chosen, sparse_groups, physical, frequency, selected, bounds, limit, offset):
    """Read at most one page and its look-ahead row from verified day groups."""
    time_bounds = [
        pa.scalar(int(bound.asm8.view("i8")), type=pa.timestamp(bound.unit, str(bound.tz)))
        if bound is not None else None
        for bound in bounds
    ]
    filter_time = any(bound is not None for bound in time_bounds)
    batches = []
    remaining = limit + 1

    def page():
        frame = pa.Table.from_batches(batches).slice(0, limit).to_pandas() if batches else pd.DataFrame(columns=selected)
        return frame, remaining == 0

    with closing(_day_readers(chosen, sparse_groups, physical)) as readers:
        for d, entry, parquet, groups in readers:
            trading_day = date.fromisoformat(d)
            date_index = parquet.schema.names.index("trading_date") if entry.sparse and frequency == "1d" else None

            for group in groups:
                metadata = parquet.metadata.row_group(group)
                filter_day = False
                if date_index is not None:
                    stats = metadata.column(date_index).statistics
                    filter_day = not (stats and stats.has_min_max and stats.min == stats.max == trading_day
                                      and stats.null_count == 0)
                if not filter_day and not filter_time and offset >= metadata.num_rows:
                    offset -= metadata.num_rows
                    continue
                columns = list(dict.fromkeys(selected + (["trading_date"] if filter_day else [])
                                             + (["datetime"] if filter_time else [])))
                batch_size = min(65536, max(4096 if filter_day or filter_time else 1, offset + remaining))
                for batch in parquet.iter_batches(batch_size=batch_size, row_groups=[group], columns=columns):
                    if filter_day:
                        batch = batch.filter(pc.equal(batch.column("trading_date"), trading_day))
                    if time_bounds[0] is not None:
                        batch = batch.filter(pc.greater_equal(batch.column("datetime"), time_bounds[0]))
                    if time_bounds[1] is not None:
                        batch = batch.filter(pc.less_equal(batch.column("datetime"), time_bounds[1]))
                    skip = min(offset, batch.num_rows)
                    offset -= skip
                    take = min(remaining, batch.num_rows - skip)
                    if take:
                        batches.append(batch.slice(skip, take).select(selected))
                        remaining -= take
                    if not remaining:
                        return page()
    return page()


def validate_market_query(descriptor, frequency, instruments, fields, adjust_type, start_time, end_time, *, factos=None):
    """Convert native timestamps and apply the query contract before opening files or starting a transfer."""
    schema = descriptor.for_frequency(frequency)
    bounds = [pd.Timestamp(value) if value is not None else None for value in (start_time, end_time)]
    plan = selection(schema.fields, schema.primary_key, frequency, instruments, fields, adjust_type, bounds,
                     factos=factos, asset=descriptor.asset, market=descriptor.market)
    return schema, plan["instruments"], plan["fields"], [
        stamp.tz_convert(schema.timezone) if stamp is not None else None for stamp in bounds
    ]


def published_market_schema(store, descriptor, frequency):
    """Resolve the declared native shape for this scope, if present."""
    if probe_price_index(frequency, frequency in descriptor.frequencies, descriptor.asset):
        index = MagnetCatalog(store.root).dataset_descriptor(f"{descriptor.id}/{frequency}")
        if index:
            return descriptor.with_catalog_fields(frequency, index["fields"], kind=index.get("kind"),
                                                  keys=[index["instrument_column"], index["time_column"]]) or descriptor
    return descriptor


def get_market_price(
    store,
    dataset,
    instruments,
    start_date,
    end_date,
    *,
    frequency="1d",
    fields=None,
    adjust_type="none",
    allow_partial=False,
    limit=None,
    offset=0,
    start_time=None,
    end_time=None,
    all_instruments=False,
    published_days=None,
    source_hashes=None,
    descriptor=None,
    factos=None,
):
    start, end = day(start_date), day(end_date)
    check_dates(start, end)
    if descriptor is None:
        descriptor = published_market_schema(store, store.dataset(dataset), frequency)
    schema, ids, selected, bounds = validate_market_query(
        descriptor, frequency, instruments if not all_instruments else None, fields, adjust_type, start_time, end_time, factos=factos,
    )
    if not ids and not all_instruments:
        raise FQDBError("At least one instrument is required")
    physical = arrow_schema(schema)
    source_hashes = source_hashes or {}
    required_hashes = set(source_hashes.values())
    selected_days = None if published_days is None else {d for d in published_days if start <= d <= end}
    if selected_days is not None:
        wanted = sorted(selected_days)
        if not wanted:
            frame = physical.empty_table().select(selected).to_pandas()
            frame.attrs.update(selected_sources={}, missing=[], stale=[], unavailable_packages=[])
            return frame
        unpinned = [d for d in wanted if d not in source_hashes]
    published = store.entries(dataset, frequency, start, end)
    latest = {e.key: e for e in published}
    active = store.active(dataset, frequency, start, end)
    active_files, sparse_groups = {}, {}
    ordered_mixed = {}
    unindexed = []
    for entry, evidence in active:
        # Native archives also carry per-day digests used to detect conflicting local revisions.
        if selected_days is not None and entry.sparse and entry.info_hash not in required_hashes:
            i = bisect_left(unpinned, entry.start)
            if i == len(unpinned) or unpinned[i] > entry.end:
                continue
        if latest.get(entry.key, entry).info_hash != entry.info_hash or store.aggregate_stale(entry):
            continue
        path = resolve_file(store.root, entry)
        immutable = resolve_file(store.root, entry, immutable=True)
        if not _unchanged(path, evidence) or not _unchanged(immutable, evidence):
            continue
        if entry.sparse:
            try:
                with _market_parquet(immutable, physical) as parquet:
                    window_start, window_end = max(entry.start, start), min(entry.end, end)
                    mixed = set()
                    groups = _sparse_groups(
                        parquet, entry, frequency, window_start, window_end, ordered_mixed_groups=mixed,
                    )
                    if mixed:
                        ordered_mixed[entry.info_hash] = mixed
            except (ValueError, OSError) as exc:
                raise MissingDataError(
                    f"Invalid Parquet package {entry.file}: {exc}; run check explicitly"
                ) from exc
            if groups is None:
                unindexed.append(entry.period)
                continue
            sparse_groups[entry.info_hash] = groups
        active_files[entry.info_hash] = immutable
    calendar = descriptor.calendars.get(frequency)
    if published_days is None:
        expected = {d for d in (calendar or []) if start <= d <= end}
        declared = {d for e in published for d in e.days if start <= d <= end}
        observed = {d for groups in sparse_groups.values() for d in groups}
        wanted = sorted(expected | declared | observed)
    records = []
    entries_by_hash = {}
    expected_hashes = None
    for entry, _ in active:
        identity = entry.info_hash
        entries_by_hash[identity] = entry
        ready = sparse_groups.get(identity, ()) if entry.sparse else entry.days
        days = []
        if identity in active_files:
            days = [d for d in ready if start <= d <= end and (selected_days is None or d in selected_days)]
        if days and entry.schema_hash:
            if expected_hashes is None:
                expected_hashes = readable_contract_hashes(descriptor, frequency)
            if entry.schema_hash not in expected_hashes:
                raise FQDBError("Dataset contract changed; stored content cannot be silently reinterpreted")
        records.append({
            "hash": identity, "period": entry.period, "sparse": entry.sparse, "version": entry.version,
            "start": entry.start, "end": entry.end, "indexed": identity in sparse_groups,
            "available": days, "declared": [d for d in entry.days if start <= d <= end],
            "digests": {d: entry.daily_sources[d] for d in days if d in entry.daily_sources},
        })
    sources = manage("query.sources", {
        "days": wanted, "pins": source_hashes, "sources": records,
        "daily": {d: e.daily_sources.get(d) for e in published if e.period_kind == "day" for d in e.days
                  if start <= d <= end},
    })
    if "conflict" in sources:
        raise MissingDataError(f"Conflicting content versions for trading day {sources['conflict']}; rebuild affected packages")
    chosen = {d: (entries_by_hash[h], active_files[h]) for d, h in sources["chosen"].items()}
    missing, stale = sources["missing"], sources["stale"]
    unavailable = []
    if published_days is None and (not calendar or not (min(calendar) <= start and end <= max(calendar))):
        covered = set(chosen)
        for entry in published:
            if entry.info_hash in sparse_groups:
                covered.update(package_dates(entry, start, end))
        unavailable = [
            e.period for e in published
            if e.sparse and e.info_hash not in sparse_groups and package_dates(e, start, end) - covered
        ]
    readiness = manage("query.readiness", {
        "partial": allow_partial, "chosen": len(chosen), "unindexed": unindexed,
        "unavailable": unavailable, "missing": missing, "stale": stale,
    })
    if readiness:
        error = MissingDataError if readiness["type"] == "data" else MissingPackageError
        raise error(readiness["error"])
    if all_instruments and limit is not None:
        result, has_more = _all_instrument_page(
            chosen, sparse_groups, physical, frequency, selected, bounds, limit, offset,
        )
        record_metadata = {"record_audit": "not_run"}
    else:
        audit_rows = []
        def flush_records():
            if audit_rows:
                findings = manage("query.records", {"rows": audit_rows})
                legal.extend(findings["legal"])
                gaps.extend(findings["gaps"])
                unconfirmed.extend(findings["uncertain"])
                audit_rows.clear()

        frames, last_key = [], {}
        gaps, legal, unconfirmed = [], [], []
        observed_symbols = set()
        collected, seen, has_more = 0, 0, False
        read_columns = list(dict.fromkeys(["instrument", *schema.primary_key, *selected]))
        instruments = pa.array(ids, type=pa.string()) if not all_instruments else None
        sorted_ids = sorted(ids)
        reader = _DailyGroupReader()
        with closing(_day_readers(chosen, sparse_groups, physical)) as readers:
            for d, entry, parquet, groups in readers:
                seen_today = set()
                counts = Counter()
                declarations = descriptor.instruments.get(d, {})
                groups = _instrument_groups(parquet, groups, sorted_ids)
                for batch in reader.batches(parquet, groups, d, read_columns, ordered_mixed.get(entry.info_hash)):
                    if instruments is not None:
                        batch = batch.filter(pc.is_in(batch.column("instrument"), value_set=instruments))
                    if entry.sparse and frequency == "1d":
                        batch = batch.filter(pc.equal(batch.column("trading_date"), date.fromisoformat(d)))
                    if not batch.num_rows:
                        continue
                    data = batch.to_pandas()
                    if frequency == "1d":
                        if not data.trading_date.eq(date.fromisoformat(d)).all():
                            raise MissingDataError(f"Trading-day index contradicts physical rows: {entry.file}, {d}")
                        symbols = data.instrument
                        if symbols.duplicated().any() or not seen_today.isdisjoint(symbols):
                            raise MissingDataError(f"Duplicate trading-day primary keys in {entry.file}, {d}")
                        seen_today.update(symbols)
                    else:
                        for symbol, records in data.groupby("instrument", sort=False):
                            values = records[schema.primary_key[1]]
                            if (
                                not values.is_monotonic_increasing
                                or values.duplicated().any()
                                or (symbol in last_key and values.iloc[0] <= last_key[symbol])
                            ):
                                raise MissingDataError(
                                    f"Duplicate or conflicting trading-day primary keys for {symbol}; inspect source date assignments"
                                )
                            last_key[symbol] = values.iloc[-1]
                    if ids or declarations:
                        counts.update(data.instrument.value_counts().to_dict())
                    if frequency == "1m":
                        if bounds[0] is not None:
                            data = data[data[schema.primary_key[1]] >= bounds[0]]
                        if bounds[1] is not None:
                            data = data[data[schema.primary_key[1]] <= bounds[1]]
                    if limit is not None:
                        skip = min(len(data), max(0, offset - seen))
                        seen += len(data)
                        page = data.iloc[skip : skip + max(0, limit - collected)]
                        collected += len(page)
                        has_more |= len(data) - skip > len(page)
                        data = page
                    if not data.empty:
                        frames.append(data[read_columns])
                if ids:
                    observed_symbols.update(counts)
                for symbol in declarations if all_instruments else ids:
                    audit_rows.append({"date": d, "symbol": symbol, "spec": declarations.get(symbol),
                                       "actual": counts[symbol], "sparse": entry.sparse})
                    if len(audit_rows) >= 2048:
                        flush_records()
        flush_records()
        legal_days = Counter(item["instrument"] for item in legal)
        absent = [s for s in ids if s not in observed_symbols and legal_days[s] != len(chosen)]
        if (gaps or absent) and not allow_partial:
            raise MissingDataError(f"Record gaps={gaps}; no local records for={absent}; inspect check report")
        result = pd.concat(frames, ignore_index=True) if frames else physical.empty_table().select(selected).to_pandas()
        record_metadata = {"record_gaps": gaps, "legal_absences": legal, "unconfirmed_records": unconfirmed}
    cache_by_hash = {e.info_hash: cache for e, cache in active}
    for identity, path in {entry.info_hash: path for entry, path in chosen.values()}.items():
        evidence = cache_by_hash[identity]
        if not _unchanged(path, evidence):
            raise MissingDataError(f"Market file changed while reading: {path}")
    if limit is None and not result.empty:
        result = result.sort_values(schema.primary_key)
    # Only requested business columns: no hidden identity index or date helper column.
    result = result[selected].reset_index(drop=True)
    sparse_read = any(e.sparse for e, _ in chosen.values())
    result.attrs.update(
        {
            "format_version": 2,
            "synthetic": None if sparse_read else descriptor.synthetic,
            "source": None if sparse_read else descriptor.source,
            "timezone": descriptor.timezone,
            "date_basis": (
                "observed Parquet trading_date"
                if sparse_read and frequency == "1d"
                else "inclusive trading_date via verified row-group index"
            ),
            "missing": missing,
            "stale": stale,
            "unavailable_packages": unavailable,
            **record_metadata,
            "coverage": "calendar_known" if calendar else "pending_calendar",
            "page_has_more": has_more if limit is not None else None,
            "selected_sources": {d: e.info_hash for d, (e, _) in chosen.items()},
        }
    )
    return result
