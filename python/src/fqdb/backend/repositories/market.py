"""Offline market reads select one verified source per trading day."""

from __future__ import annotations

from bisect import bisect_left
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import pyarrow as pa

from fqdb.backend.query_rules import check_dates, probe_market_index, selection
from fqdb.backend.spring import manage, wait_native_job
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.planning.planner import package_dates
from fqdb.schema.digest import readable_contract_hashes
from fqdb.publish.paths import resolve_file
from fqdb.schema.market import arrow_schema
from fqdb.util import FQDBError, day, safe_path
from .query import MissingDataError, MissingPackageError


def _unchanged(path, evidence):
    try:
        stat = path.stat()
    except FileNotFoundError:
        return False
    return stat.st_mtime_ns == evidence["mtime_ns"] and stat.st_size == evidence["size"]


def _package_groups(path, entry, schema, frequency, first, last):
    try:
        return wait_native_job("market.parquet_groups", {
            "path": str(path), "fields": schema.fields, "timezone": schema.timezone,
            "frequency": frequency, "first": entry.start, "last": entry.end,
            "from": first, "to": last,
        }).get("groups")
    except FQDBError as exc:
        raise MissingDataError(f"Invalid Parquet package {entry.file}: {exc}; run check explicitly") from exc


def local_sparse_package_dates(store, descriptor, frequency, active, first=None, last=None):
    """Read footer or row-group dates only for sparse files requested by the planner."""
    schema = descriptor.for_frequency(frequency)
    observed = {}
    for entry, evidence in active:
        path = resolve_file(store.root, entry, immutable=True)
        visible = safe_path(store.root, entry.file)
        if _unchanged(visible, evidence) and _unchanged(path, evidence):
            dates = _package_groups(path, entry, schema, frequency, first or entry.start, last or entry.end) or {}
            if _unchanged(visible, evidence) and _unchanged(path, evidence):
                observed[entry.info_hash] = sorted(dates)
    return observed


def local_sparse_dates(store, descriptor, frequency, active):
    dates = local_sparse_package_dates(store, descriptor, frequency, ((e, s) for e, s in active if e.sparse))
    return set().union(*dates.values()) if dates else set()


def _micros(timestamp, *, lower=False):
    if timestamp is None:
        return None
    floor = int(timestamp.asm8.astype("datetime64[us]").view("i8"))
    return floor + int(lower and timestamp.nanosecond != 0)


def _read_market(chosen, sparse_groups, descriptor, schema, frequency, ids, selected, bounds,
                 all_instruments, allow_partial, limit, offset):
    """Exchange a local query plan and convert the returned Arrow stream to pandas."""
    days = [{
        "date": d, "path": str(path), "file": entry.file, "sparse": entry.sparse,
        "groups": (sparse_groups[entry.info_hash] if entry.sparse else entry.day_groups).get(d),
        "declared": descriptor.instruments.get(d, {}),
    } for d, (entry, path) in chosen.items()]
    if not days:
        metadata = ({"record_audit": "not_run"} if all_instruments and limit is not None else
                    {"record_gaps": [], "legal_absences": [], "unconfirmed_records": []})
        return arrow_schema(schema).empty_table().select(selected).to_pandas(), False, metadata

    with TemporaryDirectory(prefix="fqdb-market-") as staging:
        output = Path(staging) / "query.arrow"
        try:
            result = wait_native_job("market.parquet_read", {
                "days": days, "frequency": frequency, "fields": schema.fields, "timezone": schema.timezone,
                "selected": selected, "symbols": ids, "all": all_instruments, "partial": allow_partial,
                "startTime": _micros(bounds[0], lower=True), "endTime": _micros(bounds[1]),
                "limit": limit, "offset": offset, "output": str(output),
            })
            with pa.OSFile(str(output)) as source, pa.ipc.open_stream(source) as stream:
                table = stream.read_all()
            if result["reorder"]:
                order = pa.py_buffer(output.with_name("order.i64").read_bytes())
                indices = pa.Array.from_buffers(pa.int64(), table.num_rows, [None, order])
                table = table.take(indices)
            return table.to_pandas(), result["hasMore"], result["metadata"]
        except (FQDBError, OSError, ValueError) as exc:
            raise MissingDataError(str(exc)) from exc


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
    if probe_market_index(frequency, frequency in descriptor.frequencies, descriptor.asset):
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
            groups = _package_groups(
                immutable, entry, schema, frequency, max(entry.start, start), min(entry.end, end),
            )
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
    result, has_more, record_metadata = _read_market(
        chosen, sparse_groups, descriptor, schema, frequency, ids, selected, bounds,
        all_instruments, allow_partial, limit, offset,
    )
    cache_by_hash = {e.info_hash: cache for e, cache in active}
    for identity, path in {entry.info_hash: path for entry, path in chosen.values()}.items():
        evidence = cache_by_hash[identity]
        if not _unchanged(path, evidence):
            raise MissingDataError(f"Market file changed while reading: {path}")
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
