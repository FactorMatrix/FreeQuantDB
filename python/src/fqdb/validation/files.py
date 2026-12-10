from datetime import date
from functools import lru_cache

from fqdb.backend.spring import manage

import pyarrow.compute as pc
import pyarrow.parquet as pq

from ..bt.torrents import torrent_cache_path, validate_daily, verify_pieces
from ..publish.paths import resolve_file
from ..schema.trading_days import minute_day_groups
from ..util import FQDBError, sha256
from .quality import validate


def parquet_days(parquet, start=None, end=None, *, ordered_mixed_groups=None):
    """Locate observed daily dates with date-column projection and row-group pruning."""
    groups = {}
    column = parquet.schema.names.index("trading_date")
    for index in range(parquet.num_row_groups):
        group = parquet.metadata.row_group(index)
        if not group.num_rows:
            continue
        stats = group.column(column).statistics
        if stats and stats.has_min_max:
            first, last = stats.min.isoformat(), stats.max.isoformat()
            if (start and last < start) or (end and end < first):
                continue
            if first == last and stats.null_count == 0:
                groups.setdefault(first, []).append(index)
                continue
        markers = parquet.read_row_group(index, columns=["trading_date"])["trading_date"]
        values = pc.unique(markers).to_pylist()
        if ordered_mixed_groups is not None and len(values) > 1 and markers.null_count == 0:
            physical_dates = markers.to_numpy()
            if (physical_dates[:-1] <= physical_dates[1:]).all():
                ordered_mixed_groups.add(index)
        for value in values:
            if value is None:
                raise FQDBError("Missing trading_date in physical Parquet rows")
            label = value.isoformat()
            if (not start or start <= label) and (not end or label <= end):
                groups.setdefault(label, []).append(index)
    return groups


def _validate_physical_order(parquet, columns):
    previous = None
    for batch in parquet.iter_batches(batch_size=65536, columns=columns):
        keys = list(batch.to_pandas()[columns].itertuples(index=False, name=None))
        if (
            keys != sorted(keys)
            or any(a == b for a, b in zip(keys, keys[1:]))
            or (keys and previous is not None and keys[0] <= previous)
        ):
            raise FQDBError("Physical market primary keys must be globally sorted and unique")
        if keys:
            previous = keys[-1]


def _validate_parquet(path, entry, schema):
    from ..schema.market import arrow_schema

    specific = schema.for_frequency(entry.frequency)
    parquet = pq.ParquetFile(path)
    if not parquet.schema_arrow.remove_metadata().equals(arrow_schema(specific)):
        raise FQDBError("Physical market column order/types do not match the declared contract")
    if entry.sparse:
        groups = (
            parquet_days(parquet)
            if entry.frequency == "1d"
            else minute_day_groups(parquet, entry.start, entry.end)
        )
        if groups is None:
            return None, []
        if not groups or min(groups) < entry.start or max(groups) > entry.end:
            raise FQDBError("Observed trading dates must fall within the package period")
    else:
        groups = entry.day_groups
        flattened = [g for indexes in groups.values() for g in indexes]
        if set(groups) != set(entry.days) or sorted(flattened) != list(range(parquet.num_row_groups)):
            raise FQDBError("Trading-day index must cover each row group exactly once")
    indexed_minute = entry.sparse and entry.frequency == "1m"
    if not indexed_minute:
        order = ["trading_date", "instrument"] if entry.frequency == "1d" else specific.primary_key
        _validate_physical_order(parquet, order)
    rows = 0
    previous_times = None
    from ..schema.digest import logical_digest

    for d, indexes in sorted(groups.items()):
        # One trading day bounds memory even for a multi-year client catalogue.
        raw = parquet.read_row_groups(indexes)
        if entry.sparse and entry.frequency == "1d":
            raw = raw.filter(pc.equal(raw["trading_date"], date.fromisoformat(d)))
        raw = raw.to_pandas()
        data = validate(
            raw,
            specific,
            d,
            frequency=entry.frequency,
            trading_dates=[d] * len(raw),
            check_units=not entry.sparse or schema.units_confirmed,
        )
        if len(data) != len(raw):
            raise FQDBError("Duplicate keys stored in physical market data")
        if list(raw[specific.primary_key].itertuples(index=False, name=None)) != list(
            data[specific.primary_key].itertuples(index=False, name=None)
        ):
            raise FQDBError("Physical market primary keys are not sorted within a trading day")
        if indexed_minute:
            # Row groups can be ordered by trading day. A symbol's time ranges must still be disjoint.
            bounds = data.groupby("instrument", sort=False)[specific.primary_key[1]].agg(["first", "last"])
            if previous_times is not None and bounds["first"].le(previous_times.reindex(bounds.index)).any():
                raise FQDBError("Duplicate or conflicting trading-day primary keys in minute Parquet")
            previous_times = (
                bounds["last"] if previous_times is None else bounds["last"].combine_first(previous_times)
            )
        if not entry.sparse and logical_digest(data, specific) != entry.daily_sources[d]:
            raise FQDBError("Trading-day row-group index or source digest contradicts physical content")
        rows += len(data)
    if entry.rows is not None and rows != entry.rows:
        raise FQDBError("Manifest row count does not match physical market data")
    if entry.sparse and rows != parquet.metadata.num_rows:
        raise FQDBError("Observed trading dates do not account for all physical rows")
    return rows, sorted(groups)


def validate_parquet(path, entry, schema):
    """Validate physical columns, row keys and the available date evidence."""
    return _validate_parquet(path, entry, schema)[0]


@lru_cache(maxsize=32)
def _stat_verdict(present, size_matches, fresh, full):
    return manage("quality.stat", {"present": present, "sizeMatches": size_matches, "fresh": fresh, "full": full})


def inspect_file_stat(stat, entry, cached=None):
    """Only changes of the observed stat evidence need a distinct inspection decision."""
    expected = entry.size if entry.size is not None else (cached or {}).get("size")
    exists = stat is not None
    fresh = bool(exists and cached and stat.st_mtime_ns == cached["mtime_ns"] and stat.st_size == cached["size"])
    verdict = _stat_verdict(exists, bool(exists and (expected is None or stat.st_size == expected)),
                            fresh, bool(fresh and cached.get("verification", "full") == "full"))
    return verdict | {"reason": list(verdict["reason"])}


def inspect_file(root, entry, schema, deep=True, cached=None):
    path = resolve_file(root, entry)
    try:
        stat = path.stat()
    except FileNotFoundError:
        stat = None
    baseline = inspect_file_stat(stat, entry, None if deep else cached)
    if not deep or baseline["file"] in ("missing", "damaged"):
        return baseline
    if entry.sparse:
        baseline.update(observed_size=stat.st_size, observed_mtime_ns=stat.st_mtime_ns)
    digest = None if entry.sha256 is None else sha256(path) == entry.sha256
    pieces = "metadata_not_cached"
    if digest is not False:
        try:
            metadata = torrent_cache_path(root, entry)
            if metadata.exists():
                payload = metadata.read_bytes()
                ti = validate_daily(payload, entry, root)
                pieces = "verified" if stat.st_size == ti.total_size() and verify_pieces(payload, path) else "damaged"
        except Exception as exc:
            pieces = f"torrent_invalid: {exc}"
    evidence = {"baseline": baseline, "digestMatch": digest, "pieces": pieces, "sparse": entry.sparse,
                "units": schema.units_confirmed, "attempted": False, "rows": None, "contentError": None}
    decision = manage("quality.deep", evidence)
    if not decision["inspect"]:
        return decision["result"]
    evidence["attempted"] = True
    days = []
    try:
        evidence["rows"], days = _validate_parquet(path, entry, schema)
    except Exception as exc:
        evidence["contentError"] = str(exc)
    result = manage("quality.deep", evidence)["result"]
    if entry.sparse and "rows" in result:
        result["trading_days"] = days
    return result


@lru_cache(maxsize=64)
def _passed(file, format_status, quality, bt):
    return manage("quality.passed", {"file": file, "format": format_status, "quality": quality, "bt_pieces": bt})


def passed(result):
    return _passed(result["file"], result["format"], result["quality"], result["bt_pieces"])
