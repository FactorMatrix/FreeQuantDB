from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory

from fqdb.backend.query_rules import symbol_patterns
from fqdb.backend.spring import manage, wait_native_job

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

from ..bt.torrents import torrent_cache_path, check_metadata, verify_pieces
from ..publish.paths import resolve_file
from ..schema.assets import asset_contract, market_contract
from ..schema.digest import logical_digest
from ..util import FQDBError, sha256
from .quality import RULES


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


def _spec(schema, entry):
    contract = asset_contract(schema.asset, market=schema.market)
    sessions = {
        date: [{"start": pd.Timestamp(item["start"]).isoformat(), "end": pd.Timestamp(item["end"]).isoformat()}
               for item in items]
        for date, items in schema.sessions.items()
        if entry.frequency == "1m" and entry.start <= date <= entry.end
    }
    return {
        "asset": schema.asset, "nullable": contract.nullable_fields, "checkUnits": not entry.sparse or schema.units_confirmed,
        "confirmed": schema.units_confirmed, "units": schema.units, "volumeUnits": contract.volume_units,
        "amountUnits": contract.amount_units or market_contract(schema.market).amount_units,
        "priceUnits": contract.price_units, "positiveFields": contract.positive_fields,
        "calendar": schema.calendars.get(entry.frequency) or [], "sessions": sessions,
        "symbolPatterns": symbol_patterns(schema.asset, schema.market), "rules": schema.rules, "plugins": list(RULES),
    }


def _validate_parquet(path, entry, schema):
    specific = schema.for_frequency(entry.frequency)
    request = {
        "path": str(path), "frequency": entry.frequency, "timezone": specific.timezone, "fields": specific.fields,
        "sparse": entry.sparse, "rows": entry.rows, "first": entry.start, "last": entry.end, "days": entry.days,
        "groups": entry.day_groups, "spec": _spec(specific, entry),
    }
    if entry.sparse and not set(specific.rules).intersection(RULES):
        result = wait_native_job("file_quality.inspect", request)
        return (None, []) if result.get("unindexed") else (result["rows"], result["days"])

    opened = wait_native_job("file_quality.open", request)
    if opened.get("unindexed"):
        return None, []
    handle = {"id": opened["id"]}
    try:
        with TemporaryDirectory(prefix="fqdb-quality-") as temporary:
            output = Path(temporary) / "day.arrow"
            while True:
                result = wait_native_job("file_quality.next", handle | {"output": str(output)})
                if result.get("complete"):
                    return result["rows"], result["days"]
                with pa.OSFile(str(output)) as source, pa.ipc.open_stream(source) as ipc:
                    data = ipc.read_all().to_pandas()
                output.unlink()
                data["instrument"] = data.instrument.astype("string")
                date = result["date"]
                data.attrs = {"trading_dates": [date] * len(data)}
                failures = [error for plugin in result["plugins"] for error in RULES[plugin["name"]](data)]
                if failures:
                    raise FQDBError("; ".join(failures))
                # This is the existing canonical PyArrow IPC digest. Java Arrow IPC is
                # only the transport for the already decoded day and cannot sign manifests.
                if not entry.sparse and logical_digest(data, specific) != entry.daily_sources[date]:
                    raise FQDBError("Trading-day row-group index or source digest contradicts physical content")
    finally:
        wait_native_job("file_quality.close", handle)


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
                native = check_metadata(payload, entry, root)
                pieces = "verified" if stat.st_size == native["size"] and verify_pieces(payload, path) else "damaged"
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
