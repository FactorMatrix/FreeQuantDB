"""Compare local Parquet evidence with a catalog descriptor without contacting peers."""

from datetime import date, datetime
from functools import lru_cache
import hashlib
import json
from stat import S_ISREG

import pyarrow as pa
import pyarrow.parquet as pq

from ..backend.spring import manage
from ..util import FQDBError, atomic_json, safe_path
from .magnet_manifest import PACKAGE_STATS
from .models import period_bounds
from ..schema.assets import dataset_contract
from ..schema.market import market_fields, market_primary_key
from ..schema.trading_days import minute_day_groups

_LIGHT = ("size_bytes", "fields", "rows")


class _ChangedDuringInspection(FQDBError):
    pass


def problem(path, code, message, *, expected=None, observed=None):
    return {"path": path, "code": code, "message": message, "expected": expected, "observed": observed}


def _date(value):
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        return datetime.fromisoformat(value).date()
    raise FQDBError(f"Expected a date or timestamp, found {value!r}")


@lru_cache(maxsize=256)
def _check_schema(expected, actual, strings, dates):
    return manage("publication.schema", {"expected": expected, "actual": actual, "strings": strings, "dates": dates})


def validate_parquet_schema(schema, dataset):
    instrument = schema.field(dataset["instrument_column"]).type if dataset["instrument_column"] in schema.names else None
    timestamp = schema.field(dataset["time_column"]).type if dataset["time_column"] in schema.names else None
    _check_schema(
        tuple(dataset["fields"]), tuple(schema.names),
        bool(instrument and (pa.types.is_string(instrument) or pa.types.is_large_string(instrument))),
        bool(timestamp and (pa.types.is_date(timestamp) or pa.types.is_timestamp(timestamp) and timestamp.tz)),
    )


@lru_cache(maxsize=256)
def _minute_index(name, frequency, kind, asset, fields, keys):
    try:
        contract = dataset_contract(name)
    except FQDBError:
        contract = None
    supported = contract is not None and "1m" in contract.frequencies
    return manage("publication.minute_index", {
        "frequency": frequency, "kind": kind, "supported": supported, "fields": fields, "keys": keys,
        "market_fields": list(market_fields("1m", asset=asset)) if supported else None,
        "market_keys": market_primary_key("1m") if supported else None,
    })


def uses_market_minute_index(dataset):
    return _minute_index(dataset["dataset"], dataset["frequency"], dataset.get("kind"), dataset["asset"],
                         tuple(dataset["fields"]), (dataset["instrument_column"], dataset["time_column"]))


def _coverage(reader, dataset, package):
    instrument, time = dataset["instrument_column"], dataset["time_column"]
    symbols, dates = set(), set()
    native_index = uses_market_minute_index(dataset)
    if native_index:
        bounds = period_bounds(package["period_kind"], package["period"])
        assigned = minute_day_groups(reader, *bounds)
        if assigned:
            dates.update(date.fromisoformat(d) for d in assigned)
    columns = [instrument] if native_index else [instrument, time]
    for batch in reader.iter_batches(columns=columns, batch_size=65536):
        for symbol in batch[0].unique().to_pylist():
            if symbol is None or symbol == "":
                raise FQDBError("Parquet contains an empty instrument key")
            symbols.add(symbol)
        if not native_index:
            dates.update(_date(value) for value in batch[1].unique().to_pylist())
    if not symbols:
        raise FQDBError("Parquet contains no usable instrument keys")
    return {"instruments": len(symbols)} | (
        {
            "trading_days": len(dates),
            "start_date": min(dates).isoformat(),
            "end_date": max(dates).isoformat(),
        }
        if dates
        else {}
    )


def _fingerprint(stat, dataset):
    return [
        stat.st_dev,
        stat.st_ino,
        stat.st_size,
        stat.st_mtime_ns,
        stat.st_ctime_ns,
        dataset["instrument_column"],
        dataset["time_column"],
        dataset.get("kind"),
    ]


def _cached(path, fingerprint):
    try:
        evidence = json.loads(path.read_bytes())
    except (OSError, ValueError):
        return None
    if (
        not isinstance(evidence, dict)
        or evidence.get("fingerprint") != fingerprint
        or not isinstance(evidence.get("observed"), dict)
        or not set(_LIGHT) <= evidence["observed"].keys()
        or "coverage_error" not in evidence
    ):
        return None
    return evidence


def _evidence(path, dataset, package, fingerprint, deep):
    observed = {"size_bytes": fingerprint[2]}
    coverage_error = None
    with pq.ParquetFile(path) as parquet:
        observed["fields"] = parquet.schema_arrow.names
        observed["rows"] = parquet.metadata.num_rows
        try:
            if observed["fields"] == dataset["fields"]:
                validate_parquet_schema(parquet.schema_arrow, dataset)
            if deep and {dataset["instrument_column"], dataset["time_column"]} <= set(observed["fields"]):
                observed.update(_coverage(parquet, dataset, package))
        except (pa.ArrowException, OSError, ValueError, TypeError) as exc:
            coverage_error = str(exc)
    if _fingerprint(path.stat(), dataset) != fingerprint:
        raise _ChangedDuringInspection("Parquet changed while it was being checked")
    return {"fingerprint": fingerprint, "observed": observed, "coverage_error": coverage_error}


def _observe(root, cache_dir, dataset, package, *, deep=False, readonly=False, include_file_stat=False):
    relative = package["file"]
    expected = {field: package[field] for field in PACKAGE_STATS} | {"fields": dataset["fields"]}
    result = {"expected": expected, "observed": {}}
    try:
        cache = cache_dir / (hashlib.sha256(relative.encode()).hexdigest() + ".json")
        for attempt in range(2):
            path = safe_path(root, relative)
            try:
                stat = path.stat()
            except (FileNotFoundError, NotADirectoryError):
                return result | {"_read": "missing", "observed": {}}
            if not S_ISREG(stat.st_mode):
                raise FQDBError("Data path is not a regular Parquet file")
            fingerprint = _fingerprint(stat, dataset)
            result["observed"]["size_bytes"] = fingerprint[2]
            evidence = None if deep else _cached(cache, fingerprint)
            if evidence is not None:
                break
            try:
                evidence = _evidence(path, dataset, package, fingerprint, deep)
            except _ChangedDuringInspection:
                # Dropping the staging hard link after BT activation changes ctime.
                # Discard this observation and check the visible file afresh once.
                if readonly and attempt == 0:
                    continue
                raise
            if not readonly:
                try:
                    atomic_json(cache, evidence)
                except OSError:
                    pass  # Verification remains usable with a read-only evidence cache.
            break
    except (pa.ArrowException, OSError, ValueError) as exc:
        return result | {"_read": "invalid", "_read_error": str(exc)}
    if include_file_stat:
        result["_file_stat"] = (stat.st_size, stat.st_mtime_ns)
    return result | {"observed": evidence["observed"], "_read": "observed", "_read_error": evidence["coverage_error"]}


def classify_observations(packages):
    facts = []
    for p in packages:
        row = {"read": p["_read"], "path": p["file"], "descriptor": p["path"], "magnet_error": p.get("magnet_error")}
        if p["_read"] != "missing":
            row.update(expected=p["expected"], observed=p["observed"], error=p.get("_read_error"))
        facts.append(row)
    decisions = manage("catalog.verify", {"packages": facts}) if facts else []
    for package, decision in zip(packages, decisions, strict=True):
        package.pop("_read", None)
        package.pop("_read_error", None)
        package.update(decision)


def inspect_package(root, cache_dir, dataset, package, *, deep=False, readonly=False, include_file_stat=False, native_only=False):
    observed = _observe(root, cache_dir, dataset, package, deep=deep, readonly=readonly, include_file_stat=include_file_stat)
    if not native_only:
        row = package | observed
        classify_observations([row])
        return {k: v for k, v in row.items() if k not in package or k in observed}
    return observed
