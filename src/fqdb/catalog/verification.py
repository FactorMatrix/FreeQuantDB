"""Compare local Parquet evidence with a catalog descriptor without contacting peers."""

from datetime import date, datetime
import hashlib
import json
from stat import S_ISREG

import pyarrow as pa
import pyarrow.parquet as pq

from ..util import FQDBError, atomic_json, safe_path
from .magnet_manifest import PACKAGE_STATS
from .models import period_bounds
from ..schema.assets import dataset_contract
from ..schema.market import market_fields, market_primary_key
from ..schema.trading_days import minute_day_groups

_LIGHT = ("size_bytes", "fields", "rows")
_COVERAGE = ("instruments", "trading_days", "start_date", "end_date")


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


def validate_parquet_schema(schema, dataset):
    if schema.names != dataset["fields"]:
        raise FQDBError("Parquet fields must match the dataset index in order")
    instrument = schema.field(dataset["instrument_column"]).type
    timestamp = schema.field(dataset["time_column"]).type
    if not (pa.types.is_string(instrument) or pa.types.is_large_string(instrument)):
        raise FQDBError("The instrument column must contain strings")
    if not (pa.types.is_date(timestamp) or (pa.types.is_timestamp(timestamp) and timestamp.tz)):
        raise FQDBError("The time column must contain dates or timestamps with a time zone")


def uses_market_minute_index(dataset):
    if dataset["frequency"] != "1m" or dataset.get("kind") == "event":
        return False
    try:
        contract = dataset_contract(dataset["dataset"])
    except FQDBError:
        return False
    return (
        "1m" in contract.frequencies
        and list(market_fields("1m", asset=dataset["asset"])) == dataset["fields"]
        and market_primary_key("1m") == [dataset["instrument_column"], dataset["time_column"]]
    )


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


def inspect_package(root, cache_dir, dataset, package, *, deep=False, readonly=False, include_file_stat=False):
    relative = package["file"]
    expected = {field: package[field] for field in PACKAGE_STATS} | {"fields": dataset["fields"]}
    result = {"expected": expected, "observed": {}, "issues": [], "coverage_status": "pending"}
    try:
        cache = cache_dir / (hashlib.sha256(relative.encode()).hexdigest() + ".json")
        for attempt in range(2):
            path = safe_path(root, relative)
            try:
                stat = path.stat()
            except (FileNotFoundError, NotADirectoryError):
                return result | {"local_status": "missing", "observed": {}}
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
        return result | {
            "local_status": "invalid",
            "issues": [
                problem(relative, "parquet", str(exc), expected=expected, observed=result["observed"])
            ],
        }
    observed = evidence["observed"]
    light = [
        problem(
            relative, field, f"Parquet {field} differs", expected=expected[field], observed=observed[field]
        )
        for field in _LIGHT
        if expected[field] != observed[field]
    ]
    coverage = [
        problem(
            relative, field, f"Parquet {field} differs", expected=expected[field], observed=observed[field]
        )
        for field in _COVERAGE
        if field in observed and expected[field] != observed[field]
    ]
    status = "mismatch" if coverage else "verified" if "trading_days" in observed else "pending"
    if evidence["coverage_error"]:
        coverage.append(problem(relative, "coverage", evidence["coverage_error"]))
        status = "error"
    if include_file_stat:
        result["_file_stat"] = (stat.st_size, stat.st_mtime_ns)
    return result | {
        "local_status": "invalid" if light or coverage else "available",
        "coverage_status": status,
        "issues": light + coverage,
        "observed": observed,
    }
