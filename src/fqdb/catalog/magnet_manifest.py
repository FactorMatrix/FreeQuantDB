"""Canonical paths and descriptors shared by local and remote catalogs."""

from datetime import date
import json
import re

from ..bt.torrents import magnet_hash
from ..util import FQDBError
from .models import period_bounds

SCHEMA_VERSION = 5
DATASET_FIELDS = {"schema_version", "name", "fields", "instrument_column", "time_column"}
DATASET_LABEL_KEYS = {"market", "asset", "data_type", "frequency"}
PACKAGE_STATS = ("start_date", "end_date", "rows", "instruments", "trading_days", "size_bytes")
PACKAGE_FIELDS = set(PACKAGE_STATS)
ROLLUP_FORMAT = "fqdb-parquet-v1"
ROLLUP_PYARROW = "26.0.1"
ROLLUP_PIECE_SIZE = 262144
PERIOD_STATES = {"empty", "non_session", "unpublished", "not_provided"}
_SEGMENT = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
_PERIOD_KIND = {4: "year", 6: "month", 8: "day"}


def json_object(payload):
    def pairs(items):
        value = dict(items)
        if len(value) != len(items):
            raise FQDBError("Duplicate JSON key")
        return value

    try:
        value = json.loads(payload, object_pairs_hook=pairs)
    except (UnicodeError, ValueError) as exc:
        raise FQDBError(f"Invalid JSON: {exc}") from exc
    if not isinstance(value, dict):
        raise FQDBError("JSON must contain an object")
    return value


def scope_identity(scope):
    parts = scope.split("/") if isinstance(scope, str) else []
    if len(parts) != 4 or any(_SEGMENT.fullmatch(part) is None for part in parts):
        raise FQDBError("Dataset scope must be market/asset/data_type/frequency")
    market, asset, data_type, frequency = parts
    return {
        "scope": scope,
        "dataset": f"{market}/{asset}/{data_type}",
        "market": market,
        "asset": asset,
        "data_type": data_type,
        "frequency": frequency,
    }


def dataset_path(scope):
    return scope_identity(scope)["scope"] + "/index.json"


def _package_location(scope, period):
    kind = _PERIOD_KIND.get(len(period)) if isinstance(period, str) else None
    first, last = period_bounds(kind, period)
    scope_identity(scope)
    directory = f"{scope}/{period[:4]}"
    if kind != "year":
        directory += "/" + period[4:6]
    return f"{directory}/{period}.parquet.json", kind, first, last


def package_path(scope, period):
    return _package_location(scope, period)[0]


def _dataset_location(path):
    if not isinstance(path, str) or not path.endswith("/index.json"):
        raise FQDBError("Expected a dataset index path")
    scope = path.removesuffix("/index.json")
    return scope_identity(scope)


def _package_identity(path):
    if not isinstance(path, str) or not path.endswith(".parquet.json"):
        raise FQDBError("Expected a Parquet package descriptor path")
    parts = path.split("/")
    identity = scope_identity("/".join(parts[:4]))
    period = parts[-1].removesuffix(".parquet.json")
    canonical, kind, first, last = _package_location(identity["scope"], period)
    if canonical != path:
        raise FQDBError("Noncanonical Parquet package descriptor path")
    return identity | {"period": period, "period_kind": kind, "path": path}, first, last


def _date(value):
    try:
        return date.fromisoformat(value).isoformat() == value
    except (TypeError, ValueError):
        return False


def _display_label(value):
    return isinstance(value, str) and bool(value.strip())


def parse_catalog_labels(payload):
    if not isinstance(payload, dict) or payload.keys() - DATASET_LABEL_KEYS:
        raise FQDBError("Catalog labels must use market, asset, data_type or frequency")
    for dimension, labels in payload.items():
        if not isinstance(labels, dict) or any(
            not isinstance(code, str) or _SEGMENT.fullmatch(code) is None or not _display_label(label)
            for code, label in labels.items()
        ):
            raise FQDBError(f"Catalog {dimension} labels must map scope codes to display strings")
    return payload


def parse_dataset(path, payload):
    identity = _dataset_location(path)
    optional_fields = {"kind", "labels", "period_states", "provided_range"}
    if not isinstance(payload, dict) or payload.keys() - optional_fields != DATASET_FIELDS:
        raise FQDBError("Invalid dataset descriptor fields")
    if type(payload["schema_version"]) is not int or payload["schema_version"] != SCHEMA_VERSION:
        raise FQDBError("Unsupported dataset descriptor version")
    fields = payload["fields"]
    if (
        not isinstance(fields, list)
        or not fields
        or any(not isinstance(field, str) or not field.strip() for field in fields)
        or len(fields) != len(set(fields))
    ):
        raise FQDBError("Dataset fields must be a list of distinct column names")
    if not isinstance(payload["name"], str) or not payload["name"].strip():
        raise FQDBError("Dataset must have a display name")
    if "labels" in payload:
        labels = payload["labels"]
        if (
            not isinstance(labels, dict)
            or labels.keys() - DATASET_LABEL_KEYS
            or not all(_display_label(label) for label in labels.values())
        ):
            raise FQDBError("Dataset labels must map market, asset, data_type or frequency to display strings")
    instrument, time = payload["instrument_column"], payload["time_column"]
    if instrument not in fields or time not in fields or instrument == time:
        raise FQDBError("Dataset instrument and time columns must name distinct fields")
    if "kind" in payload and payload["kind"] not in ("market", "event"):
        raise FQDBError("Dataset kind must be market or event")
    bounds = payload.get("provided_range")
    if "provided_range" in payload and (
        not isinstance(bounds, dict) or set(bounds) != {"start_date", "end_date"}
        or not all(_date(v) for v in bounds.values()) or bounds["start_date"] > bounds["end_date"]
    ):
        raise FQDBError("Invalid dataset provided_range")
    if "period_states" in payload:
        states = payload["period_states"]
        if not isinstance(states, dict):
            raise FQDBError("Dataset period_states must map dates to publication states")
        for key, value in states.items():
            if not _date(key) or not isinstance(value, str) or value not in PERIOD_STATES:
                raise FQDBError("Invalid dataset period_states date or publication state")
            if bounds and value != "not_provided" and not bounds["start_date"] <= key <= bounds["end_date"]:
                raise FQDBError("Dataset period state falls outside provided_range")
    return identity | {"path": path} | payload


def _digest(value, length):
    return isinstance(value, str) and re.fullmatch(rf"[0-9a-f]{{{length}}}", value) is not None


def validate_rollup(parent_period, rollup):
    """Validate the canonical order and non-overlap of inputs within one parent."""
    if not isinstance(parent_period, str) or len(parent_period) not in (4, 6):
        raise FQDBError("Rollups require a year or month parent")
    first, last = period_bounds(_PERIOD_KIND[len(parent_period)], parent_period)
    if not isinstance(rollup, dict) or set(rollup) != {"format", "pyarrow", "piece_size", "inputs"}:
        raise FQDBError("Invalid rollup recipe fields")
    if (
        rollup["format"] != ROLLUP_FORMAT or rollup["pyarrow"] != ROLLUP_PYARROW
        or type(rollup["piece_size"]) is not int or rollup["piece_size"] != ROLLUP_PIECE_SIZE
    ):
        raise FQDBError("Unsupported rollup writer or piece size")
    inputs = rollup["inputs"]
    max_inputs = (date.fromisoformat(last) - date.fromisoformat(first)).days + 1
    if not isinstance(inputs, list) or not 1 <= len(inputs) <= max_inputs:
        raise FQDBError("Invalid number of rollup inputs")
    previous_end = ""
    identities = set()
    for item in inputs:
        if not isinstance(item, dict) or set(item) != {"period", "sha256", "info_hash"}:
            raise FQDBError("Invalid rollup input fields")
        period = item["period"]
        if (
            not isinstance(period, str) or len(period) not in (6, 8)
            or len(period) <= len(parent_period) or not period.startswith(parent_period)
        ):
            raise FQDBError("Rollup input must be a subperiod of its parent")
        start, end = period_bounds(_PERIOD_KIND[len(period)], period)
        if start <= previous_end:
            raise FQDBError("Rollup inputs must be ordered and must not overlap")
        if not _digest(item["sha256"], 64) or not _digest(item["info_hash"], 40) or item["info_hash"] in identities:
            raise FQDBError("Invalid or duplicate rollup input identity")
        identities.add(item["info_hash"])
        previous_end = end


def _validate_daily_rows(payload, first, last):
    counts = payload["daily_rows"]
    max_days = (date.fromisoformat(last) - date.fromisoformat(first)).days + 1
    if not isinstance(counts, dict) or not 1 <= len(counts) <= max_days:
        raise FQDBError("Package daily_rows must map the covered dates to row counts")
    if any(not _date(d) or not first <= d <= last or type(n) is not int or n < 0 for d, n in counts.items()):
        raise FQDBError("Invalid package daily_rows date or count")
    positive = [d for d, n in counts.items() if n]
    if (
        len(positive) != payload["trading_days"]
        or min(positive) != payload["start_date"] or max(positive) != payload["end_date"]
        or sum(counts.values()) != payload["rows"]
    ):
        raise FQDBError("Package daily_rows must match its positive-date coverage and row statistics")


def parse_package(path, payload, *, require_magnet=False, strict_magnet=True):
    identity, first, last = _package_identity(path)
    if not isinstance(payload, dict) or payload.keys() - {"magnet", "sha256", "rollup", "daily_rows"} != PACKAGE_FIELDS:
        raise FQDBError("Invalid package descriptor fields")
    if "sha256" in payload and not _digest(payload["sha256"], 64):
        raise FQDBError("Invalid package SHA-256")
    start, end = payload["start_date"], payload["end_date"]
    try:
        if date.fromisoformat(start).isoformat() != start or date.fromisoformat(end).isoformat() != end:
            raise ValueError
    except (TypeError, ValueError) as exc:
        raise FQDBError("Package dates must use YYYY-MM-DD") from exc
    if not first <= start <= end <= last:
        raise FQDBError("Package coverage falls outside its path period")
    if any(type(payload[name]) is not int or payload[name] <= 0 for name in PACKAGE_STATS[2:]):
        raise FQDBError("Package statistics must be positive integers")
    date_count = (date.fromisoformat(end) - date.fromisoformat(start)).days + 1
    if not (
        payload["instruments"] <= payload["rows"]
        and payload["trading_days"] <= min(date_count, payload["rows"])
    ):
        raise FQDBError("Package instrument or trading-day count exceeds its coverage")
    if "daily_rows" in payload:
        _validate_daily_rows(payload, first, last)
    magnet = payload.get("magnet")
    status, identity_hash, error = "missing", None, None
    if "magnet" in payload or require_magnet:
        try:
            identity_hash = magnet_hash(magnet)
        except (FQDBError, ValueError) as exc:
            if strict_magnet or require_magnet:
                raise FQDBError(f"Invalid package magnet: {exc}") from exc
            status, error = "invalid", str(exc)
        else:
            status = "available"
    if "rollup" in payload:
        if "sha256" not in payload or not identity_hash:
            raise FQDBError("Rollup package requires a target SHA-256 and magnet")
        validate_rollup(identity["period"], payload["rollup"])
        for item in payload["rollup"]["inputs"]:
            low, high = period_bounds(_PERIOD_KIND[len(item["period"])], item["period"])
            if high < start or low > end or item["info_hash"] == identity_hash:
                raise FQDBError("Rollup input conflicts with the advertised parent coverage or identity")
    data_file = "data/" + path.removesuffix(".json")
    return (
        identity
        | payload
        | {
            "file": data_file,
            "data_file": data_file,
            "magnet": magnet,
            "info_hash": identity_hash,
            "magnet_status": status,
            "magnet_error": error,
        }
    )


def parse_root(payload):
    if (
        not isinstance(payload, dict)
        or payload.keys() != {"schema_version", "datasets", "packages"}
        or type(payload["schema_version"]) is not int
        or payload["schema_version"] != SCHEMA_VERSION
    ):
        raise FQDBError("Expected version 5 catalog index")
    for kind in ("datasets", "packages"):
        paths = payload[kind]
        if (
            not isinstance(paths, list)
            or len(paths) > 100_000
            or any(not isinstance(path, str) for path in paths)
            or len(set(paths)) != len(paths)
        ):
            raise FQDBError(f"Invalid or duplicate {kind} paths in catalog index")
    scopes = {_dataset_location(path)["scope"] for path in payload["datasets"]}
    for path in payload["packages"]:
        identity, _, _ = _package_identity(path)
        if identity["scope"] not in scopes:
            raise FQDBError(f"Package references an unlisted dataset: {path}")
    return payload
