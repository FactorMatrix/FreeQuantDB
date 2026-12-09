"""Canonical paths and descriptors shared by local and remote catalogs."""

from functools import lru_cache
import json

from ..bt.torrents import magnet_hash
from ..util import FQDBError
from ..backend.spring import manage

SCHEMA_VERSION = 5
PACKAGE_STATS = ("start_date", "end_date", "rows", "instruments", "trading_days", "size_bytes")
ROLLUP_FORMAT = "fqdb-parquet-v1"
ROLLUP_PYARROW = "26.0.1"
ROLLUP_PIECE_SIZE = 262144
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


@lru_cache(maxsize=512)
def _scope(scope):
    return manage("manifest.scope", {"scope": scope})


def scope_identity(scope):
    return _scope(scope).copy() if isinstance(scope, str) else manage("manifest.scope", {"scope": scope})


def dataset_path(scope):
    return scope_identity(scope)["scope"] + "/index.json"


@lru_cache(maxsize=8192)
def package_path(scope, period):
    return manage("manifest.path", {"scope": scope, "period": period})


def _package_identity(path):
    return tuple(manage("manifest.identity", {"path": path}))


def parse_catalog_labels(payload):
    manage("manifest.labels", {"payload": payload})
    return payload


def parse_dataset(path, payload):
    identity = manage("manifest.dataset", {"path": path, "payload": payload})
    return identity | payload


def validate_rollup(parent_period, rollup):
    manage("manifest.rollup", {"period": parent_period, "recipe": rollup})


def package_input(path, payload, *, required=False, strict=True):
    evidence = {"path": path, "payload": payload, "strict": strict, "required": required}
    if isinstance(payload, dict) and ("magnet" in payload or required):
        try:
            evidence["hash"] = magnet_hash(payload.get("magnet"))
        except (FQDBError, ValueError) as exc:
            evidence["magnet_error"] = str(exc)
    return evidence


def validate_packages(items):
    """Validate a batch while preserving an independent diagnostic for each descriptor."""
    if not items:
        return []
    decisions = manage("manifest.packages", {"items": items})
    return [
        (None, decision["error"]) if "error" in decision else (
            {"magnet": None} | item["payload"] | decision["result"], None
        )
        for item, decision in zip(items, decisions, strict=True)
    ]


def parse_package(path, payload, *, require_magnet=False, strict_magnet=True):
    [(package, error)] = validate_packages([package_input(path, payload, required=require_magnet, strict=strict_magnet)])
    if error is not None:
        raise FQDBError(error)
    return package


def parse_root(payload):
    manage("manifest.root", {"payload": payload})
    return payload
