"""Offline reads for public catalog scopes without a built-in market contract."""

from base64 import b64decode
from functools import lru_cache

import pandas as pd
import pyarrow as pa

from fqdb.backend.query_rules import check_dates, selection
from fqdb.backend.spring import manage, wait_native_job
from fqdb.util import FQDBError, day
from .query import MissingDataError


def query_candidate(package):
    """A verified transfer or a canonical local copy with a verifying digest."""
    return _candidate(package["local_status"], package["version_status"], bool(package["local_hash"]), bool(package.get("sha256")))


@lru_cache(maxsize=32)
def _candidate(status, version, local_hash, digest):
    return manage("query.candidate", {"local": status, "version": version, "localHash": local_hash, "sha": digest})


def descriptor_schema(store, index, packages):
    files = [package["file"] for package in packages if query_candidate(package)]
    if not files:
        return None
    result = wait_native_job("descriptor.parquet_schema", {
        "descriptor": _descriptor(index), "root": str(store.root), "files": files,
    })
    encoded = result.get("schema")
    return pa.ipc.read_schema(pa.py_buffer(b64decode(encoded))) if encoded else None


def _descriptor(index):
    return {"fields": index["fields"], "instrument": index["instrument_column"], "time": index["time_column"]}


def _proof(store, package, active):
    proof = {"root": str(store.root), "file": package["file"], "sha256": package.get("sha256")}
    if package["version_status"] != "current":
        return proof
    local = active.get(package["file"])
    if not local or local[0] != package["info_hash"]:
        return proof | {"changed": True}
    identity, size, modified = local
    return proof | {"identity": identity, "size": size, "modified": modified}


def package_instruments(store, index, package, *, known_symbols=None, active=None):
    if active is None and package["version_status"] == "current":
        active = store.active_file_evidence((index["dataset"], index["frequency"]))
    try:
        result = wait_native_job("descriptor.parquet_instruments", {
            "descriptor": _descriptor(index), "evidence": _proof(store, package, active or {}),
            "known": known_symbols or [],
        })
        return set(result["symbols"])
    except FQDBError as exc:
        raise MissingDataError(str(exc)) from exc


def _query_packages(index, packages, first, last):
    bounds = index.get("provided_range", {})
    first, last = max(first, bounds.get("start_date", first)), min(last, bounds.get("end_date", last))
    chosen = manage("query.external", {
        "start": first, "end": last,
        "packages": [{"period": p["period"], "rows": p["daily_rows"]} for p in packages],
    })
    return [(packages[item["position"]], item["days"]) for item in chosen]


def query_descriptor(
    store, index, packages, *, instruments=None, start_date=None, end_date=None, fields=None,
    adjust_type="none", allow_partial=False, limit=100, offset=0, start_time=None, end_time=None,
):
    first, last = day(start_date), day(end_date)
    check_dates(first, last)
    bounds = [pd.Timestamp(value) if value else None for value in (start_time, end_time)]
    plan = selection(index["fields"], [index["instrument_column"], index["time_column"]], index["frequency"],
                     instruments, fields, adjust_type, bounds)
    posted = plan["instruments"]
    selected = plan["fields"]
    chosen = _query_packages(index, packages, first, last)
    unavailable = [package["period"] for package, _ in chosen if not query_candidate(package)]
    if unavailable and not allow_partial:
        raise MissingDataError(f"Missing/unverified packages={unavailable}; download or verify them first")

    ready = [(package, days) for package, days in chosen if query_candidate(package)]
    active = {}
    if any(p["version_status"] == "current" for p, _ in ready):
        active = store.active_file_evidence((index["dataset"], index["frequency"]))
    try:
        result = wait_native_job("descriptor.parquet_page", {
            "descriptor": _descriptor(index),
            "packages": [{"evidence": _proof(store, p, active), "days": days} for p, days in ready],
            "instruments": posted, "selected": selected,
            "start": bounds[0].isoformat() if bounds[0] is not None else None,
            "end": bounds[1].isoformat() if bounds[1] is not None else None,
            "limit": limit, "offset": min(offset, 2**63 - 1),
        })
    except FQDBError as exc:
        raise MissingDataError(str(exc)) from exc
    return result["records"], {"page_has_more": result["hasMore"], "unavailable_packages": unavailable}, selected
