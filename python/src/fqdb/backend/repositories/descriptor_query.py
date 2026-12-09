"""Offline reads for public catalog scopes without a built-in market contract."""

from base64 import b64encode
from collections import defaultdict
from contextlib import contextmanager
from datetime import date, time
from decimal import Decimal
from hashlib import file_digest
from math import isfinite
import os

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from fqdb.catalog.calendar import published_days
from fqdb.catalog.models import Entry
from fqdb.catalog.verification import validate_parquet_schema
from fqdb.publish.paths import resolve_file
from fqdb.util import FQDBError, day, safe_path
from .query import MissingDataError


def query_candidate(package):
    """A verified transfer or a canonical local copy with a verifying digest."""
    return package["local_status"] == "available" and (
        package["version_status"] == "current" or (not package["local_hash"] and bool(package.get("sha256")))
    )


def descriptor_schema(store, index, packages):
    for package in packages:
        if not query_candidate(package):
            continue
        try:
            schema = pq.read_schema(safe_path(store.root, package["file"]))
            validate_parquet_schema(schema, index)
        except (OSError, ValueError):
            continue
        return schema
    return None


def _stamp(stat):
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


@contextmanager
def _open_package(store, index, package, *, read_dictionary=None):
    # Authorized reads use the immutable BT snapshot. An independently copied
    # file needs the digest in the public descriptor to prove it is that version.
    visible = safe_path(store.root, package["file"])
    if visible != store.root / package["file"]:
        raise MissingDataError("Catalog Parquet paths must be canonical")
    path = visible
    evidence = None
    if package["version_status"] == "current":
        identity = Entry.from_magnet(index["dataset"], index["frequency"], package["period"], package["magnet"])
        active = store.active_revision(identity.key)
        if not active or active[0].info_hash != package["info_hash"]:
            raise MissingDataError(f"Local package revision changed: {package['file']}")
        entry, evidence = active
        path = resolve_file(store.root, entry, immutable=True)
        visible_stat = visible.stat()
        if (visible_stat.st_size, visible_stat.st_mtime_ns) != (evidence["size"], evidence["mtime_ns"]):
            raise MissingDataError(f"Local package changed: {package['file']}")
    with path.open("rb") as source:
        before = os.fstat(source.fileno())
        if evidence is not None:
            if (before.st_size, before.st_mtime_ns) != (evidence["size"], evidence["mtime_ns"]):
                raise MissingDataError(f"Verified package bytes changed: {package['file']}")
        elif file_digest(source, "sha256").hexdigest() != package["sha256"]:
            raise MissingDataError(f"Local package SHA-256 differs from its descriptor: {package['file']}")
        source.seek(0)
        with pq.ParquetFile(source, read_dictionary=read_dictionary) as parquet:
            schema = parquet.schema.to_arrow_schema() if read_dictionary else parquet.schema_arrow
            validate_parquet_schema(schema, index)
            yield parquet
            if _stamp(before) != _stamp(path.stat()) or _stamp(before) != _stamp(os.fstat(source.fileno())):
                raise MissingDataError(f"Local package changed while reading: {package['file']}")


def package_instruments(store, index, package, *, known_symbols=None):
    instrument = index["instrument_column"]
    dictionaries = None if known_symbols else [instrument]
    with _open_package(store, index, package, read_dictionary=dictionaries) as parquet:
        if known_symbols:
            return set(known_symbols)
        symbols = set()
        for batch in parquet.iter_batches(columns=[instrument], batch_size=65536):
            unique = batch.column(0).unique().to_pylist()
            if None in unique or "" in unique:
                raise MissingDataError("Parquet contains missing instrument keys")
            symbols.update(unique)
        return symbols


def _query_packages(index, packages, first, last):
    bounds = index.get("provided_range", {})
    first, last = max(first, bounds.get("start_date", first)), min(last, bounds.get("end_date", last))
    owners = published_days(packages, first, last)
    groups = defaultdict(list)
    selected = {}
    for value, (package, count) in sorted(owners.items()):
        if count:
            groups[package["period"]].append(date.fromisoformat(value))
            selected[package["period"]] = package
    return [(selected[period], days) for period, days in groups.items()]


def _time_bounds(start_time, end_time):
    bounds = [pd.Timestamp(value) if value else None for value in (start_time, end_time)]
    if any(bound is not None and bound.tzinfo is None for bound in bounds):
        raise FQDBError("Time filters must carry an explicit timezone")
    if all(bound is not None for bound in bounds) and bounds[0] > bounds[1]:
        raise FQDBError("Start time must not exceed end time")
    return bounds


def _matching_batches(parquet, index, columns, days, instruments, bounds):
    instrument, time = index["instrument_column"], index["time_column"]
    timezone_type = parquet.schema_arrow.field(time).type
    if any(bound is not None for bound in bounds) and not pa.types.is_timestamp(timezone_type):
        raise FQDBError("Time filters require a timestamp column")
    allowed = pa.array(days, type=pa.date32())
    symbols = pa.array(instruments, type=parquet.schema_arrow.field(instrument).type) if instruments else None
    for batch in parquet.iter_batches(columns=columns, batch_size=8192):
        moments, identities = batch.column(time), batch.column(instrument)
        if moments.null_count or identities.null_count or pc.any(pc.equal(identities, "")).as_py():
            raise MissingDataError("Parquet contains missing time or instrument keys")
        matched = pc.is_in(pc.cast(moments, pa.date32()), value_set=allowed)
        if symbols is not None:
            matched = pc.and_(matched, pc.is_in(identities, value_set=symbols))
        if bounds[0] is not None:
            matched = pc.and_(matched, pc.greater_equal(moments, pa.scalar(bounds[0], type=timezone_type)))
        if bounds[1] is not None:
            matched = pc.and_(matched, pc.less_equal(moments, pa.scalar(bounds[1], type=timezone_type)))
        yield batch.filter(matched)


def _json_value(value):
    if isinstance(value, dict):
        return {key: _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    if isinstance(value, (date, time)):
        return value.isoformat()
    if isinstance(value, bytes):
        return "base64:" + b64encode(value).decode("ascii")
    if isinstance(value, Decimal) or (isinstance(value, int) and abs(value) >= 2**53):
        return str(value)
    if isinstance(value, float):
        return value if isfinite(value) else None
    return value if value is None or isinstance(value, (bool, int, str)) else str(value)


def query_descriptor(
    store, index, packages, *, instruments=None, start_date=None, end_date=None, fields=None,
    adjust_type="none", allow_partial=False, limit=100, offset=0, start_time=None, end_time=None,
):
    if adjust_type != "none":
        raise FQDBError("Catalog queries read the published values without adjustment")
    first, last = day(start_date), day(end_date)
    if first > last:
        raise FQDBError("Start date must not exceed end date")
    selected = index["fields"] if fields is None else fields
    if (not isinstance(selected, list) or not selected or any(not isinstance(field, str) for field in selected)
            or len(set(selected)) != len(selected) or set(selected) - set(index["fields"])):
        raise FQDBError(f"Invalid query fields; allowed={index['fields']}")
    instruments = [instruments] if isinstance(instruments, str) else instruments or []
    if not isinstance(instruments, list) or any(not isinstance(value, str) or not value for value in instruments):
        raise FQDBError("Instruments must be nonempty strings")

    bounds = _time_bounds(start_time, end_time)
    chosen = _query_packages(index, packages, first, last)
    unavailable = [package["period"] for package, _ in chosen if not query_candidate(package)]
    if unavailable and not allow_partial:
        raise MissingDataError(f"Missing/unverified packages={unavailable}; download or verify them first")

    columns = list(dict.fromkeys([index["instrument_column"], index["time_column"], *selected]))
    skipped, remaining, records = offset, limit + 1, []
    for package, days in chosen:
        if not query_candidate(package):
            continue
        with _open_package(store, index, package) as parquet:
            for batch in _matching_batches(parquet, index, columns, days, instruments, bounds):
                skip = min(skipped, batch.num_rows)
                skipped -= skip
                take = min(remaining, batch.num_rows - skip)
                if take:
                    records.extend(_json_value(row) for row in batch.slice(skip, take).select(selected).to_pylist())
                    remaining -= take
                if not remaining:
                    break
        if not remaining:
            break
    return records[:limit], {"page_has_more": remaining == 0, "unavailable_packages": unavailable}, selected
