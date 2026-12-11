"""Offline market reads select one verified source per trading day."""

from __future__ import annotations

from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import pyarrow as pa

from fqdb.backend.query_rules import check_dates, probe_market_index, selection
from fqdb.backend.spring import manage, wait_native_job
from fqdb.catalog.magnet import MagnetCatalog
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
    if store._check_available:
        store._check_available()
    staging_dir = store.root / ".state" / "tmp"
    staging_dir.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix="market-", dir=staging_dir) as staging:
        output = Path(staging) / "query.arrow"
        try:
            result = wait_native_job("market.read_verified", {
                "root": str(store.root), "dataset": dataset, "first": start, "last": end,
                "frequency": frequency, "fields": schema.fields, "timezone": schema.timezone,
                "selected": selected, "symbols": ids, "all": all_instruments, "partial": allow_partial,
                "startTime": _micros(bounds[0], lower=True), "endTime": _micros(bounds[1]),
                "limit": limit, "offset": offset, "output": str(output),
                "calendar": descriptor.calendars.get(frequency) or [],
                "publishedDays": published_days, "pins": source_hashes or {},
                "contractHashes": sorted(readable_contract_hashes(descriptor, frequency)),
                "source": descriptor.source, "synthetic": descriptor.synthetic,
                "instruments": {d: v for d, v in descriptor.instruments.items() if start <= d <= end},
            })
        except FQDBError as exc:
            raise MissingDataError(str(exc)) from exc
        return result_frame(result, output, schema, selected)


def result_frame(result, output, schema, selected):
    if "error" in result:
        error = MissingPackageError if result["type"] == "package" else MissingDataError
        raise error(result["error"])
    if result.get("empty"):
        table = arrow_schema(schema).empty_table().select(selected)
    else:
        with pa.OSFile(str(output)) as source, pa.ipc.open_stream(source) as stream:
            table = stream.read_all()
        if result["reorder"]:
            order = pa.py_buffer(output.with_name("order.i64").read_bytes())
            table = table.take(pa.Array.from_buffers(pa.int64(), table.num_rows, [None, order]))
    frame = table.to_pandas()
    frame.attrs.update(result["metadata"])
    return frame
