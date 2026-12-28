"""Range-based SDK for fetching packages and reading local market data."""

from __future__ import annotations

from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import os

import pandas as pd
import pyarrow as pa
from fqdb.schema.market import arrow_schema
from fqdb.util import FQDBError

from fqdb.backend.query_rules import _wire_names
from fqdb.backend.repositories.metadata import Store
from fqdb.backend.spring import manage, wait_native_job
from fqdb.config import Config
from fqdb.catalog.magnet import default_catalog_source
from fqdb.catalog.remote import source_root
from fqdb.schema.assets import MARKET_CONTRACTS, symbol_overrides
from fqdb.schema.registry import base_dataset
from fqdb.service.client import Client
from fqdb.util import day


def _store(data_dir=None):
    config = Config(data_dir).ensure()
    return Store(config.root, check_available=config.check_available)


def register_alias(name, dataset, frequency, *, data_dir=None):
    value = {"name": name if isinstance(name, str) else None, "dataset": dataset, "frequency": frequency}
    manage("sdk.aliasName", {"name": value["name"]})
    store = _store(data_dir)
    return manage("sdk.register_alias", value | {"root": str(store.root)})


def list_datasets(*, data_dir=None):
    return wait_native_job("sdk.datasets", {"root": str(_store(data_dir).root)})["value"]


def dataset_schema(dataset, *, data_dir=None):
    store = _store(data_dir)
    identity = manage("sdk.schema_id", {"root": str(store.root), "dataset": dataset})
    return wait_native_job("sdk.schema", {"root": str(store.root), "dataset": identity})["value"]


def _options(dataset, timeout, *, background=False, auto=True, partial=False):
    # Marshal unsupported Python objects and non-finite numbers as JSON-safe input.
    return manage("sdk.options", {
        "dataset": dataset if isinstance(dataset, str) else None,
        "timeout": None if timeout is None else str(timeout) if type(timeout) in (int, float) else False,
        "background": background if type(background) is bool else None,
        "auto": auto if type(auto) is bool else None,
        "partial": partial if type(partial) is bool else None,
    })


def _request(store, dataset, start, end):
    name = dataset if isinstance(dataset, str) else None
    return manage("sdk.resolve_request", {
        "root": str(store.root), "dataset": name,
        "start": day(start) if start is not None else None,
        "end": day(end) if end is not None else None,
    })


def _arguments(store, request, instruments, *, fields=None, factos=None, adjust="none", start_time=None, end_time=None):
    # Caller-supplied Python market registries are extensions to the built-in Java contracts.
    overrides = symbol_overrides()
    fallback = None
    parts = request["dataset"].split("/") if isinstance(request.get("dataset"), str) else []
    if len(parts) == 3:
        market, asset, kind = parts
        if (
            f"{market}/{asset}" in overrides
            and market in MARKET_CONTRACTS
            and asset in MARKET_CONTRACTS[market].assets
            and kind in MARKET_CONTRACTS[market].assets[asset].data_types
        ):
            fallback = base_dataset(asset, market=market).to_dict()
    def timestamp(value):
        return pd.Timestamp(value).isoformat() if value is not None else None
    return {
        "root": str(store.root), "primary": source_root(default_catalog_source()),
        "dataset": request["dataset"], "frequency": request["frequency"],
        "start_date": request["start"], "end_date": request["end"], "instruments": _wire_names(instruments),
        "fields": _wire_names(fields), "factos": _wire_names(factos),
        "adjust": adjust if isinstance(adjust, str) else None,
        "startTime": timestamp(start_time), "endTime": timestamp(end_time), "patterns": overrides, "fallback": fallback,
    }


def _fetch(store, request, timeout, *, background=False, require_complete=False):
    connection = Client(store.root)
    result = connection.call("sdk_download", request | {"require_complete": require_complete}, timeout=None)
    return wait_native_job("sdk.finish", {
        "root": str(store.root), "transfer": result, "background": background, "timeout": timeout,
    })["value"]


def download(dataset, start=None, end=None, *, instruments=None, data_dir=None, background=False, timeout=None):
    """Fetch the published packages needed for an inclusive range (daily by default).

    BT packages contain all instruments for each period. A string or list selects
    valid instrument codes without changing the bytes of the shared packages.
    """
    _options(dataset, timeout, background=background)
    store = _store(data_dir)
    request = _request(store, dataset, start, end)
    result = wait_native_job("sdk.download", _arguments(store, request, instruments) | {"auto": True})
    if result.get("fetch"):
        return _fetch(store, request, timeout, background=background)
    return result["value"]


def load(
    dataset, start=None, end=None, *, instruments=None, factos=None, fields=None, data_dir=None,
    adjust="none", allow_partial=False, start_time=None, end_time=None, auto_download=True, timeout=None,
):
    """Read catalog or registered market data, fetching missing packages as needed.

    The path can include its frequency (e.g. cn/stock/base/1m). Omit instruments
    for all rows, or supply one code or a list. Omit factos for all columns, or
    pass a field name or list to keep those fields after the instrument and time
    columns. fields requests an exact projection. auto_download=False reads offline.
    """
    _options(dataset, timeout, auto=auto_download, partial=allow_partial)
    store = _store(data_dir)
    request = _request(store, dataset, start, end)
    args = _arguments(store, request, instruments, fields=fields, factos=factos, adjust=adjust,
                      start_time=start_time, end_time=end_time)
    staging_dir = store.root / ".state/tmp"
    staging_dir.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix="market-", dir=staging_dir) as staging:
        output = Path(staging) / "query.arrow"
        args.update(partial=allow_partial, auto=auto_download, output=str(output))
        result = wait_native_job("sdk.load", args)
        if result.get("fetch"):
            args["transfer"] = _fetch(store, request, timeout, require_complete=result["complete"])
            result = wait_native_job("sdk.load", args)
        schema = SimpleNamespace(fields=result.get("fields", {}), timezone=result.get("timezone"))
        return result_frame(result, output, schema, list(schema.fields))


class MissingDataError(FQDBError):
    pass


class MissingPackageError(MissingDataError):
    """The requested trading dates lack verified local package coverage."""


def result_frame(result, output, schema, selected):
    if "error" in result:
        error = MissingPackageError if result["type"] == "package" else MissingDataError
        raise error(result["error"])
    if "catalog_read" in result:
        frame = _catalog_frame(result["catalog_read"])
        frame.attrs.update(result["metadata"])
        return frame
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


def _catalog_frame(plan):
    """Apply the JVM's verified file and date selection without converting arbitrary values to JSON."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    from fqdb.catalog.row_order import day_group_slices, single_positive_day

    descriptor = plan["descriptor"]
    key = descriptor.get("instrument")
    time = descriptor.get("time")
    if plan.get("instruments") and not key:
        raise MissingDataError("该数据集不包含标的列，不支持按标的筛选")
    if (plan.get("start") or plan.get("end")) and not time:
        raise MissingDataError("该数据集不包含时间列，不支持按时间筛选")
    columns = list(dict.fromkeys([c for c in (key, time, *plan["fields"]) if c]))
    tables = []
    for item in plan["files"]:
        row_meta = {
            "row_date_runs": item.get("row_date_runs") if item.get("row_date_runs") is not None else item.get("rowDateRuns"),
            "row_date_order": item.get("row_date_order") if item.get("row_date_order") is not None else item.get("rowDateOrder"),
            "daily_rows": item.get("daily_rows") if item.get("daily_rows") is not None else item.get("dailyRows"),
        }
        wanted_days = set(item["days"])
        with open(item["path"], "rb") as stream:
            def check_stamp():
                stat = os.fstat(stream.fileno())
                if stat.st_size != item["size"] or stat.st_mtime_ns != item["modified"]:
                    raise MissingDataError("Catalog package changed during read")

            check_stamp()
            parquet = pq.ParquetFile(stream)
            group_counts = [parquet.metadata.row_group(i).num_rows for i in range(parquet.num_row_groups)]
            try:
                slices = day_group_slices(row_meta, wanted_days, group_counts)
            except ValueError as exc:
                raise MissingDataError(str(exc)) from exc
            if slices is not None:
                # Priority 1 (row_date_runs) or Priority 2 (row_date_order == "daily_rows"):
                # slice physically by archive-date row offsets BEFORE instrument or time filters.
                parts = []
                for group_idx, local_start, count in slices:
                    part = parquet.read_row_group(group_idx, columns=columns)
                    if local_start != 0 or count != group_counts[group_idx]:
                        part = part.slice(local_start, count)
                    parts.append(part)
                check_stamp()
                if not parts:
                    continue
                table = parts[0] if len(parts) == 1 else pa.concat_tables(parts)
                explicit_order = True
            else:
                table = parquet.read(columns=columns)
                check_stamp()
                explicit_order = False
        mask = None
        if not explicit_order:
            static_day = None if time else single_positive_day(row_meta)
            if time:
                # Priority 3: derive archive date from time_column.
                times = table[time]
                local = pc.local_timestamp(times) if pa.types.is_timestamp(times.type) else times
                dates = pc.cast(local, pa.date32())
                mask = pc.is_in(dates, value_set=pc.cast(pa.array(item["days"]), pa.date32()))
            elif static_day is not None and static_day not in wanted_days:
                # Priority 4: single-day static snapshot outside requested days.
                continue
        if time:
            times = table[time]
            for bound, compare in ((plan.get("start"), pc.greater_equal), (plan.get("end"), pc.less_equal)):
                if bound:
                    cond = compare(times, pa.scalar(pd.Timestamp(bound), type=times.type))
                    mask = cond if mask is None else pc.and_(mask, cond)
        if plan.get("instruments"):
            cond = pc.is_in(table[key], value_set=pa.array(plan["instruments"], type=table[key].type))
            mask = cond if mask is None else pc.and_(mask, cond)
        tables.append(table.filter(mask) if mask is not None else table)
    if not tables:
        return pd.DataFrame(columns=plan["fields"])
    frame = pa.concat_tables(tables).to_pandas()
    sort_cols = [c for c in (key, time) if c]
    if sort_cols:
        frame = frame.sort_values(sort_cols, kind="stable", ignore_index=True)
    return frame[plan["fields"]]


def _load_qlib(**kwargs):
    """Export FQDB data into Qlib's native binary format."""
    from .bridge.exporters.qlib import export_qlib

    return export_qlib(**kwargs)


load.qlib = _load_qlib
