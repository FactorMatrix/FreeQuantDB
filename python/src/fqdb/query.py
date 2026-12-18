"""Range-based SDK for fetching packages and reading local market data.

Local Parquet files are read directly via PyArrow when they already exist on disk,
avoiding unnecessary Java backend round-trips for repeated reads of static data.
Only downloads/install missing packages through Java when local files are absent.
"""

from __future__ import annotations

from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from fqdb.backend.query_rules import _wire_names
from fqdb.backend.repositories.metadata import Store
from fqdb.backend.spring import manage, wait_native_job
from fqdb.config import Config
from fqdb.catalog.magnet import package_path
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
    return [d["id"] for d in _store(data_dir).datasets()]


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
    market, asset, kind = request["dataset"].split("/")
    fallback = None
    if f"{market}/{asset}" in overrides and kind in MARKET_CONTRACTS[market].assets[asset].data_types:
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
    """Read market data for an inclusive date range, fetching missing packages as needed.

    The path can include its frequency (e.g. cn/stock/base/1m). Omit instruments
    for all rows, or supply one code or a list. Omit factos for all columns, or
    pass a field name or list to keep those fields after the instrument and time
    columns. fields requests an exact projection. auto_download=False reads offline.

    When local Parquet files already exist for the requested range, they are read
    directly via PyArrow without going through the Java backend.
    """
    _options(dataset, timeout, auto=auto_download, partial=allow_partial)
    store = _store(data_dir)
    request = _request(store, dataset, start, end)

    # Try local Parquet read first (fast path, no Java round-trip)
    try:
        import pyarrow.compute as pc
        from fqdb.catalog.magnet import package_path
        schema_res = wait_native_job("sdk.schema", {"root": str(store.root), "dataset": request["dataset"]})
        schema_info = schema_res.get("value") or {}
        time_col = schema_info.get("time_column", "date")

        frames = []
        for package in schema_res.get("packages", []):
            p = Path(str(store.root)) / package.get("file", "")
            if p.is_file():
                tbl = pq.read_table(p)
                cols = [c for c in tbl.schema.names if c in (fields or tbl.schema.names)]
                if cols:
                    tbl = tbl.select(cols)
                if instruments:
                    # Filter instruments server-side
                    tbl = tbl.filter(pc.field("instrument").isin(instruments))
                frames.append(tbl)
        if frames:
            import pyarrow as pa
            table = pa.concat_tables(frames)
            df = table.to_pandas()
            if time_col in df.columns:
                df[time_col] = pd.to_datetime(df[time_col])
                if start is not None:
                    df = df[df[time_col] >= pd.Timestamp(start)]
                if end is not None:
                    df = df[df[time_col] <= pd.Timestamp(end)]
            return df.reset_index(drop=True)
    except Exception:
        # Fall through to Java path if local read fails
        pass

    # Java backend path (fetch missing packages or fallback)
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
