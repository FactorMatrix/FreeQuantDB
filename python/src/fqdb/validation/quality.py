"""Pandas and Arrow ABI for Java normalization, built-in market checks and external Python rules."""

from base64 import b64encode
from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
import pyarrow as pa

from ..backend.spring import manage, wait_native_job
from ..schema.market import arrow_schema
from ..util import FQDBError

RULES = {}


def register_rule(name, function):
    """A rule accepts a normalized DataFrame and returns a list of actionable errors."""
    RULES[name] = function


@lru_cache(maxsize=128)
def _shape(actual, expected, explicit, attribute, partition, column):
    return manage("frame_quality.shape", {
        "actual": actual, "expected": expected, "explicit": explicit, "attribute": attribute,
        "partition": partition, "column": column,
    })


def _cast(frame, schema):
    data = frame.copy(deep=False)
    for name, dtype in schema.fields.items():
        try:
            if dtype == "string":
                wrong = data[name].notna() & ~data[name].map(lambda value: isinstance(value, str))
                if wrong.any():
                    raise ValueError("instrument must remain a string; numeric codes lose leading zeroes")
                data[name] = data[name].astype("string")
            elif dtype == "timestamp":
                times = pd.to_datetime(data[name])
                if times.dt.tz is None:
                    raise ValueError("timezone is required; declare the source timezone before conversion")
                if times.dt.nanosecond.fillna(0).ne(0).any():
                    raise ValueError("timestamp has sub-microsecond precision; refusing silent truncation")
                data[name] = times.dt.tz_convert(schema.timezone).dt.as_unit("us")
            elif dtype == "date":
                values = pd.to_datetime(data[name])
                if values.dt.tz is not None or not values.dropna().eq(values.dropna().dt.normalize()).all():
                    raise ValueError("trading_date must be a date, not a timestamp with intraday time")
                data[name] = values.dt.date
            else:
                if pd.api.types.is_bool_dtype(data[name]):
                    raise ValueError("boolean values are not market prices or quantities")
                data[name] = pa.array(data[name], type=pa.type_for_alias(dtype), from_pandas=True).to_numpy(
                    zero_copy_only=False
                )
        except Exception as exc:
            raise FQDBError(f"Invalid field {name} ({dtype}): {exc}") from exc
    return data[list(schema.fields)]


def _stream(output, table):
    with pa.ipc.new_stream(output, table.schema) as writer:
        writer.write_table(table, max_chunksize=65536)


def _inspect_bytes(table, request, root):
    if table.nbytes <= 384 * 1024 and len(table) <= 8192:
        with pa.BufferOutputStream() as output:
            _stream(output, table)
            request["ipc"] = b64encode(output.getvalue()).decode("ascii")
        return wait_native_job("frame_quality.inspect", request)["result"]
    if root is None:
        from ..config import Config
        root = Config().root
    staging = Path(root) / ".state" / "tmp"
    staging.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="frame-", dir=staging) as temporary:
        path, index = Path(temporary) / "frame.arrow", Path(temporary) / "order.bin"
        with pa.OSFile(str(path), "wb") as output:
            _stream(output, table)
        result = wait_native_job("frame_quality.inspect", request | {"path": str(path), "output": str(index)})["result"]
        if result.pop("ordered", False):
            result["order"] = np.fromfile(index, dtype=">i4").astype(np.intp)
        return result


def _frame(frame, schema, trading_date, trading_dates, check_units, mode, root):
    from .files import quality_contract

    expected = tuple(schema.fields)
    source = _shape(tuple(frame) if mode != "errors" else expected, expected,
                    trading_dates is not None, frame.attrs.get("trading_dates") is not None,
                    trading_date is not None, "trading_date" in frame)
    raw = {"explicit": trading_dates, "attribute": frame.attrs.get("trading_dates"),
           "column": frame.get("trading_date")}.get(source)
    data = _cast(frame, schema)
    table = pa.Table.from_pandas(data, schema=arrow_schema(schema), preserve_index=False).replace_schema_metadata(None)
    frequency = schema.active_frequency or ("1d" if "trading_date" in schema.fields else "1m")
    names = ("id", "fields", "frequency_fields", "frequencies", "active_frequency", "timezone")
    if mode != "normalize":
        names += ("rules", "units", "units_confirmed", "calendars", "sessions")
    request = {
        "mode": mode, "rows": len(data), "source": source,
        "schema": {name: getattr(schema, name) for name in names}, "frequency": frequency,
        "contract": quality_contract(schema.id) if mode != "normalize" else {}, "plugins": list(RULES),
        "partition": str(trading_date) if trading_date is not None else None, "check_units": check_units,
    }
    labels = None
    if raw is not None:
        count = -1 if isinstance(raw, (str, bytes)) else len(raw)
        request["proof_count"] = count
        if count == len(data):
            labels = [None if value is None or value is pd.NA or value is pd.NaT else str(value) for value in raw]
            if trading_date is not None and all(label == request["partition"] for label in labels):
                request["source"] = "partition"
            else:
                table = table.append_column("_fqdb_source_date", pa.array(labels, type=pa.string()))
    result = _inspect_bytes(table, request, root)
    if mode != "errors":
        order = result.get("order")
        if order is not None:
            data = data.iloc[order]
        data = data.reset_index(drop=True)
        if request["source"] == "partition":
            labels = [result["partition"]] * len(data)
        elif labels is not None:
            aliases = result["aliases"]
            if aliases or order is not None:
                labels = [aliases.get(labels[i], labels[i]) for i in (order if order is not None else range(len(labels)))]
        data.attrs = {"trading_dates": labels} if labels is not None else {}
    if mode == "normalize":
        return data, []
    failures = result["errors"]
    checked = frame if mode == "errors" else data
    diagnostics = [f"row {checked.index[d['row']]}: Invalid {schema.asset} instrument code or suffix: {d['value']!r}"
                   for d in result["diagnostics"]]
    position = result["symbolPosition"]
    failures[position:position] = diagnostics
    inserted = len(diagnostics)
    for extension in result["plugins"]:
        findings = list(RULES[extension["name"]](checked))
        position = extension["position"] + inserted
        failures[position:position] = findings
        inserted += len(findings)
    return data, failures


def normalize(frame, schema, trading_date=None, *, frequency=None, trading_dates=None, root=None):
    return _frame(frame, schema.for_frequency(frequency) if frequency else schema, trading_date, trading_dates,
                  True, "normalize", root)[0]


def errors(frame, schema, trading_date=None, *, frequency=None, trading_dates=None, check_units=True, root=None):
    return _frame(frame, schema.for_frequency(frequency) if frequency else schema, trading_date, trading_dates,
                  check_units, "errors", root)[1]


def validate(frame, schema, trading_date=None, *, frequency=None, trading_dates=None, check_units=True, root=None):
    data, failures = _frame(frame, schema.for_frequency(frequency) if frequency else schema, trading_date, trading_dates,
                            check_units, "validate", root)
    if failures:
        raise FQDBError("; ".join(failures))
    return data
