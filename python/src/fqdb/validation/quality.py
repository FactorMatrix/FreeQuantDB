from __future__ import annotations

import numpy as np
import pandas as pd
import pyarrow as pa

from ..util import FQDBError, day
from ..schema.assets import asset_contract, market_contract

RULES = {}


def register_rule(name, function):
    """A rule accepts a normalized DataFrame and returns a list of actionable errors."""
    RULES[name] = function


def normalize(frame, schema, trading_date=None, *, frequency=None, trading_dates=None):
    schema = schema.for_frequency(frequency) if frequency else schema
    return _normalize_market(frame, schema, trading_date, trading_dates)


def errors(frame, schema, trading_date=None, *, frequency=None, trading_dates=None, check_units=True):
    schema = schema.for_frequency(frequency) if frequency else schema
    return _market_errors(frame, schema, trading_date, trading_dates, check_units)


def validate(frame, schema, trading_date=None, *, frequency=None, trading_dates=None, check_units=True):
    schema = schema.for_frequency(frequency) if frequency else schema
    data = normalize(frame, schema, trading_date, trading_dates=trading_dates)
    failures = errors(data, schema, trading_date, check_units=check_units)
    if failures:
        raise FQDBError("; ".join(failures))
    return data


def _source_dates(frame, schema, trading_date, trading_dates):
    raw = trading_dates if trading_dates is not None else frame.attrs.get("trading_dates")
    if raw is None and trading_date is not None:
        raw = [trading_date] * len(frame)
    if raw is None and "trading_date" in frame:
        raw = frame.trading_date.tolist()
    if raw is None:
        return None
    if isinstance(raw, (str, bytes)) or len(raw) != len(frame):
        raise FQDBError("trading_dates metadata must contain one reliable source trading day per row")
    result = []
    for index, value in enumerate(raw):
        try:
            if pd.isna(value):
                raise ValueError("missing trading day")
            result.append(day(str(value)))
        except Exception as exc:
            raise FQDBError(f"Invalid source trading_date metadata at row {index}: {value!r}") from exc
    return result


def _normalize_market(frame, schema, trading_date, trading_dates):
    data = frame.copy()
    missing, extra = set(schema.fields) - set(data), set(data) - set(schema.fields)
    if missing or extra:
        raise FQDBError(f"Schema fields: missing={sorted(missing)}, undeclared={sorted(extra)}")
    source_dates = _source_dates(frame, schema, trading_date, trading_dates)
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
    # Keep source-day metadata aligned through ordering and duplicate removal,
    # without adding any physical market column to the returned DataFrame.
    marker = "_fqdb_source_trading_date"
    if source_dates is not None:
        data[marker] = source_dates
    duplicates = data[data.duplicated(schema.primary_key, keep=False)]
    if not duplicates.empty:
        for key, group in duplicates.groupby(schema.primary_key, dropna=False):
            if len(group.drop_duplicates()) != 1:
                raise FQDBError(f"conflicting duplicate primary key: {key!r}")
    data = data.drop_duplicates(schema.primary_key).sort_values(schema.primary_key).reset_index(drop=True)
    dates = data.pop(marker).tolist() if marker in data else None
    result = data[list(schema.fields)]
    result.attrs = {"trading_dates": dates} if dates is not None else {}
    return result


def _market_errors(frame, schema, trading_date, trading_dates, check_units):
    from fqdb.backend.query_rules import invalid_symbols
    from fqdb.backend.spring import manage

    contract = asset_contract(schema.asset, market=schema.market)
    frequency = schema.active_frequency or ("1d" if "trading_date" in schema.fields else "1m")
    numeric = [name for name, dtype in schema.fields.items() if dtype == "float64"]
    minima = frame[numeric].min(skipna=True)
    dates = _source_dates(frame, schema, trading_date, trading_dates)
    distinct_dates = sorted(set(dates or ()))
    windows = []
    if frequency == "1m" and dates and schema.sessions:
        grouped = pd.Series(dates, index=frame.index)
        for trading_day in distinct_dates:
            sessions = schema.sessions.get(trading_day)
            if not sessions:
                continue
            group = frame.loc[grouped.eq(trading_day), schema.primary_key[1]]
            within = pd.Series(False, index=group.index)
            naive = 0
            for item in sessions:
                begin, end = pd.Timestamp(item["start"]), pd.Timestamp(item["end"])
                if begin.tzinfo is None or end.tzinfo is None:
                    naive += 1
                else:
                    within |= group.between(begin, end, inclusive="both")
            windows.append({"day": trading_day, "naive": naive, "outside": not bool(within.all())})

    result = manage("quality.market", {
        "asset": schema.asset, "frequency": frequency, "empty": frame.empty,
        "nulls": [col for col in schema.fields if frame[col].hasnans], "nullable": contract.nullable_fields,
        "duplicates": bool(frame.duplicated(schema.primary_key).any()), "checkUnits": bool(check_units),
        "confirmed": schema.units_confirmed, "units": schema.units, "volumeUnits": contract.volume_units,
        "amountUnits": contract.amount_units or market_contract(schema.market).amount_units, "priceUnits": contract.price_units,
        "nonfinite": [col for col in numeric if not np.isfinite(frame[col].dropna()).all()],
        "negative": minima[minima.lt(0)].index.tolist(), "nonpositive": minima[minima.le(0)].index.tolist(),
        "positiveFields": contract.positive_fields,
        "ohlc": not bool(((frame.high < frame[["open", "close", "low"]].max(axis=1))
                          | (frame.low > frame[["open", "close", "high"]].min(axis=1))).any()),
        "sourceDates": dates is not None,
        "dailyConflict": "trading_date" in frame and (dates or []) != frame.trading_date.astype(str).tolist(),
        "partition": day(trading_date) if trading_date else None, "dates": distinct_dates,
        "calendar": schema.calendars.get(frequency) or [], "windows": windows,
        "rules": schema.rules, "plugins": list(RULES),
    })
    failures = result["errors"]
    values = frame.instrument.dropna()
    wrong = invalid_symbols(values.unique(), schema.asset, schema.market)
    diagnostics = [f"row {index}: {wrong[value]}" for index, value in values[values.isin(wrong)].items()] if wrong else []
    position = result["symbolPosition"]
    failures[position:position] = diagnostics
    # Caller-supplied checks receive the original native frame in the order declared by the schema.
    inserted = len(diagnostics)
    for extension in result["plugins"]:
        findings = list(RULES[extension["name"]](frame))
        position = extension["position"] + inserted
        failures[position:position] = findings
        inserted += len(findings)
    return failures
