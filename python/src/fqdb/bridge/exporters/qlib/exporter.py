"""Orchestrates exporting FQDB datasets into Qlib's native binary format."""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from ...common.adjustment import compute_cumulative_factor
from ...common.calendar import build_sorted_calendar, calendar_index_map
from ...common.fields import normalize_fields
from ...common.frequency import is_intraday, normalize_frequency
from ...common.instrument import normalize_instruments
from .calendar import write_calendar
from .features import write_feature_bin
from .instrument import write_instruments
from .mapping import DEFAULT_QLIB_FIELDS, SUPPORTED_UNIVERSES


def _align_series(
    inst_frame: pd.DataFrame,
    time_col: str,
    cal_map: dict[str, int],
    *,
    intraday: bool,
    start_idx: int,
    end_idx: int,
    column: pd.Series,
) -> np.ndarray:
    """Align a series strictly to the calendar slice [start_idx, end_idx], filling gaps with NaN."""
    length = end_idx - start_idx + 1
    out = np.full(length, np.nan, dtype="<f4")
    ts = pd.to_datetime(inst_frame[time_col], errors="coerce")
    fmt = "%Y-%m-%d %H:%M:%S" if intraday else "%Y-%m-%d"
    vals = pd.to_numeric(column, errors="coerce").to_numpy(dtype="<f4")
    for stamp, val in zip(ts, vals, strict=True):
        if pd.isna(stamp):
            continue
        pos = cal_map.get(stamp.strftime(fmt))
        if pos is not None and start_idx <= pos <= end_idx:
            out[pos - start_idx] = val
    return out


def _resolve_qlib_contract(scope: str, schema: dict[str, Any]) -> tuple[str, str, str, list[str]]:
    """Derive (instrument_column, time_column, frequency, declared_fields) strictly from dataset contract."""
    if not isinstance(schema, dict):
        raise ValueError(f"Dataset contract not found for scope: {scope!r}")
    key_col = schema.get("instrument_column")
    time_col = schema.get("time_column")
    if not isinstance(key_col, str) or not key_col:
        raise ValueError(f"Dataset scope {scope!r} does not declare an instrument_column required by Qlib export")
    if not isinstance(time_col, str) or not time_col:
        raise ValueError(f"Dataset scope {scope!r} does not declare a time_column required by Qlib export")
    raw_freq = None
    market_contract = schema.get("market_contract")
    if isinstance(market_contract, dict) and market_contract.get("bar"):
        raw_freq = market_contract["bar"]
    elif isinstance(schema.get("frequency"), str) and schema["frequency"].strip():
        raw_freq = schema["frequency"]
    if not raw_freq:
        raise ValueError(
            f"Dataset contract for scope {scope!r} does not declare a supported Qlib frequency ('1d' or '1m')"
        )
    freq = normalize_frequency(raw_freq)
    raw_fields = schema.get("fields")
    if isinstance(raw_fields, dict):
        declared = list(raw_fields.keys())
    elif isinstance(raw_fields, list):
        declared = list(raw_fields)
    else:
        declared = []
    return key_col, time_col, freq, declared


def export_qlib(
    scope: str,
    start_date: str | None = None,
    end_date: str | None = None,
    *,
    instruments: str | Iterable[str] | None = None,
    fields: str | Iterable[str] | None = None,
    universe: str = "all",
    output_dir: str | Path,
    overwrite: bool = False,
    data_dir: str | Path | None = None,
    auto_download: bool = False,
    allow_partial: bool = False,
) -> dict[str, Any]:
    """Export FQDB dataset slices into a native Qlib data directory by canonical scope.

    Reuses fqdb.query.load() directly without duplicating Parquet storage or parsing.
    Dataset instrument column, time column, and bar frequency are derived from the
    dataset contract rather than fixed directory depth. Missing prices are left as NaN
    (never forward-filled), and unknown adjustment factors are never fabricated as 1.0.
    """
    from .... import query as fqdb_query
    from .mapping import qlib_freq_name

    if not isinstance(scope, str) or not scope.strip():
        raise ValueError("scope must be a non-empty canonical dataset scope")
    requested_fields = normalize_fields(fields, DEFAULT_QLIB_FIELDS)
    normalized_instruments = normalize_instruments(instruments)
    uni = universe.strip().lower()
    if uni not in SUPPORTED_UNIVERSES:
        raise ValueError(f"Unsupported universe: {universe!r} (supported: {sorted(SUPPORTED_UNIVERSES)})")
    if uni != "all":
        raise ValueError(
            f"Historical constituent data for universe {uni!r} is not available in the current catalog; "
            "refusing to substitute current constituents."
        )

    schema = fqdb_query.dataset_schema(scope, data_dir=data_dir)
    key_col, time_col, freq, declared_fields = _resolve_qlib_contract(scope, schema)
    resolved_scope = schema.get("scope") or scope
    intraday = is_intraday(freq)

    out_root = Path(output_dir).expanduser().resolve()
    out_root.mkdir(parents=True, exist_ok=True)
    if not overwrite:
        cal_target = out_root / "calendars" / f"{qlib_freq_name(freq)}.txt"
        if cal_target.exists():
            raise FileExistsError(f"Qlib calendar file already exists: {cal_target} (pass overwrite=True to replace)")
        inst_target = out_root / "instruments" / f"{uni}.txt"
        if inst_target.exists():
            raise FileExistsError(f"Qlib instruments file already exists: {inst_target} (pass overwrite=True to replace)")

    declared_set = set(declared_fields)
    load_fields: list[str] = []
    for f in requested_fields:
        if f == "factor":
            if not declared_set or {"close", "prev_close"} <= declared_set:
                for req in ("close", "prev_close"):
                    if req not in load_fields:
                        load_fields.append(req)
        elif not declared_set or f in declared_set:
            if f not in load_fields:
                load_fields.append(f)

    if not load_fields:
        raise ValueError(
            f"None of the requested fields {requested_fields!r} are available in scope {resolved_scope!r}"
        )

    frame = fqdb_query.load(
        scope,
        start_date,
        end_date,
        instruments=normalized_instruments,
        fields=load_fields,
        data_dir=data_dir,
        auto_download=auto_download,
        allow_partial=allow_partial,
    )

    if frame.empty:
        cal_path = write_calendar(out_root, [], freq, overwrite=overwrite)
        inst_path = write_instruments(out_root, {}, universe=uni, overwrite=overwrite)
        return {
            "output_dir": str(out_root),
            "scope": resolved_scope,
            "frequency": freq,
            "calendar": str(cal_path),
            "instruments_file": str(inst_path),
            "instruments": 0,
            "fields": [],
            "skipped_fields": list(requested_fields),
            "feature_files": 0,
            "rows": 0,
        }

    calendar = build_sorted_calendar(frame[time_col], intraday=intraday)
    cal_map = calendar_index_map(calendar)
    cal_path = write_calendar(out_root, calendar, freq, overwrite=overwrite)

    exportable_fields: list[str] = []
    skipped_fields: list[str] = []
    for f in requested_fields:
        if f == "factor":
            if "close" in frame.columns and "prev_close" in frame.columns:
                exportable_fields.append(f)
            else:
                skipped_fields.append(f)
        elif f in frame.columns:
            exportable_fields.append(f)
        else:
            skipped_fields.append(f)

    fmt = "%Y-%m-%d %H:%M:%S" if intraday else "%Y-%m-%d"
    ranges: dict[str, tuple[str, str]] = {}
    feature_files = 0

    for code, group in frame.groupby(key_col, sort=True):
        inst_code = str(code)
        ordered = group.sort_values(time_col, kind="stable")
        ts = pd.to_datetime(ordered[time_col], errors="coerce").dropna()
        if ts.empty:
            continue
        labels = [stamp.strftime(fmt) for stamp in ts]
        start_idx = cal_map[labels[0]]
        end_idx = cal_map[labels[-1]]
        ranges[inst_code] = (labels[0], labels[-1])

        factor_series: pd.Series | None = None
        if "factor" in exportable_fields:
            factor_series = compute_cumulative_factor(ordered)

        for field in exportable_fields:
            if field == "factor":
                if factor_series is None:
                    continue
                col_series = factor_series
            else:
                col_series = ordered[field]
            values = _align_series(
                ordered,
                time_col,
                cal_map,
                intraday=intraday,
                start_idx=start_idx,
                end_idx=end_idx,
                column=col_series,
            )
            write_feature_bin(
                out_root,
                inst_code,
                field,
                freq,
                values,
                start_idx,
                overwrite=overwrite,
            )
            feature_files += 1

    inst_path = write_instruments(out_root, ranges, universe=uni, overwrite=overwrite)
    return {
        "output_dir": str(out_root),
        "scope": resolved_scope,
        "frequency": freq,
        "calendar": str(cal_path),
        "instruments_file": str(inst_path),
        "instruments": len(ranges),
        "calendar_days": len(calendar),
        "fields": exportable_fields,
        "skipped_fields": skipped_fields,
        "feature_files": feature_files,
        "rows": int(len(frame)),
    }
