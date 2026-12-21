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


def export_qlib(
    *,
    market: str = "cn",
    asset: str = "stock",
    instruments: str | Iterable[str] | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    frequency: str = "1d",
    fields: str | Iterable[str] | None = None,
    universe: str = "all",
    output_dir: str | Path,
    overwrite: bool = False,
    data_dir: str | Path | None = None,
    auto_download: bool = False,
    allow_partial: bool = False,
) -> dict[str, Any]:
    """Export FQDB dataset slices into a native Qlib data directory.

    Reuses fqdb.query.load() directly without duplicating Parquet storage or parsing.
    Missing prices are left as NaN (never forward-filled), and unknown adjustment
    factors are never fabricated as 1.0.
    """
    from .... import query as fqdb_query

    freq = normalize_frequency(frequency)
    intraday = is_intraday(freq)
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

    out_root = Path(output_dir).expanduser().resolve()
    out_root.mkdir(parents=True, exist_ok=True)

    scope = f"{market.strip().lower()}/{asset.strip().lower()}/base/{freq}"
    load_fields = [f for f in requested_fields if f != "factor"]
    if "factor" in requested_fields:
        for req in ("close", "prev_close"):
            if req not in load_fields:
                load_fields.append(req)

    frame = fqdb_query.load(
        scope,
        start_date,
        end_date,
        instruments=normalized_instruments,
        factos=load_fields,
        data_dir=data_dir,
        auto_download=auto_download,
        allow_partial=allow_partial,
    )

    if frame.empty:
        cal_path = write_calendar(out_root, [], freq, overwrite=overwrite)
        inst_path = write_instruments(out_root, {}, universe=uni, overwrite=overwrite)
        return {
            "output_dir": str(out_root),
            "scope": scope,
            "frequency": freq,
            "calendar": str(cal_path),
            "instruments_file": str(inst_path),
            "instruments": 0,
            "fields": [],
            "skipped_fields": list(requested_fields),
            "feature_files": 0,
            "rows": 0,
        }

    key_col = "instrument" if "instrument" in frame.columns else frame.columns[0]
    time_col = "datetime" if intraday and "datetime" in frame.columns else (
        "trading_date" if "trading_date" in frame.columns else frame.columns[1]
    )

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
        "scope": scope,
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
