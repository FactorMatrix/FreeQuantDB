"""Adjustment factor computation helpers.

Never fabricates unknown adjustment factors as 1.0.
"""

from __future__ import annotations

import numpy as np
import pandas as pd


def compute_cumulative_factor(
    frame: pd.DataFrame,
    *,
    close_col: str = "close",
    prev_close_col: str = "prev_close",
) -> pd.Series | None:
    """Compute a cumulative backward-adjusted factor ratio from close and prev_close.

    Returns None when required columns are missing or contain no valid ratio observations,
    so callers never silently invent a constant 1.0 factor.
    """
    if close_col not in frame.columns or prev_close_col not in frame.columns:
        return None
    close = pd.to_numeric(frame[close_col], errors="coerce").to_numpy(dtype=np.float64)
    prev_close = pd.to_numeric(frame[prev_close_col], errors="coerce").to_numpy(dtype=np.float64)
    if len(close) == 0:
        return None
    factors = np.full(len(close), np.nan, dtype=np.float64)
    valid_prev = np.isfinite(prev_close) & (prev_close > 0)
    if not valid_prev.any():
        return None
    # Start cumulative factor at 1.0 at the first valid observation where close > 0.
    cum = np.nan
    for i in range(len(close)):
        if i == 0:
            if np.isfinite(close[i]) and close[i] > 0:
                cum = 1.0
                factors[i] = cum
            continue
        prev_day_close = close[i - 1]
        if np.isnan(cum):
            if np.isfinite(close[i]) and close[i] > 0:
                cum = 1.0
                factors[i] = cum
            continue
        if np.isfinite(prev_day_close) and prev_day_close > 0 and np.isfinite(prev_close[i]) and prev_close[i] > 0:
            cum *= prev_day_close / prev_close[i]
        factors[i] = cum
    return pd.Series(factors, index=frame.index, dtype=np.float64)
