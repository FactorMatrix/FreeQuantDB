"""Common trading calendar helpers."""

from __future__ import annotations

from collections.abc import Iterable

import pandas as pd


def build_sorted_calendar(values: Iterable, *, intraday: bool = False) -> list[str]:
    """Return sorted, deduplicated calendar labels in ISO date or timestamp format."""
    ts = pd.to_datetime(list(values), errors="coerce")
    ts = ts[~ts.isna()]
    if len(ts) == 0:
        return []
    unique = pd.DatetimeIndex(ts).sort_values().unique()
    if intraday:
        return [item.strftime("%Y-%m-%d %H:%M:%S") for item in unique]
    return [item.strftime("%Y-%m-%d") for item in unique]


def calendar_index_map(calendar: list[str]) -> dict[str, int]:
    """Map calendar labels to integer positions."""
    return {label: idx for idx, label in enumerate(calendar)}
