"""Shared physical row-range resolver for Catalog v6 archive-date mapping.

Resolution priority (matching Java ``ArchiveRowIndex``):
1. Explicit ``row_date_runs`` physical run list.
2. Explicit ``row_date_order == "daily_rows"`` (rows physically contiguous in
   ascending ISO archive-date order matching positive ``daily_rows`` entries).
3. Caller fallback: ``time_column`` (or legacy embedded row-group index).
4. Caller fallback: single positive day in ``daily_rows`` for static snapshots.
"""

from __future__ import annotations

from datetime import date

import numpy as np
import pyarrow as pa

ROW_DATE_ORDER_KEY = "row_date_order"
ROW_DATE_ORDER_DAILY_ROWS = "daily_rows"


def uses_daily_rows_order(descriptor: dict | None) -> bool:
    return bool(descriptor) and descriptor.get(ROW_DATE_ORDER_KEY) == ROW_DATE_ORDER_DAILY_ROWS


def _valid_iso_date(value) -> str:
    if not isinstance(value, str):
        raise ValueError(f"Invalid ISO date: {value!r}")
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError(f"Invalid ISO date: {value!r}")
    return value


def _non_negative_int(value, field: str) -> int:
    if type(value) is not int or value < 0:
        raise ValueError(f"{field} count must be a non-negative integer")
    return value


def resolve_row_runs(descriptor: dict | None, total_rows: int) -> list[tuple[str, int]] | None:
    """Return ordered ``[(iso_date, positive_count), ...]`` runs, or ``None``.

    Returns ``None`` when neither ``row_date_runs`` nor ``row_date_order: "daily_rows"``
    is declared so callers fall through to Priority 3/4.
    """
    if not descriptor:
        return None
    if total_rows < 0:
        raise ValueError("total_rows must be non-negative")

    raw_runs = descriptor.get("row_date_runs")
    if raw_runs is not None:
        if not isinstance(raw_runs, list) or not raw_runs:
            raise ValueError("row_date_runs must be a non-empty list of [date, positive_count] pairs")
        runs: list[tuple[str, int]] = []
        total = 0
        prev_day = None
        for entry in raw_runs:
            if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                raise ValueError("Each row_date_runs entry must be a [date, count] pair")
            day = _valid_iso_date(entry[0])
            count = _non_negative_int(entry[1], "row_date_runs")
            if count <= 0:
                raise ValueError("row_date_runs count must be a positive integer")
            if day == prev_day:
                raise ValueError("row_date_runs must merge consecutive entries with the same date")
            prev_day = day
            runs.append((day, count))
            total += count
        if total != total_rows:
            raise ValueError(f"row_date_runs counts sum to {total}, expected {total_rows}")
        return runs

    order = descriptor.get(ROW_DATE_ORDER_KEY)
    if order is not None:
        if order != ROW_DATE_ORDER_DAILY_ROWS:
            raise ValueError(f"Unsupported row_date_order: {order!r}")
        daily_rows = descriptor.get("daily_rows")
        if not isinstance(daily_rows, dict) or not daily_rows:
            raise ValueError("row_date_order='daily_rows' requires a non-empty daily_rows map")
        positive = sorted(
            (_valid_iso_date(day), count)
            for day, raw_count in daily_rows.items()
            if (count := _non_negative_int(raw_count, "daily_rows")) > 0
        )
        if not positive:
            raise ValueError("row_date_order='daily_rows' requires at least one positive daily_rows entry")
        total = sum(count for _, count in positive)
        if total != total_rows:
            raise ValueError(f"daily_rows counts sum to {total}, expected {total_rows}")
        return positive

    return None


def single_positive_day(descriptor: dict | None) -> str | None:
    """Priority 4 helper: return the sole positive archive day, or ``None``."""
    daily_rows = (descriptor or {}).get("daily_rows")
    if not isinstance(daily_rows, dict) or not daily_rows:
        return None
    found = None
    for day, raw_count in daily_rows.items():
        count = _non_negative_int(raw_count, "daily_rows")
        if count > 0:
            if found is not None:
                return None
            found = _valid_iso_date(day)
    return found


def day_group_slices(
    descriptor: dict | None,
    wanted_days: set[str],
    group_row_counts: list[int],
) -> list[tuple[int, int, int]] | None:
    """Map requested archive days onto ``(group_index, local_start, row_count)`` slices.

    Returns ``None`` when neither Priority 1 nor Priority 2 applies.
    """
    runs = resolve_row_runs(descriptor, sum(group_row_counts))
    if runs is None:
        return None
    if not wanted_days or not group_row_counts:
        return []

    spans: list[tuple[int, int]] = []
    cursor = 0
    for day, count in runs:
        end = cursor + count
        if day in wanted_days:
            if spans and spans[-1][1] == cursor:
                spans[-1] = (spans[-1][0], end)
            else:
                spans.append((cursor, end))
        cursor = end

    if not spans:
        return []

    slices: list[tuple[int, int, int]] = []
    group_idx = 0
    group_start = 0
    num_groups = len(group_row_counts)
    for start, end in spans:
        while group_idx < num_groups and start < end:
            g_rows = group_row_counts[group_idx]
            g_end = group_start + g_rows
            if g_end <= start:
                group_start = g_end
                group_idx += 1
                continue
            if group_start >= end:
                break
            ov_start = max(start, group_start)
            ov_end = min(end, g_end)
            if ov_end > ov_start:
                slices.append((group_idx, ov_start - group_start, ov_end - ov_start))
            if g_end <= end:
                group_start = g_end
                group_idx += 1
            else:
                break
    return slices


def day_row_mask(
    descriptor: dict | None,
    wanted_days: set[str],
    total_rows: int,
) -> pa.BooleanArray | None:
    """Build a physical-order boolean mask for ``wanted_days``, or ``None``."""
    runs = resolve_row_runs(descriptor, total_rows)
    if runs is None:
        return None
    mask = np.zeros(total_rows, dtype=bool)
    cursor = 0
    for day, count in runs:
        end = cursor + count
        if day in wanted_days:
            mask[cursor:end] = True
        cursor = end
    return pa.array(mask, type=pa.bool_())
