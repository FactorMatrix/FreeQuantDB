"""Common frequency normalization helpers."""

from __future__ import annotations

_ALIASES = {
    "1d": "1d",
    "day": "1d",
    "daily": "1d",
    "1m": "1m",
    "1min": "1m",
    "min": "1m",
    "minute": "1m",
}


def normalize_frequency(frequency: str) -> str:
    """Normalize supported frequency identifiers."""
    if not isinstance(frequency, str) or not frequency.strip():
        raise ValueError(f"Invalid frequency: {frequency!r}")
    key = frequency.strip().lower()
    if key not in _ALIASES:
        raise ValueError(f"Unsupported bridge frequency: {frequency!r} (supported: 1d, 1m)")
    return _ALIASES[key]


def is_intraday(frequency: str) -> bool:
    return normalize_frequency(frequency) == "1m"
