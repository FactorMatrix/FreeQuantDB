"""Qlib-specific naming, frequency, and symbol mapping rules."""

from __future__ import annotations

from ...common.frequency import normalize_frequency
from ...common.instrument import split_instrument

QLIB_FREQ_SUFFIX = {
    "1d": "day",
    "1m": "1min",
}

DEFAULT_QLIB_FIELDS = ["open", "high", "low", "close", "volume", "amount"]

SUPPORTED_UNIVERSES = {"all", "csi300", "csi500", "csi1000"}


def qlib_freq_name(frequency: str) -> str:
    """Map canonical frequency ('1d', '1m') to Qlib frequency name ('day', '1min')."""
    return QLIB_FREQ_SUFFIX[normalize_frequency(frequency)]


def to_qlib_symbol(fqdb_code: str) -> str:
    """Convert '600000.SH' -> 'SH600000' (Qlib instruments file format)."""
    symbol, exchange = split_instrument(fqdb_code)
    return f"{exchange}{symbol}" if exchange else symbol


def to_qlib_dir_name(fqdb_code: str) -> str:
    """Convert '600000.SH' -> 'sh600000' (Qlib features subdirectory name)."""
    return to_qlib_symbol(fqdb_code).lower()


def feature_filename(field: str, frequency: str) -> str:
    """Return Qlib feature binary filename, e.g. 'close.day.bin' or 'close.1min.bin'."""
    return f"{field.strip().lower()}.{qlib_freq_name(frequency)}.bin"
