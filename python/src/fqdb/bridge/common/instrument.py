"""Common instrument code normalization helpers."""

from __future__ import annotations

from collections.abc import Iterable


def split_instrument(code: str) -> tuple[str, str]:
    """Split a canonical FQDB instrument code like '600000.SH' into ('600000', 'SH')."""
    if not isinstance(code, str) or not code.strip():
        raise ValueError(f"Invalid instrument code: {code!r}")
    text = code.strip()
    if "." in text:
        symbol, exchange = text.rsplit(".", 1)
        if not symbol or not exchange:
            raise ValueError(f"Invalid instrument code: {code!r}")
        return symbol.upper(), exchange.upper()
    return text.upper(), ""


def normalize_instruments(instruments: str | Iterable[str] | None) -> list[str] | None:
    """Normalize single, iterable, or None instrument selectors into a deduplicated list."""
    if instruments is None:
        return None
    if isinstance(instruments, str):
        items = [instruments]
    else:
        items = list(instruments)
    seen: dict[str, None] = {}
    for item in items:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"Invalid instrument entry: {item!r}")
        seen[item.strip().upper()] = None
    return list(seen) if seen else None
