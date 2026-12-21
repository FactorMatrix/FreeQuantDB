"""Common field normalization helpers."""

from __future__ import annotations

from collections.abc import Iterable


def normalize_fields(fields: str | Iterable[str] | None, default: list[str]) -> list[str]:
    """Normalize requested fields while preserving order and deduplicating."""
    if fields is None:
        return list(default)
    items = [fields] if isinstance(fields, str) else list(fields)
    if not items:
        raise ValueError("fields must not be empty")
    seen: dict[str, None] = {}
    for item in items:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"Invalid field name: {item!r}")
        seen[item.strip()] = None
    return list(seen)
