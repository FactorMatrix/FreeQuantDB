"""The data-root layout: catalog/, data/ and private runtime state."""

from __future__ import annotations
from pathlib import Path
from .util import FQDBError

INTERNAL = ("state", "staging", "imports", "logs")
LAYOUT_MARKER = {"schema_version": 3, "mode": "canonical"}


def runtime_path(root, name):
    root = Path(root)
    if name == "catalog":
        return root / "catalog"
    if name == "config":
        return root / ".state/config.json"
    if name in INTERNAL:
        return root / ".state" / name
    raise FQDBError(f"Unknown runtime directory: {name}")
