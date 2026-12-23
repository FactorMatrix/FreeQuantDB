"""Detect how the running FreeQuantDB installation was deployed."""

from __future__ import annotations

import importlib.metadata
import json
import os
from pathlib import Path


def detect_install_mode() -> str:
    if os.environ.get("FQDB_CONTAINER") == "1":
        return "docker"
    override = os.environ.get("FQDB_INSTALL_MODE", "").strip().lower()
    if override in {"pip", "docker", "source", "jar"}:
        return override
    try:
        dist = importlib.metadata.distribution("fqdb")
        direct_url = dist.read_text("direct_url.json")
        if direct_url:
            info = json.loads(direct_url)
            if isinstance(info, dict) and info.get("dir_info", {}).get("editable") is True:
                return "source"
    except (importlib.metadata.PackageNotFoundError, OSError, ValueError):
        pass
    here = Path(__file__).resolve()
    for parent in here.parents:
        if (parent / ".git").exists():
            return "source"
    normalized = str(here).replace("\\", "/").lower()
    if "/site-packages/" in normalized or "/dist-packages/" in normalized:
        return "pip"
    return "jar"
