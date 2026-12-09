"""Locate the Vue workbench in a wheel or its source checkout."""

from pathlib import Path

STATIC_DIR = Path(__file__).with_name("static")
if not STATIC_DIR.is_dir() and Path(__file__).resolve().parents[2].name == "src":
    STATIC_DIR = Path(__file__).resolve().parents[4] / "frontend"
