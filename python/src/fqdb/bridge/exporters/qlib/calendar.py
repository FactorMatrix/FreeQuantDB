"""Qlib calendar file writer."""

from __future__ import annotations

from pathlib import Path

from .mapping import qlib_freq_name


def write_calendar(
    output_dir: Path,
    calendar: list[str],
    frequency: str,
    *,
    overwrite: bool = False,
) -> Path:
    """Write sorted, deduplicated calendar labels to calendars/<freq>.txt."""
    cal_dir = output_dir / "calendars"
    cal_dir.mkdir(parents=True, exist_ok=True)
    target = cal_dir / f"{qlib_freq_name(frequency)}.txt"
    if target.exists() and not overwrite:
        raise FileExistsError(f"Qlib calendar file already exists: {target} (pass overwrite=True to replace)")
    content = "\n".join(calendar) + ("\n" if calendar else "")
    target.write_text(content, encoding="utf-8")
    return target
