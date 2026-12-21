"""Qlib instruments and universe file writers."""

from __future__ import annotations

from pathlib import Path

from .mapping import SUPPORTED_UNIVERSES, to_qlib_symbol


def write_instruments(
    output_dir: Path,
    ranges: dict[str, tuple[str, str]],
    *,
    universe: str = "all",
    overwrite: bool = False,
) -> Path:
    """Write Qlib instruments/<universe>.txt with SYMBOL\\tSTART_DATE\\tEND_DATE lines."""
    key = universe.strip().lower()
    if key not in SUPPORTED_UNIVERSES:
        raise ValueError(f"Unsupported universe: {universe!r} (supported: {sorted(SUPPORTED_UNIVERSES)})")
    if key != "all":
        raise ValueError(
            f"Historical constituent data for universe {key!r} is not available in the current catalog; "
            "refusing to substitute current constituents."
        )
    inst_dir = output_dir / "instruments"
    inst_dir.mkdir(parents=True, exist_ok=True)
    target = inst_dir / f"{key}.txt"
    if target.exists() and not overwrite:
        raise FileExistsError(f"Qlib instruments file already exists: {target} (pass overwrite=True to replace)")
    lines = [
        f"{to_qlib_symbol(code)}\t{start}\t{end}"
        for code, (start, end) in sorted(ranges.items(), key=lambda kv: to_qlib_symbol(kv[0]))
    ]
    target.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
    return target
