"""Qlib binary feature file writer/reader (little-endian float32 with start_index header)."""

from __future__ import annotations

from pathlib import Path

import numpy as np

from .mapping import feature_filename, to_qlib_dir_name


def encode_qlib_bin(values: np.ndarray, start_index: int) -> np.ndarray:
    """Encode a 1-D float array into Qlib's [<f start_index, v0, v1, ...] float32 layout."""
    if start_index < 0:
        raise ValueError(f"start_index must be >= 0, got {start_index}")
    arr = np.asarray(values, dtype="<f4")
    header = np.array([float(start_index)], dtype="<f4")
    return np.concatenate([header, arr])


def write_feature_bin(
    output_dir: Path,
    fqdb_code: str,
    field: str,
    frequency: str,
    values: np.ndarray,
    start_index: int,
    *,
    overwrite: bool = False,
) -> Path:
    """Write a single Qlib feature binary file features/<symbol_lower>/<field>.<freq>.bin."""
    symbol_dir = output_dir / "features" / to_qlib_dir_name(fqdb_code)
    symbol_dir.mkdir(parents=True, exist_ok=True)
    target = symbol_dir / feature_filename(field, frequency)
    if target.exists() and not overwrite:
        raise FileExistsError(f"Qlib feature file already exists: {target} (pass overwrite=True to replace)")
    payload = encode_qlib_bin(values, start_index)
    payload.tofile(target)
    return target


def read_feature_bin(path: Path) -> tuple[int, np.ndarray]:
    """Read a Qlib feature binary file back into (start_index, float32 values)."""
    raw = np.fromfile(path, dtype="<f4")
    if raw.size == 0:
        return 0, np.array([], dtype="<f4")
    return int(raw[0]), raw[1:]
