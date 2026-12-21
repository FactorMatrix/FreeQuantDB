"""Tests for fqdb.load.qlib exporter orchestration."""

import numpy as np
import pandas as pd
import pytest

import fqdb
from fqdb.bridge.exporters.qlib.features import read_feature_bin


def test_load_qlib_export_layout_and_gap_alignment(tmp_path, monkeypatch):
    sample = pd.DataFrame({
        "instrument": ["600000.SH", "600000.SH", "000001.SZ", "000001.SZ"],
        "trading_date": ["2025-01-02", "2025-01-06", "2025-01-02", "2025-01-03"],
        "open": [10.0, 10.5, 12.0, 12.1],
        "high": [10.2, 10.8, 12.2, 12.3],
        "low": [9.9, 10.4, 11.9, 12.0],
        "close": [10.1, 10.7, 12.1, 12.2],
        "volume": [1000.0, 1500.0, 2000.0, 2100.0],
        "amount": [10100.0, 16050.0, 24200.0, 25620.0],
        "prev_close": [10.0, 10.1, 11.9, 12.1],
    })
    monkeypatch.setattr(fqdb.query, "load", lambda *a, **kw: sample.copy())

    result = fqdb.load.qlib(
        market="cn",
        asset="stock",
        instruments=["600000.SH", "000001.SZ"],
        start_date="2025-01-01",
        end_date="2025-01-10",
        frequency="1d",
        fields=["open", "high", "low", "close", "volume", "amount", "factor"],
        output_dir=tmp_path,
    )

    assert result["instruments"] == 2
    assert result["calendar_days"] == 3
    assert result["fields"] == ["open", "high", "low", "close", "volume", "amount", "factor"]
    assert (tmp_path / "calendars" / "day.txt").read_text(encoding="utf-8") == (
        "2025-01-02\n2025-01-03\n2025-01-06\n"
    )
    assert (tmp_path / "instruments" / "all.txt").read_text(encoding="utf-8") == (
        "SH600000\t2025-01-02\t2025-01-06\n"
        "SZ000001\t2025-01-02\t2025-01-03\n"
    )

    # 600000.SH is missing 2025-01-03 -> must be NaN (NOT forward-filled!)
    start_idx, close_vals = read_feature_bin(tmp_path / "features" / "sh600000" / "close.day.bin")
    assert start_idx == 0
    assert len(close_vals) == 3
    assert np.isclose(close_vals[0], 10.1)
    assert np.isnan(close_vals[1])
    assert np.isclose(close_vals[2], 10.7)

    # overwrite=False guard
    with pytest.raises(FileExistsError):
        fqdb.load.qlib(output_dir=tmp_path, overwrite=False)
