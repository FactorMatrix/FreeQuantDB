"""Tests for fqdb.load.qlib exporter orchestration."""

import numpy as np
import pandas as pd
import pytest

import fqdb
from fqdb.bridge.exporters.qlib.features import read_feature_bin


DAILY_SCHEMA = {
    "scope": "cn/stock/base/1d",
    "instrument_column": "instrument",
    "time_column": "trading_date",
    "market_contract": {"market": "cn", "asset": "stock", "bar": "1d"},
    "fields": {
        "instrument": "string",
        "trading_date": "date",
        "open": "float64",
        "high": "float64",
        "low": "float64",
        "close": "float64",
        "volume": "float64",
        "amount": "float64",
        "prev_close": "float64",
    },
}

MINUTE_SCHEMA = {
    "scope": "cn/stock/base/1m",
    "instrument_column": "instrument",
    "time_column": "datetime",
    "market_contract": {"market": "cn", "asset": "stock", "bar": "1m"},
    "fields": {
        "instrument": "string",
        "datetime": "timestamp",
        "open": "float64",
        "high": "float64",
        "low": "float64",
        "close": "float64",
        "volume": "float64",
        "amount": "float64",
    },
}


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
    monkeypatch.setattr(fqdb.query, "dataset_schema", lambda scope, **kw: DAILY_SCHEMA)
    captured = {}

    def fake_load(scope, start_date=None, end_date=None, **kw):
        captured.update(scope=scope, start_date=start_date, end_date=end_date, **kw)
        return sample.copy()

    monkeypatch.setattr(fqdb.query, "load", fake_load)

    result = fqdb.load.qlib(
        "cn/stock/base/1d",
        "2025-01-01",
        "2025-01-10",
        instruments=["600000.SH", "000001.SZ"],
        fields=["open", "high", "low", "close", "volume", "amount", "factor"],
        output_dir=tmp_path,
    )

    assert captured["scope"] == "cn/stock/base/1d"
    assert captured["start_date"] == "2025-01-01" and captured["end_date"] == "2025-01-10"
    assert "prev_close" in captured["fields"]
    assert result["scope"] == "cn/stock/base/1d"
    assert result["frequency"] == "1d"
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

    # overwrite=False guard fails before modifying files
    with pytest.raises(FileExistsError):
        fqdb.load.qlib("cn/stock/base/1d", output_dir=tmp_path, overwrite=False)

    # overwrite=True succeeds cleanly
    reexported = fqdb.load.qlib("cn/stock/base/1d", output_dir=tmp_path, overwrite=True)
    assert reexported["instruments"] == 2


def test_load_qlib_minute_export_and_unsupported_contracts(tmp_path, monkeypatch):
    sample = pd.DataFrame({
        "instrument": ["600000.SH", "600000.SH"],
        "datetime": ["2025-01-02 09:31:00+08:00", "2025-01-02 09:32:00+08:00"],
        "open": [10.0, 10.1],
        "high": [10.2, 10.3],
        "low": [9.9, 10.0],
        "close": [10.1, 10.2],
        "volume": [500.0, 600.0],
        "amount": [5050.0, 6120.0],
    })
    monkeypatch.setattr(fqdb.query, "dataset_schema", lambda scope, **kw: MINUTE_SCHEMA)
    monkeypatch.setattr(fqdb.query, "load", lambda *a, **kw: sample.copy())

    out = tmp_path / "minute_qlib"
    result = fqdb.load.qlib(
        "cn/stock/base/1m",
        "2025-01-02",
        "2025-01-02",
        fields=["open", "close", "volume", "factor"],
        output_dir=out,
    )
    assert result["frequency"] == "1m"
    assert result["fields"] == ["open", "close", "volume"]
    assert result["skipped_fields"] == ["factor"]
    assert (out / "calendars" / "1min.txt").read_text(encoding="utf-8") == (
        "2025-01-02 09:31:00\n2025-01-02 09:32:00\n"
    )
    start_idx, vals = read_feature_bin(out / "features" / "sh600000" / "close.1min.bin")
    assert start_idx == 0 and np.allclose(vals, [10.1, 10.2])

    # Contract without Qlib frequency must fail explicitly (never guess from scope path!)
    monkeypatch.setattr(
        fqdb.query,
        "dataset_schema",
        lambda scope, **kw: {
            "scope": scope,
            "instrument_column": "instrument",
            "time_column": "date",
            "fields": ["instrument", "date", "events"],
        },
    )
    with pytest.raises(ValueError, match="supported Qlib frequency"):
        fqdb.load.qlib("cn/stock/info/event", output_dir=tmp_path / "bad_freq")

    # Contract without instrument_column must fail explicitly
    monkeypatch.setattr(
        fqdb.query,
        "dataset_schema",
        lambda scope, **kw: {"scope": scope, "time_column": "date", "fields": ["date", "gdp"]},
    )
    with pytest.raises(ValueError, match="instrument_column"):
        fqdb.load.qlib("cn/macro/gdp", output_dir=tmp_path / "bad_key")

    # Old market/asset/frequency positioning kwargs are removed
    with pytest.raises(TypeError):
        fqdb.load.qlib(market="cn", asset="stock", frequency="1d", output_dir=tmp_path / "legacy")
