"""Tests for Qlib binary feature writer/reader and adjustment helper."""

import numpy as np
import pandas as pd

from fqdb.bridge.common.adjustment import compute_cumulative_factor
from fqdb.bridge.exporters.qlib.features import read_feature_bin, write_feature_bin


def test_feature_bin_roundtrip_and_nan_preservation(tmp_path):
    values = np.array([10.5, np.nan, 11.25], dtype="<f4")
    path = write_feature_bin(tmp_path, "600000.SH", "close", "1d", values, start_index=5)
    assert path == tmp_path / "features" / "sh600000" / "close.day.bin"
    assert path.stat().st_size == 4 * 4  # header + 3 float32 values

    start_idx, decoded = read_feature_bin(path)
    assert start_idx == 5
    assert np.isclose(decoded[0], 10.5)
    assert np.isnan(decoded[1])
    assert np.isclose(decoded[2], 11.25)


def test_cumulative_factor_tracks_ex_dividend_ratio_and_never_fabricates():
    df = pd.DataFrame({"close": [10.0, 5.2, 5.5], "prev_close": [10.0, 5.0, 5.2]})
    factor = compute_cumulative_factor(df)
    assert factor is not None
    assert np.isclose(factor.iloc[0], 1.0)
    assert np.isclose(factor.iloc[1], 2.0)  # 10.0 / 5.0
    assert np.isclose(factor.iloc[2], 2.0)

    # NaN close gap keeps factor NaN on the missing row and still captures split ratio on resumption.
    gapped = pd.DataFrame({"close": [10.0, np.nan, 5.2], "prev_close": [10.0, np.nan, 5.0]})
    gapped_factor = compute_cumulative_factor(gapped)
    assert gapped_factor is not None
    assert np.isclose(gapped_factor.iloc[0], 1.0)
    assert np.isnan(gapped_factor.iloc[1])
    assert np.isclose(gapped_factor.iloc[2], 2.0)

    missing_prev = pd.DataFrame({"close": [10.0, 11.0]})
    assert compute_cumulative_factor(missing_prev) is None
