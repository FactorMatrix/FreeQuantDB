import numpy as np
import pandas as pd
import pytest

from fqdb.demo import market_frame, market_schema
from fqdb.util import FQDBError
from fqdb.validation.quality import normalize


def test_native_frame_order_and_source_proof_cross_arrow_record_batches(data_root):
    day = "2026-11-13"
    schema = market_schema("stock", days=[day], frequency="1m")
    sample = market_frame("stock", "1m", days=[day], symbols=["000100.SZ"])
    count = 65_540
    rows = sample.iloc[np.zeros(count, dtype=int)].reset_index(drop=True)
    rows.attrs.clear()
    rows["datetime"] = pd.date_range(f"{day} 09:30", periods=count, freq="us", tz=schema.timezone)
    rows["volume"] = np.arange(count, dtype=float)
    reversed_rows = rows.iloc[np.r_[np.arange(count - 1, -1, -1), count - 1]].reset_index(drop=True)
    source = [day] * len(reversed_rows)
    result = normalize(reversed_rows, schema, trading_dates=source, root=data_root)
    assert result["volume"].tolist() == rows["volume"].tolist()
    assert result["datetime"].is_monotonic_increasing
    assert result.attrs["trading_dates"] == source[:-1]

    source[-1] = "2026-11-12"
    with pytest.raises(FQDBError, match="conflicting duplicate primary key"):
        normalize(reversed_rows, schema, trading_dates=source, root=data_root)
    assert not list((data_root / ".state" / "tmp").glob("frame-*"))
