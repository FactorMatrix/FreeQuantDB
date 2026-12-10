"""Minute trading-day index must describe every row group exactly once."""
from types import SimpleNamespace

import pytest

from fqdb.schema.trading_days import MINUTE_DAY_INDEX, encode_minute_day_groups, minute_day_groups
from fqdb.util import FQDBError


def indexed(raw, groups=2):
    return SimpleNamespace(metadata=SimpleNamespace(metadata={MINUTE_DAY_INDEX: raw}, num_row_groups=groups))


def test_minute_index_roundtrip_and_missing_index():
    mapping = {"2026-01-03": [1], "2026-01-02": [0]}
    raw = encode_minute_day_groups(mapping)
    assert raw == b'[["2026-01-02",[0]],["2026-01-03",[1]]]'
    assert minute_day_groups(indexed(raw), "2026-01-01", "2026-01-31") == mapping
    assert minute_day_groups(SimpleNamespace(metadata=SimpleNamespace(metadata={}, num_row_groups=2))) is None


@pytest.mark.parametrize("raw", [
    b"not json", b"[]", b'[["2026-01-02",[true,1]]]',
    b'[["2026-01-02",[0,0]]]', b'[["2026-01-02",[1,0]]]',
    b'[["2026-01-02",[0,2]]]', b'[["2026-01-02",[0]]]',
    b'[["2026-02-30",[0,1]]]', b'[["2026-01-02",[0]],["2026-01-02",[1]]]',
    b'[["2026-02-01",[0,1]]]', b'\xff',
])
def test_invalid_minute_index_is_rejected(raw):
    with pytest.raises(FQDBError, match="minute|Minute"):
        minute_day_groups(indexed(raw), "2026-01-01", "2026-01-31")
