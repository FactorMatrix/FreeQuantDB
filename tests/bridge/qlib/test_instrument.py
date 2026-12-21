"""Tests for Qlib instrument mapping and universe writer."""

import pytest

from fqdb.bridge.exporters.qlib.instrument import write_instruments
from fqdb.bridge.exporters.qlib.mapping import to_qlib_dir_name, to_qlib_symbol


def test_qlib_symbol_conversion():
    assert to_qlib_symbol("600000.SH") == "SH600000"
    assert to_qlib_symbol("000001.SZ") == "SZ000001"
    assert to_qlib_dir_name("600000.SH") == "sh600000"
    assert to_qlib_dir_name("000001.SZ") == "sz000001"


def test_write_instruments_all_and_rejects_unbacked_universe(tmp_path):
    target = write_instruments(
        tmp_path,
        {"000001.SZ": ("2020-01-02", "2020-01-10"), "600000.SH": ("2020-01-03", "2020-01-10")},
        universe="all",
    )
    assert target == tmp_path / "instruments" / "all.txt"
    assert target.read_text(encoding="utf-8") == (
        "SH600000\t2020-01-03\t2020-01-10\n"
        "SZ000001\t2020-01-02\t2020-01-10\n"
    )

    with pytest.raises(ValueError, match="Historical constituent data"):
        write_instruments(tmp_path, {}, universe="csi300")
