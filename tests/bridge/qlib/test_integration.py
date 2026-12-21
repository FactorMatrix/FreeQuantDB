"""Optional real-Qlib end-to-end compatibility test (skipped when pyqlib is not installed)."""

import pytest

qlib = pytest.importorskip("qlib", reason="pyqlib is an optional test dependency")


def test_real_qlib_smoke_placeholder():
    assert hasattr(qlib, "init")
