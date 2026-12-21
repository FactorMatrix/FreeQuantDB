"""Tests for Qlib calendar writer."""

import pytest

from fqdb.bridge.common.calendar import build_sorted_calendar
from fqdb.bridge.exporters.qlib.calendar import write_calendar


def test_build_sorted_calendar_dedup_and_order():
    cal = build_sorted_calendar(["2025-01-03", "2025-01-02", "2025-01-03", "2025-01-01"])
    assert cal == ["2025-01-01", "2025-01-02", "2025-01-03"]


def test_write_calendar_and_overwrite_guard(tmp_path):
    target = write_calendar(tmp_path, ["2025-01-02", "2025-01-03"], "1d")
    assert target == tmp_path / "calendars" / "day.txt"
    assert target.read_text(encoding="utf-8") == "2025-01-02\n2025-01-03\n"

    with pytest.raises(FileExistsError):
        write_calendar(tmp_path, ["2025-01-02"], "1d", overwrite=False)

    write_calendar(tmp_path, ["2025-01-02"], "1d", overwrite=True)
    assert target.read_text(encoding="utf-8") == "2025-01-02\n"
