"""Unit tests for _catalog_frame() with optional instrument/time dimensions (Catalog v6)."""

from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.query import MissingDataError, _catalog_frame


def _file_item(path, days, *, row_date_runs=None):
    stat = path.stat()
    item = {
        "path": str(path),
        "size": stat.st_size,
        "modified": stat.st_mtime_ns,
        "days": days,
    }
    if row_date_runs is not None:
        item["row_date_runs"] = row_date_runs
    return item


def test_macro_without_instrument_column(tmp_path):
    p = tmp_path / "macro.parquet"
    pq.write_table(
        pa.table({"date": [date(2026, 11, 1), date(2026, 11, 2)], "value": [100.0, 101.5]}),
        p,
    )
    frame = _catalog_frame({
        "descriptor": {"time": "date"},
        "fields": ["date", "value"],
        "files": [_file_item(p, ["2026-11-02"])],
    })
    assert frame["value"].tolist() == [101.5]

    with pytest.raises(MissingDataError, match="标的列"):
        _catalog_frame({
            "descriptor": {"time": "date"},
            "fields": ["date", "value"],
            "instruments": ["X"],
            "files": [_file_item(p, ["2026-11-02"])],
        })


def test_static_snapshot_without_time_column_uses_row_date_runs(tmp_path):
    p = tmp_path / "regions.parquet"
    pq.write_table(
        pa.table({"code": ["US", "CN", "US", "CN", "JP"], "label": ["USA", "China", "USA", "China", "Japan"]}),
        p,
    )
    frame = _catalog_frame({
        "descriptor": {"instrument": "code"},
        "fields": ["code", "label"],
        "files": [_file_item(p, ["2026-12-03"], row_date_runs=[["2026-12-01", 2], ["2026-12-03", 3]])],
    })
    assert frame["code"].tolist() == ["CN", "JP", "US"]

    with pytest.raises(MissingDataError, match="时间列"):
        _catalog_frame({
            "descriptor": {"instrument": "code"},
            "fields": ["code", "label"],
            "start": "2026-12-03T00:00:00",
            "files": [_file_item(p, ["2026-12-03"], row_date_runs=[["2026-12-01", 2], ["2026-12-03", 3]])],
        })

    with pytest.raises(MissingDataError, match="row_date_runs"):
        _catalog_frame({
            "descriptor": {"instrument": "code"},
            "fields": ["code", "label"],
            "files": [_file_item(p, ["2026-12-03"], row_date_runs=[["2026-12-01", 2], ["2026-12-03", 2]])],
        })


def test_table_without_instrument_or_time_column(tmp_path):
    p = tmp_path / "plain.parquet"
    pq.write_table(pa.table({"a": [2, 1], "b": ["y", "x"]}), p)
    frame = _catalog_frame({
        "descriptor": {},
        "fields": ["a", "b"],
        "files": [_file_item(p, ["2026-12-01"])],
    })
    assert frame["a"].tolist() == [2, 1]
    assert frame["b"].tolist() == ["y", "x"]
