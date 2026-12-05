from datetime import date, datetime, timedelta
import os
from types import SimpleNamespace
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.publish.paths import immutable_file
from fqdb.schema.trading_days import MINUTE_DAY_INDEX, encode_minute_day_groups
from fqdb.web.dashboard.coverage import dataset_coverage
from fqdb.web.dashboard.record_counts import _parquet_counts


INDEX = {
    "scope": "xx/stock/base/1d",
    "dataset": "xx/stock/base",
    "frequency": "1d",
    "name": "Synthetic prices",
    "time_column": "trading_date",
    "provided_range": {"start_date": "2025-01-01", "end_date": "2025-12-31"},
}
FIRST, LAST = "2025-01-30", "2025-02-03"


def package(period, first, last, rows, **kwargs):
    kind = {4: "year", 6: "month", 8: "day"}[len(period)]
    return (
        INDEX
        | {
            "path": f"{period}.parquet.json",
            "period": period,
            "period_kind": kind,
            "rows": rows,
            "start_date": first,
            "end_date": last,
            "status": "missing",
            "local_status": "missing",
        }
        | kwargs
    )


def summary(store, packages, month=2, index=INDEX):
    result = dataset_coverage(store, index, packages, first_year=2025, last_year=2025, year=2025, month=month)
    return result["years"][0], result["months"], result["days"]


def test_public_daily_counts_replace_overlaps_and_distinguish_known_zero():
    store = Mock(root="/synthetic")
    store.dataset.return_value.calendars = {"1d": [FIRST, "2025-01-31", LAST, "2025-02-07"]}
    coarse = package(
        "2025",
        FIRST,
        LAST,
        8,
        daily_rows={
            FIRST: 3,
            "2025-01-31": 0,
            "2025-02-01": 0,
            "2025-02-02": 0,
            LAST: 5,
            "2025-02-04": 0,
        },
    )
    latest_day = package("20250203", LAST, LAST, 7)
    year, months, days = summary(store, [coarse, latest_day])
    assert year["rows"] == 10
    assert [row["rows"] for row in months[:3]] == [3, 7, None]
    assert (days[0]["rows"], days[0]["state"]) == (0, "non_session")
    assert (days[2]["rows"], days[2]["state"]) == (7, "listed")
    assert (days[2]["source_status"], days[2]["package_status"]) == ("covered", "missing")
    assert days[3]["rows"] == 0
    _, _, january = summary(store, [coarse], month=1)
    assert (january[-1]["rows"], january[-1]["state"]) == (0, "empty")
    store.dataset.return_value = None
    _, _, events = summary(store, [coarse], index=INDEX | {"kind": "event"})
    assert (events[0]["rows"], events[0]["state"]) == (0, "empty")
    assert events[3]["rows"] == 0  # An explicitly covered zero after the last positive date.
    assert (events[4]["rows"], events[4]["state"]) == (None, "unpublished")


def test_remote_archive_cannot_be_split_without_evidence():
    store = Mock(root="/synthetic")
    store.dataset.return_value = None
    coarse = package("2025", FIRST, LAST, 8)
    year, months, days = summary(store, [coarse])
    assert year["rows"] == 8 and months[0]["rows"] is None and months[1]["rows"] is None
    assert (days[0]["rows"], days[0]["state"]) == (None, "bundled")
    assert (days[0]["source_status"], days[0]["package_status"]) == ("covered", "missing")
    latest_day = package("20250203", LAST, LAST, 7)
    assert summary(store, [coarse, latest_day])[0]["rows"] is None
    index = INDEX | {
        "provided_range": {"start_date": "2025-02-01", "end_date": LAST},
        "period_states": {"2025-02-04": "not_provided"},
    }
    assert summary(store, [], index=index)[2][3]["rows"] is None


def test_month_zero_requires_evidence_for_all_days():
    store = Mock(root="/synthetic")
    store.dataset.return_value = None
    states = {(date(2025, 2, 1) + timedelta(days=i)).isoformat(): "empty" for i in range(28)}
    index = INDEX | {"period_states": states}
    _, months, _ = summary(store, [], index=index)
    assert (months[1]["rows"], months[1]["state"]) == (0, "empty")
    del states["2025-02-03"]
    assert summary(store, [], index=index)[1][1]["rows"] is None


def test_market_calendar_without_source_claim_does_not_assert_zero_records():
    store = Mock(root="/synthetic")
    index = {k: v for k, v in INDEX.items() if k != "provided_range"}
    store.dataset.return_value.calendars = {"1d": ["2024-01-02", "2026-01-02"]}
    old = package("20240102", "2024-01-02", "2024-01-02", 2)
    current = package("20260102", "2026-01-02", "2026-01-02", 2)
    year, months, days = summary(store, [old, current], index=index)
    assert year["rows"] is None and all(m["rows"] is None for m in months)
    assert (days[0]["state"], days[0]["rows"], days[0]["source_status"]) == ("non_session", None, "unknown")


def test_overnight_minute_rows_use_the_assigned_session():
    index = {"time_column": "stamp"}
    entry = SimpleNamespace(day_groups={}, frequency="1m")
    package = {"start_date": "2025-03-03", "end_date": "2025-03-04"}
    values = pa.table({"stamp": [datetime(2025, 2, 28, 21), datetime(2025, 3, 3, 21)]})
    assignment = {"2025-03-03": [0], "2025-03-04": [1]}
    for metadata, expected in [
        ({}, None),
        ({MINUTE_DAY_INDEX: encode_minute_day_groups(assignment)}, {"2025-03-03": 1, "2025-03-04": 1}),
    ]:
        output = pa.BufferOutputStream()
        pq.write_table(values.replace_schema_metadata(metadata), output, row_group_size=1)
        with pq.ParquetFile(pa.BufferReader(output.getvalue())) as reader:
            assert _parquet_counts(reader, index, entry, package, project=True) == expected


def test_default_calendar_follows_today_and_future_requests_are_clamped(monkeypatch):
    monkeypatch.setattr("fqdb.web.dashboard.coverage.service_date", lambda: date(2026, 2, 5))
    store = Mock(root="/synthetic")
    store.dataset.return_value = None
    index = {key: value for key, value in INDEX.items() if key != "provided_range"}
    future = package("20260212", "2026-02-12", "2026-02-12", 99)
    published = package("20260203", "2026-02-03", "2026-02-03", 3, status="downloading")
    index["period_states"] = {
        "2026-02-01": "non_session",
        "2026-02-02": "unpublished",
        "2026-02-04": "not_provided",
    }
    body = dataset_coverage(store, index, [future, published])
    assert (body["today"], body["year"], body["month"]) == ("2026-02-05", "2026", "02")
    assert len(body["months"]) == 2 and len(body["days"]) == 5
    assert body["years"][-1]["rows"] == body["months"][-1]["rows"] == 3
    assert [(d["source_status"], d["package_status"], d["rows"]) for d in body["days"]] == [
        ("covered", None, 0),
        ("unpublished", None, None),
        ("covered", "downloading", 3),
        ("not_provided", None, None),
        ("unknown", None, None),
    ]
    historic = dataset_coverage(store, index, [future, published], year=2024, month=2)
    assert len(historic["months"]) == 12 and len(historic["days"]) == 29
    clamped = dataset_coverage(store, index, [], first_year=2030, last_year=2035, year=2032, month=11)
    assert [row["period"] for row in clamped["years"]] == ["2026"]
    assert clamped["days"][-1]["period"] == "20260205"


@pytest.mark.parametrize("rich", [True, False])
def test_old_local_archive_uses_bound_footer_or_date_column(empty_data_root, rich, monkeypatch):
    store = Mock(root=empty_data_root)
    store.dataset.return_value = None
    parent = package(
        "2025",
        FIRST,
        LAST,
        5,
        info_hash="c" * 40,
        local_hash="c" * 40,
        version_status="current",
        local_status="available",
        status="local",
        file="data/xx/stock/base/1d/2025/2025.parquet",
    )
    entry = SimpleNamespace(
        **{key: parent[key] for key in ("info_hash", "file", "period", "dataset", "frequency")},
        trading_days=[FIRST, LAST] if rich else [],
        day_groups={FIRST: [0], LAST: [1]} if rich else {},
    )
    store.entries_by_hash.return_value = {entry.info_hash: entry}
    visible = store.root / entry.file
    visible.parent.mkdir(parents=True)
    first, last = date.fromisoformat(FIRST), date.fromisoformat(LAST)
    pq.write_table(
        pa.table({"trading_date": [first] * 3 + [last] * 2, "price": list(range(5))}),
        visible,
        row_group_size=3 if rich else 5,
    )
    snapshot = immutable_file(store.root, entry)
    snapshot.parent.mkdir(parents=True)
    os.link(visible, snapshot)
    store.active_file_evidence.return_value = {
        entry.file: (entry.info_hash, visible.stat().st_size, visible.stat().st_mtime_ns)
    }
    calls = []
    original = pq.ParquetFile.iter_batches

    def project(reader, *args, **kwargs):
        calls.append(kwargs.get("columns"))
        return original(reader, *args, **kwargs)

    monkeypatch.setattr(pq.ParquetFile, "iter_batches", project)
    year, months, days = summary(store, [parent])
    assert (year["rows"], months[0]["rows"], months[1]["rows"]) == (5, 3, 2)
    assert (days[0]["rows"], days[0]["state"]) == (0, "empty")
    assert (days[2]["rows"], days[2]["state"]) == (2, "observed")
    assert calls == ([] if rich else [["trading_date"]])
    store.dataset.return_value = SimpleNamespace(calendars={"1d": [FIRST, "2025-02-01", LAST]})
    session = summary(store, [parent])[2][0]
    assert (session["rows"], session["state"], session["source_status"], session["package_status"]) == (
        0,
        "calendar_gap",
        "covered",
        "local",
    )
    parent["local_hash"] = "old"
    assert summary(store, [parent])[2][0]["rows"] is None
