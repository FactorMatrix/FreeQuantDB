from datetime import date, timedelta
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.catalog.magnet_manifest import package_path
from fqdb.service.core import Owner
from fqdb.validation.coverage import dates
from fqdb.web.dashboard.catalog import _package_status
from fqdb.web.dashboard.coverage import dataset_coverage
from gateway_helpers import loopback_config
from test_magnet_web import _index, _open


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


def test_calendar_sums_published_daily_counts_without_reading_parquet_rows(data_root, monkeypatch):
    owner = Owner(loopback_config(data_root))
    catalog = owner.catalogs.catalog
    scope = INDEX["scope"]
    positives = {"2025-01-30": 2, "2025-01-31": 1, "2025-03-01": 4, "2025-03-02": 1}
    daily = {d: positives.get(d, 0) for d in dates("2025-01-29", "2025-03-03")}
    path = data_root / "data" / package_path(scope, "2025").removesuffix(".json")
    path.parent.mkdir(parents=True)
    items = [date.fromisoformat(d) for d, count in positives.items() for _ in range(count)]
    pq.write_table(pa.table({"symbol": ["S"] * len(items), "trading_date": items}), path)
    catalog.write_dataset(scope, _index(scope, ["symbol", "trading_date"], "symbol", "trading_date"))
    catalog.write_package(scope, "2025", {
        "start_date": min(positives), "end_date": max(positives), "size_bytes": path.stat().st_size,
        "rows": 8, "instruments": 1, "trading_days": 4, "daily_rows": daily,
    })

    def forbid_count_scan(*args, **kwargs):
        pytest.fail("A complete public descriptor must supply calendar counts without reading Parquet rows")

    for operation in ("read", "read_row_group", "read_row_groups", "iter_batches"):
        monkeypatch.setattr(pq.ParquetFile, operation, forbid_count_scan)
    client = _open(owner)
    try:
        params = {"dataset": INDEX["dataset"], "frequency": "1d", "year": 2025, "month": 2}
        response = client.get("/api/console/coverage", params=params)
        assert response.status_code == 200
        body = response.json()
        assert [m["rows"] for m in body["months"][:4]] == [3, 0, 5, None]
        assert [d["rows"] for d in body["days"]] == [0] * 28
        assert all(d["source_status"] == "covered" and d["package_status"] == "local" for d in body["days"])

        catalog.write_package(scope, "20250301", {
            "start_date": "2025-03-01", "end_date": "2025-03-01", "size_bytes": 123,
            "rows": 6, "instruments": 1, "trading_days": 1,
            "daily_rows": {"2025-03-01": 6},
        })
        response = client.get("/api/console/coverage", params=params | {"month": 3})
        assert response.status_code == 200
        body = response.json()
        assert next(y for y in body["years"] if y["period"] == "2025")["rows"] == 10
        assert body["months"][2]["rows"] == 7
        assert [d["rows"] for d in body["days"][:4]] == [6, 1, 0, None]
        assert [d["calendar_status"] for d in body["days"][:4]] == [
            "not_downloaded", "ready", "no_increment", "unknown",
        ]
        assert body["days"][0]["package_status"] == "missing"
    finally:
        client.close()
        owner.close()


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
            LAST: 5,
            "2025-02-04": 0,
        },
    )
    latest_day = package("20250203", LAST, LAST, 7)
    year, months, days = summary(store, [coarse, latest_day])
    assert year["rows"] == 10
    assert [row["rows"] for row in months[:3]] == [3, 7, None]
    assert (days[0]["rows"], days[0]["calendar_status"]) == (0, "no_increment")
    assert (days[1]["rows"], days[1]["calendar_status"]) == (None, "unknown")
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


def test_peer_wait_is_downloading_until_the_attempt_ends():
    store = Mock(root="/synthetic")
    day = package("20250203", LAST, LAST, 2, status="no_peers")
    for task_state, expected in (("waiting_metadata_peers", "downloading"), ("failed", "not_downloaded")):
        body = summary(store, [day | {"task": {"status": task_state}}])[2][2]
        assert (body["calendar_status"], body["package_status"]) == (expected, "no_peers")


def test_revision_uses_current_package_paths_for_year_month_and_day():
    store = Mock(root="/synthetic")
    defaults = {"status": "revision", "local_status": "new_version", "version_status": "new_version"}
    # An annual package can explicitly declare a zero beyond its last positive date.
    daily = {FIRST: 3, "2025-02-01": 0, LAST: 5, "2025-03-01": 0}
    annual = package("2025", FIRST, LAST, 8, daily_rows=daily, **defaults)
    feb2 = "2025-02-02"
    month = package("202502", feb2, feb2, 2, daily_rows={feb2: 2}, **defaults)
    day = package("20250203", LAST, LAST, 7, **defaults)
    year, months, days = summary(store, [annual, month, day])
    expected = [annual["path"], month["path"], day["path"]]
    assert year["revision_paths"] == months[1]["revision_paths"] == expected
    assert months[0]["revision_paths"] == months[2]["revision_paths"] == [annual["path"]]
    assert "revision_paths" not in months[3]
    assert [row["path"] for row in days[:3]] == expected
    assert all(row["calendar_status"] == row["package_status"] == "revision" for row in days[:3])
    assert days[0]["rows"] == 0 and days[0]["state"] == "empty"
    assert days[3]["calendar_status"] == "unknown" and "path" not in days[3]


@pytest.mark.parametrize(
    ("task_state", "calendar_status"),
    [("paused", "revision"), ("failed", "revision"), ("waiting_metadata_peers", "downloading"), ("complete", "ready")],
)
def test_revision_pending_during_pause_or_failure_and_clears_when_current(task_state, calendar_status):
    store = Mock(root="/synthetic")
    current = task_state == "complete"
    local, version = ("available", "current") if current else ("new_version", "new_version")
    annual = package(
        "2025", FIRST, LAST, 8, daily_rows={FIRST: 3, "2025-02-01": 0, LAST: 5},
        local_status=local, version_status=version, magnet_status="available",
    )
    task = {"status": task_state, "reason": "no_available_peers" if not current else None}
    result = annual | {"status": _package_status(annual, task), "task": task}
    year, _, days = summary(store, [result])
    assert days[2]["calendar_status"] == calendar_status
    assert days[0]["calendar_status"] == ("no_increment" if current else calendar_status)
    assert ("revision_paths" in year) == (calendar_status == "revision")


def test_remote_archive_cannot_be_split_without_evidence():
    store = Mock(root="/synthetic")
    store.dataset.return_value = None
    coarse = package("2025", FIRST, LAST, 8)
    year, months, days = summary(store, [coarse])
    assert year["rows"] == 8 and months[0]["rows"] is None and months[1]["rows"] is None
    assert (days[0]["rows"], days[0]["state"]) == (None, "bundled")
    assert (days[0]["source_status"], days[0]["package_status"]) == ("unknown", None)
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
    assert (days[0]["state"], days[0]["rows"], days[0]["source_status"]) == ("not_listed", None, "unknown")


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
    assert [d["calendar_status"] for d in body["days"]] == [
        "no_increment", "unknown", "downloading", "unknown", "unknown",
    ]
    historic = dataset_coverage(store, index, [future, published], year=2024, month=2)
    assert len(historic["months"]) == 12 and len(historic["days"]) == 29
    clamped = dataset_coverage(store, index, [], first_year=2030, last_year=2035, year=2032, month=11)
    assert [row["period"] for row in clamped["years"]] == ["2026"]
    assert clamped["days"][-1]["period"] == "20260205"


@pytest.mark.parametrize("frequency", ["1d", "1m"])
def test_legacy_local_dataset_does_not_supply_a_distribution(frequency):
    store = Mock(root="/synthetic")
    parent = package("2025", FIRST, LAST, 5, status="local", local_status="available",
                     frequency=frequency, observed={"start_date": FIRST, "end_date": LAST})
    index = INDEX | {"frequency": frequency}
    year, months, days = summary(store, [parent], index=index)
    assert year["rows"] == 5
    assert [m["rows"] for m in months[:2]] == [None, None]
    assert all(d["calendar_status"] == "unknown" and d["rows"] is None for d in days)
    store.entries_by_hash.assert_not_called()
    store.active_file_evidence.assert_not_called()
    store.dataset.assert_not_called()
