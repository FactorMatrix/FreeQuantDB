from datetime import date, timedelta
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.catalog.magnet_manifest import dataset_path, package_path
from fqdb.backend.services.core import Owner
from fqdb.util import atomic_json
from fqdb.backend.dashboard.coverage import coverage_timeline, dataset_coverage
from gateway_helpers import loopback_config
from test_magnet_web import _description, _index, _open


def timeline_package(period, daily_rows, *, local="available", magnet="available", status="local", task=None):
    return {
        "period": period,
        "daily_rows": daily_rows,
        "period_kind": {4: "year", 6: "month", 8: "day"}[len(period)],
        "end_date": max(daily_rows),
        "path": f"{period}.parquet.json",
        "start_date": min(day for day, rows in daily_rows.items() if rows),
        "local_status": local,
        "magnet_status": magnet,
        "status": status,
        "task": task,
    }


def test_timeline_orders_calendar_slots_and_uses_the_most_specific_package():
    packages = [
        timeline_package("20260306", {"2026-03-06": 1}),
        timeline_package("20260302", {"2026-03-02": 1}, local="new_version", status="revision"),
        timeline_package("202403", {"2024-03-07": 1}, local="missing", status="missing"),
        timeline_package("2022", {"2022-05-09": 1}),
        timeline_package("2026", {"2026-02-14": 1, "2026-03-01": 1, "2026-03-02": 1, "2026-03-03": 0}),
    ]
    index = {"period_states": {"2026-03-02": "empty", "2026-03-04": "empty"}}
    assert coverage_timeline(index, packages, today=date(2026, 3, 5)) == {
        "year": [
            {"period": "2022", "status": None},
            {"period": "2023", "status": "no_data"},
            {"period": "2024", "status": None},
            {"period": "2025", "status": "no_data"},
        ],
        "month": [
            {"period": "202601", "status": "no_data"},
            {"period": "202602", "status": None},
        ],
        "day": [
            {"period": "20260301", "status": "ready"},
            {"period": "20260302", "status": "revision", "revision": True},
            {"period": "20260303", "status": "empty"},
            {"period": "20260304", "status": "empty"},
            {"period": "20260305", "status": "no_data"},
        ],
    }


@pytest.mark.parametrize("magnet", ["missing", "invalid"])
def test_timeline_requires_local_data_or_a_usable_magnet(magnet):
    task = {"status": "downloading"}
    packages = [
        timeline_package("20260220", {"2026-02-20": 1}, local="missing", magnet=magnet, task=task),
        timeline_package("202603", {"2026-03-01": 1, "2026-03-03": 1}, magnet="missing", task=task),
        timeline_package("20260303", {"2026-03-03": 1}, local="missing", magnet=magnet, task=task),
    ]
    index = {"provided_range": {"start_date": "2026-02-20", "end_date": "2026-03-03"}}
    timeline = coverage_timeline(index, packages, today=date(2026, 3, 4))
    assert timeline["year"] == []
    assert [cell["status"] for cell in timeline["month"]] == ["no_data", "no_data"]
    assert [cell["status"] for cell in timeline["day"]] == ["ready", "no_data", "no_data", "no_data"]


def test_timeline_empty_year_requires_confirmed_full_range_and_is_bounded():
    index = {
        "provided_range": {"start_date": "1900-01-01", "end_date": "2025-01-02"},
        "period_states": {"2025-01-01": "empty"},
    }
    today = date(2026, 1, 1)
    years = coverage_timeline(index, [], today=today)["year"]
    assert (len(years), years[0]["period"]) == (99, "1927")
    assert years[-1] == {"period": "2025", "status": "no_data"}
    index["period_states"]["2025-01-02"] = "empty"
    assert coverage_timeline(index, [], today=today)["year"][-1] == {"period": "2025", "status": "empty"}


def test_timeline_promotes_closed_periods_only_with_a_complete_archive():
    index = {
        "provided_range": {"start_date": "2026-11-30", "end_date": "2026-12-02"},
        "period_states": {"2026-12-01": "empty"},
    }
    daily = [
        timeline_package("20261130", {"2026-11-30": 2}),
        timeline_package("20261202", {"2026-12-02": 3}),
        timeline_package(
            "20261203", {"2026-12-03": 1}, local="missing", status="downloading", task={"status": "downloading"},
        ),
    ]
    archive = timeline_package("202612", {"2026-12-02": 3}, local="missing", status="missing")

    timeline = coverage_timeline(index, daily + [archive], today=date(2026, 12, 9))
    assert timeline["year"] == []
    assert timeline["month"][-1] == {"period": "202611", "status": None}
    assert [cell["period"] for cell in timeline["month"]] == [f"2026{m:02}" for m in range(1, 12)]
    assert timeline["day"][1] == {"period": "20261202", "status": "ready"}
    assert timeline["day"][2] == {"period": "20261203", "status": "no_data"}
    extended = index | {"provided_range": index["provided_range"] | {"end_date": "2026-12-03"}}
    assert coverage_timeline(extended, daily + [archive], today=date(2026, 12, 9))["day"][:3] == [
        {"period": "20261201", "status": "empty"},
        {"period": "20261202", "status": "ready"},
        {"period": "20261203", "status": "downloading"},
    ]

    monthly = daily + [
        timeline_package(
            "202611", {"2026-11-30": 2}, local="missing", status="downloading", task={"status": "downloading"},
        ),
        archive,
    ]
    timeline = coverage_timeline(index, monthly, today=date(2026, 12, 31))
    assert timeline["month"][-1] == {"period": "202611", "status": "downloading"}
    assert coverage_timeline(index, monthly, today=date(2027, 1, 1))["year"] == [
        {"period": "2026", "status": None},
    ]
    annual = timeline_package(
        "2026", {"2026-11-30": 2, "2026-12-02": 3}, local="missing", status="downloading",
        task={"status": "downloading"},
    )
    assert coverage_timeline(index, monthly + [annual], today=date(2027, 1, 1))["year"] == [
        {"period": "2026", "status": "downloading"},
    ]
    del index["period_states"]["2026-12-01"]
    assert coverage_timeline(index, monthly + [annual], today=date(2027, 1, 1))["year"] == [
        {"period": "2026", "status": None},
    ]


def test_coverage_api_reads_only_selected_scope_and_never_verifies_payload(data_root, monkeypatch):
    monkeypatch.setattr("fqdb.backend.dashboard.coverage.service_date", lambda: date(2026, 12, 5))
    owner = Owner(loopback_config(data_root / "client"))
    root = owner.store.root
    scope = "xx/stock/financial/events"
    index = root / "catalog" / dataset_path(scope)
    atomic_json(index, _index(scope, ["symbol", "date"], "symbol", "date") | {"kind": "event"})
    client = _open(owner)
    params = {"dataset": "xx/stock/financial", "frequency": "events"}
    endpoint = "/api/console/coverage"
    try:
        blank = client.get(endpoint, params=params).json()
        assert blank["event_dataset"] and blank["year"] == blank["today"][:4]
        assert blank["days"][-1]["period"] == blank["today"].replace("-", "")
        assert all(day["data_status"] == "no_data" and day["rows"] is None for day in blank["days"])
        params |= {"year": 2026, "month": 11, "last_year": 2026}
        period = "20261118"
        relative = package_path(scope, period)
        file = root / "data" / relative.removesuffix(".json")
        file.parent.mkdir(parents=True)
        pq.write_table(pa.table({"symbol": ["A"], "date": [date(2026, 11, 18)]}), file)
        atomic_json(root / "catalog" / relative, _description(size=file.stat().st_size))
        atomic_json(root / "catalog" / package_path(scope, "2026"), _description(first="2026-02-01"))
        atomic_json(root / "catalog" / package_path(scope, "202611"), _description(first="2026-11-01"))
        from fqdb.catalog import verification

        run_job = verification.wait_native_job

        def footer_only(operation, arguments):
            assert operation == "parquet.evidence" and not arguments["deep"]
            assert arguments["path"] == str(file)
            return run_job(operation, arguments)

        monkeypatch.setattr(verification, "wait_native_job", footer_only)
        monkeypatch.setattr("fqdb.catalog.verification.atomic_json", lambda *args: pytest.fail("cache write"))
        body = client.get(endpoint, params=params).json()
        assert (body["data_dir"], body["window_start"], body["window_end"], body["scope"]) == (
            str(root),
            "2017",
            "2026",
            scope,
        )
        assert body["years"][-1]["counts"] == {"local": 1, "pending": 2}
        assert body["years"][-1]["kinds"] == {"year": 1, "month": 1, "day": 1}
        assert body["months"][10]["counts"] == {"local": 1, "pending": 1}
        assert body["months"][3]["data_status"] == "no_data"
        assert body["months"][3]["missing_days"] == 30
        assert body["days"][17] == {
            "period": period,
            "data_status": "data",
            "rows": 1,
            "download_status": "ready",
            "path": relative,
        }
        assert body["days"][10]["data_status"] == body["days"][18]["data_status"] == "no_data"
        assert (body["latest_local"], body["latest_published"]) == ("2026-11-18", "2026-11-18")
        assert "events" not in body and "event_total" not in body
        assert (
            client.get(endpoint, params=params | {"first_year": 1800, "last_year": 2026}).status_code == 400
        )
        assert client.get(endpoint, params=params | {"month": "0"}).status_code == 400
        assert client.get(endpoint, params=params | {"dataset": "../other"}).status_code == 400
        journal = owner.catalogs.catalog.journal
        atomic_json(journal, {"display-read-must-leave-transaction-alone": True})
        try:
            assert client.get(endpoint, params=params).status_code == 400
            assert journal.exists()
        finally:
            journal.unlink()
    finally:
        client.close()
        owner.close()


def test_sparse_local_archive_does_not_mask_missing_day_package():
    index = {
        "scope": "xx/stock/base/1d",
        "dataset": "xx/stock/base",
        "frequency": "1d",
        "name": "Prices",
        "time_column": "trading_date",
    }
    coarse = index | {
        "path": "2024.parquet.json",
        "period": "2024",
        "period_kind": "year",
        "status": "local",
        "local_status": "available",
        "info_hash": "a",
        "local_hash": "a",
        "version_status": "current",
        "start_date": "2024-02-01",
        "end_date": "2024-04-15",
        "daily_rows": {"2024-02-01": 2, "2024-04-15": 2},
    }
    day = coarse | {
        "path": "20240205.parquet.json",
        "period": "20240205",
        "period_kind": "day",
        "status": "missing",
        "local_status": "missing",
        "magnet_status": "available",
        "info_hash": "b",
        "rows": 4,
        "start_date": "2024-02-05",
        "end_date": "2024-02-05",
        "daily_rows": {"2024-02-05": 4},
    }
    later = day | {
        "path": "20240425.parquet.json",
        "period": "20240425",
        "start_date": "2024-04-25",
        "end_date": "2024-04-25",
        "daily_rows": {"2024-04-25": 4},
    }
    store = Mock(root="/synthetic")
    store.dataset.return_value.calendars = {
        "1d": ["2024-02-01", "2024-02-05", "2024-04-19", "2024-04-25", "2024-04-30"]
    }
    result = dataset_coverage(store, index, [coarse, day, later], year=2024, month=2)
    store.entries_by_hash.assert_not_called()
    assert len(result["days"]) == 29
    assert result["days"][4] == {
        "period": "20240205",
        "data_status": "data",
        "rows": 4,
        "download_status": "missing",
        "path": day["path"],
    }
    assert result["days"][3]["data_status"] == "no_data"
    assert result["latest_local"] == "2024-04-15" and result["latest_published"] == "2024-04-25"
    other = dataset_coverage(store, index, [coarse | {"local_hash": "obsolete"}, day, later], year=2024, month=2)
    assert other["days"][4]["data_status"] == "data"
    april = dataset_coverage(store, index, [coarse, day, later], year=2024, month=4)
    assert april["days"][18]["data_status"] == april["days"][29]["data_status"] == "no_data"


def test_sparse_events_use_calendar_buckets_without_inventing_missing_days():
    index = {
        "scope": "xx/equity/balance_sheet/quarterly",
        "dataset": "xx/equity/balance_sheet",
        "frequency": "quarterly",
        "name": "Quarterly statement",
        "time_column": "date",
        "kind": "event",
    }
    packages = []
    for n in range(205):
        event = date(2024, 1, 1) + timedelta(days=n)
        period = event.strftime("%Y%m%d")
        packages.append(
            index
            | {
                "period": period,
                "period_kind": "day",
                "rows": 1,
                "start_date": event.isoformat(),
                "end_date": event.isoformat(),
                "daily_rows": {event.isoformat(): 1},
                "path": period,
                "local_status": "missing",
                "magnet_status": "available",
                "status": "missing",
            }
        )
    store = Mock(root="/synthetic")
    store.dataset.return_value = None
    result = dataset_coverage(store, index, packages, last_year=2024)
    assert result["event_dataset"] and result["years"][-1]["counts"] == {"missing": 205}
    assert result["latest_local"] is None and result["latest_published"] == packages[-1]["end_date"]
    assert len(result["months"]) == 12 and len(result["days"]) == 31
    assert result["days"][22]["data_status"] == "data"
    assert result["days"][23]["data_status"] == "no_data"


@pytest.mark.parametrize("kind", [None, "market", "event"])
def test_declared_scope_distinguishes_empty_from_missing(kind):
    index = {
        "scope": "xx/stock/notices/daily", "dataset": "xx/stock/notices", "frequency": "daily",
        "name": "财报公告", "time_column": "report date",
        "provided_range": {"start_date": "2024-02-04", "end_date": "2024-02-20"},
        "period_states": {"2024-02-05": "empty"},
    }
    if kind is not None:
        index["kind"] = kind
    store = Mock(root="/synthetic")
    store.dataset.return_value = None
    body = dataset_coverage(store, index, [], year=2024)
    assert body["event_dataset"] == (kind == "event")
    assert body["year"] == "2024" and body["month"] == "02" and body["latest_published"] is None
    assert [day["data_status"] for day in body["days"][2:7]] == [
        "no_data", "no_data", "empty", "no_data", "no_data",
    ]
    assert body["days"][20]["data_status"] == "no_data"
    assert all(day["download_status"] is None and "path" not in day for day in body["days"])
