from datetime import date, timedelta
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.catalog.magnet_manifest import dataset_path, package_path
from fqdb.service.core import Owner
from fqdb.util import atomic_json
from fqdb.web.dashboard.coverage import dataset_coverage, period_progress
from gateway_helpers import loopback_config
from test_magnet_web import _description, _index, _open


def progress_package(period, status="local", *, first=None, last=None):
    kind = {4: "year", 6: "month", 8: "day"}[len(period)]
    prefix = "-".join(filter(None, [period[:4], period[4:6], period[6:]]))
    return {
        "period": period,
        "period_kind": kind,
        "status": status,
        "start_date": first or prefix + {"year": "-01-01", "month": "-01", "day": ""}[kind],
        "end_date": last or prefix + {"year": "-12-31", "month": "-28", "day": ""}[kind],
    }


def test_annual_progress_counts_years_and_keeps_current_months_separate():
    months = [progress_package(f"2026{number:02}") for number in range(1, 10)]
    packages = [progress_package("2025"), progress_package("202509"), progress_package("20250911"), *months]
    result, spans = period_progress(reversed(packages), events=False, current_year=2026)
    assert result == {
        "2025": {"year": {"local": 1}, "month": {}, "day": {}},
        "2026": {"year": {}, "month": {"local": 9}, "day": {}},
    }
    assert spans == {"2025": {"year": ["2025", "2025"]}, "2026": {"month": ["202601", "202609"]}}
    months.extend(progress_package(f"2026{number:02}") for number in range(10, 13))
    current, bounds = period_progress([*months, progress_package("2026")], events=False, current_year=2026)
    assert bounds == {"2026": {"month": ["202601", "202612"]}}
    assert current["2026"] == {"year": {}, "month": {"local": 12}, "day": {}}


def test_closed_year_requires_twelve_distinct_ready_months():
    months = [progress_package(f"2025{number:02}") for number in range(1, 13)]
    days = [progress_package("20251120"), progress_package("20251229")]

    def progress(packages):
        return period_progress(packages, events=False, current_year=2026)[0]["2025"]

    # The December day lies beyond that month's listed coverage.
    assert progress(months + days) == {"year": {"local": 1}, "month": {}, "day": {"local": 1}}
    _, spans = period_progress(months + days, events=False, current_year=2026)
    assert spans == {"2025": {"year": ["2025", "2025"], "day": ["20251229", "20251229"]}}
    assert progress(months + [progress_package("2025", "revision")])["year"] == {"revision": 1}
    assert progress(months[:-1] + days) == {"year": {}, "month": {"local": 11}, "day": {"local": 1}}
    months[-1] = progress_package("202512", "revision")
    assert progress(months + days + [progress_package("20251215")]) == {
        "year": {"revision": 1}, "month": {"local": 11, "revision": 1}, "day": {"local": 2},
    }


def test_month_suppresses_only_covered_days_and_events_keep_native_units():
    packages = [
        progress_package("202409", first="2024-09-07", last="2024-09-24"),
        progress_package("20240906"),
        progress_package("20240912", "missing"),
        progress_package("20240925", "anomaly"),
    ]
    assert period_progress(packages, events=False, current_year=2026)[0]["2024"] == {
        "year": {}, "month": {"local": 1}, "day": {"local": 1, "missing": 1, "anomaly": 1},
    }
    packages.extend(progress_package(f"2024{number:02}") for number in range(1, 13) if number != 9)
    packages.append(progress_package("2024", "missing"))
    assert period_progress(packages, events=True, current_year=2026)[0]["2024"] == {
        "year": {"missing": 1}, "month": {"local": 12}, "day": {"local": 1, "missing": 1, "anomaly": 1},
    }


def test_progress_ranges_include_missing_units_and_exclude_absorbed_units():
    packages = [
        progress_package("20260715", "missing"),
        progress_package("202610", "anomaly"),
        progress_package("20260731"),
        progress_package("20260701"),
        progress_package("20260924", "no_peers"),
        progress_package("202607", first="2026-07-01", last="2026-07-31"),
        progress_package("202601", "missing"),
    ]
    _, spans = period_progress(packages, events=False, current_year=2026)
    assert spans == {"2026": {"month": ["202601", "202610"], "day": ["20260715", "20260924"]}}
    _, spans = period_progress(packages, events=True, current_year=2026)
    assert spans["2026"]["day"] == ["20260701", "20260924"]
    _, spans = period_progress([progress_package("2026")], events=False, current_year=2026)
    assert spans == {}


def test_coverage_api_reads_only_selected_scope_and_never_verifies_payload(data_root, monkeypatch):
    monkeypatch.setattr("fqdb.web.dashboard.coverage.service_date", lambda: date(2026, 12, 5))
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
        assert all(day["source_status"] == "unknown" and day["rows"] is None for day in blank["days"])
        params |= {"year": 2026, "month": 11, "last_year": 2026}
        period = "20261118"
        relative = package_path(scope, period)
        file = root / "data" / relative.removesuffix(".json")
        file.parent.mkdir(parents=True)
        pq.write_table(pa.table({"symbol": ["A"], "date": [date(2026, 11, 18)]}), file)
        atomic_json(root / "catalog" / relative, _description(size=file.stat().st_size))
        atomic_json(root / "catalog" / package_path(scope, "2026"), _description(first="2026-02-01"))
        atomic_json(root / "catalog" / package_path(scope, "202611"), _description(first="2026-11-01"))
        monkeypatch.setattr("fqdb.catalog.verification._coverage", lambda *args: pytest.fail("deep scan"))
        monkeypatch.setattr("fqdb.catalog.verification.atomic_json", lambda *args: pytest.fail("cache write"))
        body = client.get(endpoint, params=params).json()
        assert (body["data_dir"], body["window_start"], body["window_end"], body["scope"]) == (
            str(root),
            "2017",
            "2026",
            scope,
        )
        assert body["years"][-1]["counts"] == {"local": 1, "missing": 2}
        assert body["years"][-1]["kinds"] == {"year": 1, "month": 1, "day": 1}
        assert body["months"][10]["counts"] == {"local": 1, "missing": 1}
        assert body["months"][3] == {"period": "202604", "state": "bundled", "counts": {}, "rows": None}
        assert body["days"][17] == {
            "period": period,
            "counts": {"local": 1},
            "state": "observed",
            "rows": 1,
            "source_status": "covered",
            "package_status": "local",
            "calendar_status": "ready",
            "path": relative,
        }
        assert body["days"][10]["state"] == "bundled" and body["days"][10]["counts"] == {}
        assert body["days"][18]["state"] == "outside_range"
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


def test_local_archive_without_daily_declarations_does_not_mask_missing_day_package():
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
    }
    day = coarse | {
        "path": "20240205.parquet.json",
        "period": "20240205",
        "period_kind": "day",
        "status": "missing",
        "local_status": "missing",
        "info_hash": "b",
        "rows": 4,
        "start_date": "2024-02-05",
        "end_date": "2024-02-05",
    }
    later = day | {
        "path": "20240425.parquet.json",
        "period": "20240425",
        "start_date": "2024-04-25",
        "end_date": "2024-04-25",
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
        "counts": {"missing": 1},
        "state": "listed",
        "rows": 4,
        "calendar_status": "not_downloaded",
        "source_status": "covered",
        "package_status": "missing",
        "path": day["path"],
    }
    assert result["days"][3]["calendar_status"] == "unknown"
    assert result["latest_local"] == "2024-04-15" and result["latest_published"] == "2024-04-25"
    other = dataset_coverage(store, index, [coarse | {"local_hash": "obsolete"}, day, later], year=2024, month=2)
    assert other["days"][4]["state"] == "listed"
    april = dataset_coverage(store, index, [coarse, day, later], year=2024, month=4)
    assert april["days"][18]["calendar_status"] == "unknown"
    assert april["days"][29]["calendar_status"] == "unknown"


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
                "path": period,
                "local_status": "missing",
                "status": "missing",
            }
        )
    store = Mock(root="/synthetic")
    store.dataset.return_value = None
    result = dataset_coverage(store, index, packages, last_year=2024)
    assert result["event_dataset"] and result["years"][-1]["counts"] == {"missing": 205}
    assert result["latest_local"] is None and result["latest_published"] == packages[-1]["end_date"]
    assert len(result["months"]) == 12 and len(result["days"]) == 31
    assert result["days"][22]["state"] == "listed"
    assert result["days"][23]["state"] == "outside_range"


@pytest.mark.parametrize("kind", [None, "market", "event"])
def test_declared_scope_distinguishes_empty_unpublished_and_unprovided(kind):
    index = {
        "scope": "xx/stock/notices/daily", "dataset": "xx/stock/notices", "frequency": "daily",
        "name": "财报公告", "time_column": "report date",
        "provided_range": {"start_date": "2024-02-04", "end_date": "2024-02-20"},
        "period_states": {"2024-02-05": "empty", "2024-02-07": "not_provided"},
    }
    if kind is not None:
        index["kind"] = kind
    store = Mock(root="/synthetic")
    store.dataset.return_value = None
    body = dataset_coverage(store, index, [], year=2024)
    assert body["event_dataset"] == (kind == "event")
    assert body["year"] == "2024" and body["month"] == "02" and body["latest_published"] is None
    assert [day["state"] for day in body["days"][2:7]] == [
        "not_provided", "unpublished", "empty", "unpublished", "not_provided",
    ]
    assert body["days"][20]["state"] == "not_provided"
    assert all(not day["counts"] and "path" not in day for day in body["days"])
    coarse = progress_package("2024", first="2024-02-10", last="2024-02-14") | {"local_status": "missing"}
    assert dataset_coverage(store, index, [coarse], year=2024)["days"][11]["state"] == "bundled"
    states_only = {key: value for key, value in index.items() if key != "provided_range"}
    assert dataset_coverage(store, states_only, [], year=2024)["days"][5]["state"] == "not_listed"
    bounds_only = {key: value for key, value in index.items() if key != "period_states"}
    assert dataset_coverage(store, bounds_only, [], year=2024)["days"][4]["state"] == "unpublished"
