from datetime import date, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.catalog.magnet_manifest import dataset_path, package_path
from fqdb.service.core import Owner
from fqdb.util import atomic_json
from fqdb.web.dashboard.coverage import dataset_coverage
from gateway_helpers import loopback_config
from test_magnet_web import _description, _index, _open


def test_coverage_api_reads_only_selected_scope_and_never_verifies_payload(data_root, monkeypatch):
    owner = Owner(loopback_config(data_root / "client"))
    root = owner.store.root
    scope = "xx/stock/financial/events"
    index = root / "catalog" / dataset_path(scope)
    atomic_json(index, _index(scope, ["symbol", "date"], "symbol", "date"))
    client = _open(owner)
    params = {"dataset": "xx/stock/financial", "frequency": "events"}
    endpoint = "/api/console/coverage"
    try:
        blank = client.get(endpoint, params=params).json()
        assert blank["event_dataset"] and blank["years"] == [] and blank["year"] is None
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
        assert body["months"][3] == {"period": "202604", "state": "bundled", "counts": {}}
        assert body["days"][17] == {
            "period": period,
            "counts": {"local": 1},
            "state": "observed",
            "path": relative,
        }
        assert body["days"][10]["state"] == "bundled" and body["days"][10]["counts"] == {}
        assert body["days"][18]["state"] == "outside_range"
        assert (body["latest_local"], body["latest_published"]) == ("2026-11-18", "2026-11-18")
        assert body["event_total"] == len(body["events"]) == 3
        assert {r["period"] for r in body["events"]} == {"2026", "202611", "20261118"}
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


def test_local_index_is_bound_to_active_hash_and_does_not_inflate_file_counts():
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
    store.entries_by_hash.return_value = {
        "a": SimpleNamespace(
            period="2024",
            dataset=index["dataset"],
            frequency="1d",
            trading_days=["2024-02-01", "2024-02-05", "2024-04-15"],
        )
    }
    result = dataset_coverage(store, index, [coarse, day, later], year=2024, month=2)
    store.entries_by_hash.assert_called_once_with({"a"})
    assert len(result["days"]) == 29
    assert result["days"][4] == {
        "period": "20240205",
        "counts": {"missing": 1},
        "state": "observed",
        "path": day["path"],
    }
    assert result["days"][3]["state"] == "non_session"
    assert result["latest_local"] == "2024-04-15" and result["latest_published"] == "2024-04-25"
    other = dataset_coverage(store, index, [coarse | {"local_hash": "obsolete"}, day, later], month=2)
    assert other["days"][4]["state"] == "listed"
    april = dataset_coverage(store, index, [coarse, day, later], month=4)
    assert april["days"][18]["state"] == "calendar_gap"
    assert april["days"][29]["state"] == "calendar_gap"  # trusted session beyond the newest catalog package


def test_event_timeline_is_bounded_and_counts_unlisted_days_separately():
    index = {
        "scope": "xx/equity/balance_sheet/quarterly",
        "dataset": "xx/equity/balance_sheet",
        "frequency": "quarterly",
        "name": "Quarterly statement",
        "time_column": "date",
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
                "start_date": event.isoformat(),
                "end_date": event.isoformat(),
                "path": period,
                "local_status": "missing",
                "status": "missing",
            }
        )
    store = Mock(root="/synthetic")
    store.dataset.return_value = None
    result = dataset_coverage(store, index, packages)
    assert result["event_dataset"] and result["event_total"] == 205 and len(result["events"]) == 200
    assert result["latest_local"] is None and result["latest_published"] == packages[-1]["end_date"]
    assert result["events"][0]["period"] == packages[-1]["period"]
