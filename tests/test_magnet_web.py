"""Dashboard views use the same on-disk descriptors as magnet download actions."""

from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq

from fqdb.catalog.magnet_manifest import SCHEMA_VERSION, dataset_path, package_path
from workbench_http import Resident
from fqdb.util import atomic_json
from gateway_helpers import loopback_config


CN = "cn/stock/base/1d"
OTHER = "xx/index/constituents/daily"
DATE = "2026-11-18"
MON = "2026-11-01"


def _index(scope, fields, instrument, time):
    return {
        "schema_version": SCHEMA_VERSION,
        "name": f"Synthetic test: {scope}",
        "fields": fields,
        "instrument_column": instrument,
        "time_column": time,
    }


def _description(*, first=DATE, last=None, size=1234, rows=1, magnet=None):
    last = last or first
    daily = {first: rows} if first == last else {first: 1, last: rows - 1}
    return {
        "start_date": first,
        "end_date": last,
        "rows": rows,
        "instruments": 1,
        "data_days": len(daily),
        "size_bytes": size,
        "daily_rows": daily,
    } | ({"magnet": magnet} if magnet else {})


def _open(owner):
    return owner.browser()


def refreshed_summary(client):
    from gateway_helpers import wait_for

    response = client.post("/api/action/overview_refresh", json={})
    response.raise_for_status()

    def current():
        result = client.get("/api/console/summary?include_runtime=false")
        result.raise_for_status()
        snapshot = result.json()["snapshot"]
        assert snapshot["state"] != "failed", snapshot
        return result.json() if snapshot["state"] == "ready" else None

    return wait_for(current)


def test_overview_counts_latest_daily_magnet_entries(data_root):
    owner = Resident(loopback_config(data_root / "client"))
    catalog = owner.store.root / "catalog"
    try:
        client = _open(owner)

        def summary():
            refreshed_summary(client)
            response = client.get("/api/console/summary?include_runtime=false")
            assert response.status_code == 200
            return response.json()["latest_daily_magnets"]

        assert summary() is None
        scopes = {
            "ready": {},
            "no-magnet": {},
            "invalid": {},
            "waiting": {},
            "unpublished": {},
            "closed": {"period_states": {DATE.replace("-", ""): 0}},
            "empty": {"kind": "event", "period_states": {DATE.replace("-", ""): 0}},
            "outside": {"provided_range": {"start_date": MON, "end_date": "2026-11-17"}},
            "archive": {},
            "older-archive": {},
        }
        for asset, declarations in scopes.items():
            scope = f"venue/{asset}/records/regular"
            atomic_json(catalog / dataset_path(scope), _index(scope, ["symbol", "date"], "symbol", "date") | declarations)

        def package(asset, period, body):
            atomic_json(catalog / package_path(f"venue/{asset}/records/regular", period), body)

        def missing(*updated):
            return [f"venue/{asset}/records/regular" for asset in sorted(set(scopes) - set(updated))]

        magnet = "magnet:?xt=urn:btih:" + "a" * 40
        package("older-archive", "2026", _description(first=MON, last="2026-11-30", rows=2, magnet=magnet) | {"start_date": "2026-01-01", "end_date": "2026-12-31"})
        assert summary() == {
            "date": DATE, "available": 0, "no_increment": 2, "expected": len(scopes),
            "missing_scopes": missing("closed", "empty"),
        }
        package("ready", "20261118", _description(magnet=magnet))
        package("no-magnet", "20261118", _description())
        package("invalid", "20261118", _description(magnet="invalid"))
        for asset in ("waiting", "closed", "empty", "outside", "archive"):
            package(asset, "20261117", _description(first="2026-11-17", magnet=magnet) | {"end_date": "2026-11-17"})
        package("archive", "202611", _description(first=MON, last=DATE, rows=2, magnet=magnet) | {"end_date": "2026-11-30"})

        today = {
            "date": DATE, "available": 1, "no_increment": 2, "expected": len(scopes),
            "missing_scopes": missing("ready", "closed", "empty"),
        }
        assert summary() == today
        package("waiting", "20261119", _description(first="2026-11-19") | {"end_date": "2026-11-19"})
        package("invalid", "20261120", _description(first="2026-11-20", magnet="invalid") | {"end_date": "2026-11-20"})
        assert summary() == today
        package(
            "waiting", "20261119",
            _description(first="2026-11-19", magnet="magnet:?xt=urn:btih:" + "b" * 40) | {"end_date": "2026-11-19"},
        )
        assert summary() == {
            "date": "2026-11-19", "available": 1, "no_increment": 0, "expected": len(scopes),
            "missing_scopes": missing("waiting"),
        }
    finally:
        owner.close()


def test_overview_latest_daily_publication_includes_weekend_states(data_root):
    owner = Resident(loopback_config(data_root / "client"))
    catalog = owner.store.root / "catalog"
    market = "venue/stock/quotes/daily"
    events = "venue/company/filings/by-event"
    saturday, sunday = "2026-11-21", "2026-11-22"
    market_index = _index(market, ["symbol", "date"], "symbol", "date")
    events_index = _index(events, ["symbol", "date"], "symbol", "date") | {"kind": "event"}
    try:
        client = _open(owner)

        def summary():
            refreshed_summary(client)
            response = client.get("/api/console/summary?include_runtime=false")
            assert response.status_code == 200
            return response.json()["latest_daily_magnets"]

        atomic_json(catalog / dataset_path(market), market_index | {
            "period_states": {saturday.replace("-", ""): 0, sunday.replace("-", ""): 0},
        })
        atomic_json(catalog / dataset_path(events), events_index)
        assert summary() == {
            "date": sunday, "available": 0, "no_increment": 1, "expected": 2, "missing_scopes": [events],
        }

        recorded = catalog / package_path(events, "20261122")
        atomic_json(recorded, _description(first=sunday, magnet="magnet:?xt=urn:btih:" + "a" * 40) | {
            "end_date": sunday,
        })
        assert summary() == {
            "date": sunday, "available": 1, "no_increment": 1, "expected": 2, "missing_scopes": [],
        }

        recorded.unlink()
        atomic_json(catalog / dataset_path(events), events_index | {
            "period_states": {sunday.replace("-", ""): 0},
        })
        assert summary() == {
            "date": sunday, "available": 0, "no_increment": 2, "expected": 2, "missing_scopes": [],
        }
    finally:
        owner.close()


def test_catalog_views_offline_and_manual_file_evidence(data_root, monkeypatch):
    owner = Resident(loopback_config(data_root / "client"))
    catalog = owner.store.root / "catalog"
    client = _open(owner)
    try:

        def forbidden(*args, **kwargs):
            raise AssertionError("Opening and scanning the dashboard must not contact a source")

        monkeypatch.setattr("fqdb.catalog.magnet.MagnetCatalog.sync", forbidden)
        before = refreshed_summary(client)
        assert before["datasets"] == []
        assert owner.store.datasets(), "Database registrations must not populate the directory view"
        assert "更新磁力链接" in client.get("/").text

        dataset = catalog / dataset_path(OTHER)
        fields = ["symbol", "date", "weight"]
        atomic_json(dataset, _index(OTHER, fields, "symbol", "date"))
        descriptor = package_path(OTHER, "20261118")
        actual = owner.store.root / "data" / descriptor.removesuffix(".json")
        actual.parent.mkdir(parents=True)
        pq.write_table(
            pa.table(
                {
                    "symbol": ["TEST1"],
                    "date": [date.fromisoformat(DATE)],
                    "weight": [1.0],
                }
            ),
            actual,
        )
        atomic_json(catalog / descriptor, _description(size=actual.stat().st_size))

        summary = refreshed_summary(client)
        scope = summary["datasets"][0]
        assert (scope["market"], scope["asset"], scope["data_type"], scope["frequency"]) == (
            "xx",
            "index",
            "constituents",
            "daily",
        )
        assert scope["local"] == 1 and scope["published_rows"] == 1
        assert scope["latest_local"] == DATE and scope["latest_magnet"] is None
        assert scope["years"] == {"2026": {"local": 1}}
        assert scope["published_instruments"] == 1
        assert summary["totals"]["bytes"] == actual.stat().st_size
        listing = client.get(
            "/api/console/browse",
            params={
                "dataset": "xx/index/constituents",
                "frequency": "daily",
                "year": 2026,
                "month": 11,
            },
        ).json()
        assert listing["years"] == ["2026"] and listing["year_months"] == {"2026": ["11"]}
        package = listing["items"][0]
        assert (package["magnet_status"], package["local_status"], package["coverage_status"]) == (
            "missing",
            "available",
            "pending",
        )
        response = client.post("/api/action/download_package", json={"catalog_path": descriptor})
        assert response.status_code == 400 and "magnet" in response.json()["error"]
        assert owner.store.tasks() == []

        checked = client.post("/api/action/catalog_check", json={"catalog_path": descriptor}).json()
        assert checked["coverage_status"] == "verified"
        assert checked["observed"]["fields"] == fields and checked["observed"]["data_days"] == 1
        data = client.get("/api/console/package", params={"catalog_path": descriptor}).json()
        assert data["expected"]["instruments"] == data["observed"]["instruments"] == 1

        atomic_json(catalog / descriptor, _description(rows=2, size=actual.stat().st_size))
        invalid = client.get("/api/console/package", params={"catalog_path": descriptor}).json()
        assert invalid["status"] == "anomaly"
        assert any(
            problem["code"] == "rows" and problem["expected"] == 2 and problem["observed"] == 1
            for problem in invalid["issues"]
        )
        dataset.unlink()
        assert refreshed_summary(client)["datasets"] == []
        assert client.get("/api/console/package", params={"catalog_path": descriptor}).status_code == 400
        assert actual.exists()
    finally:
        client.close()
        owner.close()
