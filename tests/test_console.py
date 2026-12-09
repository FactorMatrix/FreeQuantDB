from datetime import date, timedelta
import os

from starlette.testclient import TestClient
import pyarrow.parquet as pq
import pytest

from fqdb.catalog.magnet_manifest import dataset_path, json_object, package_path
from fqdb.config import Config
from fqdb.publish.paths import immutable_file
from fqdb.backend.services.core import Owner
from fqdb.util import atomic_json
from fqdb.web.app import create_app
from test_contracts import prepare_inputs, sample_frame, sample_schema


SCOPE = {"dataset": "cn/stock/base", "frequency": "1d"}
IDENTITY = "cn/stock/base/1d"


@pytest.fixture
def console_client(data_root):
    owner = Owner(Config(data_root))
    owner.shutdown = lambda: None
    owner.start()
    client = TestClient(create_app(owner, "console-test"), base_url="http://127.0.0.1")
    assert (
        client.post(
            "/api/action/gateway_open", json={}, headers={"Authorization": "Bearer console-test"}
        ).status_code
        == 200
    )
    assert client.get("/").status_code == 200
    inputs = prepare_inputs(data_root)
    owner.dispatch("register", sample_schema().to_dict())
    owner.dispatch("publish", SCOPE | {"input_path": inputs["input"]})
    try:
        yield client, owner
    finally:
        client.close()
        owner.close()


def console(client, view, **params):
    response = client.get(f"/api/console/{view}", params=None if view == "summary" else SCOPE | params)
    assert response.status_code == 200, response.text
    return response.json()


def test_workbench_revalidates_assets_and_compresses_large_summaries(console_client):
    client, _ = console_client
    asset = client.get("/static/app.js", headers={"Accept-Encoding": "gzip"})
    assert asset.status_code == 200 and asset.headers["content-encoding"] == "gzip"
    assert asset.headers["cache-control"] == "private, no-cache"
    cached = client.get("/static/app.js", headers={"If-None-Match": asset.headers["etag"]})
    assert cached.status_code == 304 and cached.content == b""
    assert cached.headers["vary"] == "Accept-Encoding"
    part = client.get("/static/app.js", headers={"Range": "bytes=0-15", "Accept-Encoding": "gzip"})
    assert part.status_code == 206 and part.content == asset.content[:16] and "content-encoding" not in part.headers
    path = "/api/console/summary?include_runtime=false"
    plain = client.get(path, headers={"Accept-Encoding": "gzip;q=0, identity"})
    assert "content-encoding" not in plain.headers
    zipped = client.get(path, headers={"Accept-Encoding": "gzip"})
    assert zipped.json() == plain.json()
    assert zipped.headers["cache-control"] == "no-store" and zipped.headers["content-encoding"] == "gzip"
    assert int(zipped.headers["content-length"]) < len(plain.content)


def test_publishing_exposes_only_written_catalog_and_query_schema(console_client, monkeypatch):
    client, owner = console_client
    monkeypatch.setattr("fqdb.backend.dashboard.catalog.service_date", lambda: date(2026, 11, 14))
    summary = console(client, "summary")
    assert summary["totals"]["registered"] == 1
    assert summary["totals"]["published_datasets"] == 1
    assert summary["totals"]["local_files"] == 2
    row = summary["datasets"][0]
    assert row["event_dataset"] is False
    assert row["coverage_timeline"]["year"] == []
    assert row["coverage_timeline"]["month"][-1] == {"period": "202610", "status": "no_data"}
    assert row["coverage_timeline"]["day"][-3:] == [
        {"period": "20261112", "status": "ready"},
        {"period": "20261113", "status": "ready"},
        {"period": "20261114", "status": "no_data"},
    ]
    assert (row["market"], row["asset"], row["data_type"]) == ("cn", "stock", "base")
    assert row["status"] == "local" and row["published_rows"] == 4
    assert row["published_instruments"] is None, "Distinct instruments cannot be summed across packages"
    browsing = console(client, "browse", year=2026, month=11, limit=1)
    assert browsing["years"] == ["2026"] and browsing["year_months"]["2026"] == ["11"]
    assert len(browsing["items"]) == 1 and browsing["total"] == 2
    package = client.get("/api/console/package", params={"catalog_path": browsing["items"][0]["path"]}).json()
    assert package["query_supported"] and package["version_status"] == "current"
    assert package["info_hash"] in {e.info_hash for e in owner.store.entries()}
    dataset = console(client, "dataset")
    assert "close" in dataset["schema"]["fields"] and dataset["schema"]["query_supported"]
    assert dataset["symbols"] == ["000100.SZ", "600000.SH"]
    assert (
        client.get(
            "/api/console/browse",
            params=SCOPE
            | {
                "start_date": "2027-01-01",
                "end_date": "2026-01-01",
            },
        ).status_code
        == 400
    )


def test_archive_plan_chooses_one_covering_package_and_keeps_revision_history(console_client):
    client, owner = console_client
    original = owner.store.entries()[0]
    archived = owner.dispatch("aggregate", SCOPE | {"granularity": "year", "period": "2026"})["entries"][0]
    scopes = (
        {"start_date": original.trading_date, "end_date": original.trading_date},
        {"year": 2026, "month": 11},
        {"year": 2026},
    )
    for dates in scopes:
        result = client.post("/api/console/plan", json=SCOPE | dates).json()
        assert result["total"] == 1 and result["ready"] == 1
        assert result["items"][0]["entry"]["info_hash"] == archived["info_hash"]
    prior = immutable_file(owner.config.root, original).read_bytes()
    source = owner.config.root / ".state/imports/SYNTHETIC-stock.csv"
    sample_frame(days=[original.trading_date], correction=2).to_csv(source, index=False)
    revised = owner.dispatch("publish", SCOPE | {"input_path": str(source)})["entries"][0]
    assert revised["version"] == 2 and revised["file"] == original.file
    assert immutable_file(owner.config.root, original).read_bytes() == prior
    assert revised["info_hash"] != original.info_hash
    current = client.get(
        "/api/console/package",
        params={
            "catalog_path": package_path(IDENTITY, original.period),
        },
    ).json()
    assert current["version_status"] == "current" and current["info_hash"] == revised["info_hash"]


def test_query_reports_missing_symbol(console_client):
    client, _ = console_client
    query = {
        "instruments": ["000100.SZ", "999999.SZ"],
        "start_date": "2026-11-12",
        "end_date": "2026-11-13",
        "limit": 1,
    }
    assert client.post("/api/query", json=query).status_code == 400
    assert client.get("/api/console/nonexistent").status_code == 404


def test_package_and_calendar_use_the_old_local_file_and_new_catalog_counts(console_client):
    client, owner = console_client
    entry = owner.store.entries()[0]
    root = owner.store.root
    relative = package_path(IDENTITY, entry.period)
    descriptor = root / "catalog" / relative
    revised = json_object(descriptor.read_bytes())
    revised["magnet"] = "magnet:?xt=urn:btih:" + "d" * 40
    revised["rows"] += 1
    revised["daily_rows"][entry.trading_date] = revised["rows"]
    atomic_json(descriptor, revised)

    def detail():
        return client.get("/api/console/package", params={"catalog_path": relative}).json()

    def local_day():
        day = date.fromisoformat(entry.trading_date)
        return console(client, "coverage", year=day.year, month=day.month)["days"][day.day - 1]

    row = detail()
    assert row["version_status"] == "new_version" and row["coverage_download_status"] == "revision"
    assert row["observed"]["rows"] + 1 == row["rows"] == revised["rows"]
    assert (local_day()["download_status"], local_day()["rows"]) == ("revision", revised["rows"])

    # An old active identity alone doesn't prove the visible file still exists or contains that version.
    visible = root / entry.file
    old_stat = visible.stat()
    old_bytes = visible.read_bytes()
    visible.unlink()
    assert detail()["coverage_download_status"] == local_day()["download_status"] == "missing"
    visible.write_bytes(b"synthetic corrupt file")
    damaged = detail()
    assert damaged["coverage_download_status"] == "missing" and damaged["version_status"] == "unknown"
    visible.write_bytes(old_bytes)
    os.utime(visible, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns + 2_000_000_000))
    revised["rows"] -= 1
    revised["daily_rows"][entry.trading_date] = revised["rows"]
    atomic_json(descriptor, revised)
    unverified = detail()
    assert unverified["coverage_download_status"] == "missing"
    assert [i["code"] for i in unverified["issues"]] == ["unverified_version"]
    visible.unlink()
    revised.pop("magnet")
    atomic_json(descriptor, revised)
    assert detail()["coverage_download_status"] is local_day()["download_status"] is None


def test_summary_can_omit_native_status(console_client, monkeypatch):
    client, owner = console_client

    def reject_status():
        pytest.fail("Catalog-only summary requested native status")

    monkeypatch.setattr(owner.seeding, "status", reject_status)
    response = client.get("/api/console/summary", params={"include_runtime": "false"})
    assert response.status_code == 200
    assert response.json()["totals"]["published"] == 2
    assert "runtime" not in response.json()
    assert client.get("/api/console/summary", params={"include_runtime": "invalid"}).status_code == 400


def test_catalog_views_read_without_the_catalog_write_lock(console_client, monkeypatch):
    client, owner = console_client
    catalog = owner.catalogs.catalog

    def reject_lock():
        pytest.fail("Dashboard reads must not acquire the catalog write lock")

    monkeypatch.setattr(catalog, "_locked", reject_lock)
    assert console(client, "summary")["totals"]["local_files"] == 2
    assert console(client, "dataset")["schema"]["query_supported"]
    packages = console(client, "browse")["items"]
    assert len(packages) == 2
    response = client.get("/api/console/package", params={"catalog_path": packages[0]["path"]})
    assert response.status_code == 200
    assert response.json()["version_status"] == "current"


def test_catalog_views_only_inspect_the_selected_scope_or_package(console_client, monkeypatch):
    from fqdb.catalog import magnet

    client, owner = console_client
    other = "xx/instrument/reference/1d"
    root = owner.config.root
    dataset = root / "catalog" / dataset_path(IDENTITY)
    atomic_json(root / "catalog" / dataset_path(other), json_object(dataset.read_bytes()))
    original = owner.store.entries()[0]
    relative = package_path(IDENTITY, original.period)
    descriptor = root / "catalog" / relative
    atomic_json(
        root / "catalog" / package_path(other, original.period),
        json_object(descriptor.read_bytes()) | {"magnet": "magnet:?xt=urn:btih:" + "12" * 20},
    )
    inspect = magnet.inspect_package
    inspected = []

    def record_inspection(root, cache_dir, dataset, package, **options):
        inspected.append(package["path"])
        return inspect(root, cache_dir, dataset, package, **options)

    monkeypatch.setattr(magnet, "inspect_package", record_inspection)
    assert all(row["version_status"] == "current" for row in console(client, "browse")["items"])
    assert len(inspected) == 2 and all(path.startswith(IDENTITY + "/") for path in inspected)
    inspected.clear()
    assert console(client, "dataset")["schema"]["query_supported"]
    assert len(inspected) == 2 and all(path.startswith(IDENTITY + "/") for path in inspected)
    inspected.clear()
    package = client.get("/api/console/package", params={"catalog_path": relative}).json()
    assert package["version_status"] == "current" and inspected == [relative]

    # A replacement with identical size and mtime still invalidates the on-disk evidence.
    visible = root / original.file
    stat = visible.stat()
    replacement = visible.with_suffix(".synthetic-invalid")
    replacement.write_bytes(b"x" * stat.st_size)
    os.utime(replacement, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    replacement.replace(visible)
    changed = client.get("/api/console/package", params={"catalog_path": relative}).json()
    assert (changed["status"], changed["version_status"], changed["query_supported"]) == (
        "anomaly", "unknown", False,
    )


def test_light_reads_use_footer_and_bound_multiyear_lists(console_client, monkeypatch):
    client, owner = console_client

    def reject_payload(*args, **kwargs):
        pytest.fail("Light dashboard scan must only read Parquet metadata")

    monkeypatch.setattr(pq, "read_table", reject_payload)
    monkeypatch.setattr(pq.ParquetFile, "iter_batches", reject_payload)
    for offset in range(210):
        value = date(2023, 12, 1) + timedelta(days=offset * 4)
        path = package_path(IDENTITY, value.strftime("%Y%m%d"))
        atomic_json(
            owner.config.root / "catalog" / path,
            {
                "start_date": value.isoformat(),
                "end_date": value.isoformat(),
                "rows": 1,
                "instruments": 1,
                "trading_days": 1,
                "size_bytes": 100,
                "daily_rows": {value.isoformat(): 1},
            },
        )
    result = console(client, "browse", limit=10000)
    assert result["total"] == 212 and len(result["items"]) == 200
    assert {"2023", "2024", "2025", "2026"} <= set(result["years"])
    assert console(client, "audit", limit=20)["limit"] == 20
    assert client.get("/api/console/summary").status_code == 200
