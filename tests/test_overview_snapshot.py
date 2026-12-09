from threading import Event
from time import monotonic, sleep

from fastapi.testclient import TestClient

from fqdb.backend.dashboard.catalog import CatalogViews
from fqdb.backend.dashboard.overview import OverviewSnapshot
from fqdb.backend.services.core import Owner
from fqdb.config import Config
from fqdb.web.app import create_app


def _summary(published):
    return {"datasets": [{"published": published}], "totals": {"published": published}}


def _settled(status, request):
    deadline = monotonic() + 5
    while monotonic() < deadline:
        result = status()
        if result["completed"] >= request and result["state"] != "refreshing":
            return result
        sleep(0.01)
    raise AssertionError("Dashboard snapshot did not settle")


def test_concurrent_reads_share_work_and_explicit_refresh_observes_later_changes(tmp_path):
    entered = Event()
    release = Event()
    count = 0

    def build():
        nonlocal count
        count += 1
        entered.set()
        assert release.wait(5)
        return _summary(count)

    path = tmp_path / "overview.json"
    snapshot = OverviewSnapshot(path, build, lambda: None)
    try:
        assert snapshot.read()[0] is None
        assert entered.wait(5)
        assert all(snapshot.status()["request"] == 1 for _ in range(50))
        target = snapshot.status(force=True)["request"]
        assert target == snapshot.status(force=True)["request"] == 2
        release.set()
        ready = _settled(snapshot.status, target)
        assert ready["state"] == "ready" and count == 2
        assert snapshot.read()[0] == _summary(2)
    finally:
        release.set()
        snapshot.close()


def test_restart_serves_last_success_while_rebuilding_and_keeps_it_on_failure(tmp_path):
    path = tmp_path / "overview.json"
    first = OverviewSnapshot(path, lambda: _summary(1), lambda: None)
    try:
        ready = _settled(first.status, 1)
        assert ready["state"] == "ready"
        persisted = path.read_bytes()
    finally:
        first.close()

    release = Event()

    def fail():
        assert release.wait(5)
        raise OSError("synthetic unavailable share")

    restarted = OverviewSnapshot(path, fail, lambda: None)
    try:
        saved, refreshing = restarted.read()
        assert saved == _summary(1)
        assert refreshing["state"] == "refreshing" and refreshing["generation"] == ready["generation"]
        release.set()
        failed = _settled(restarted.status, 1)
        assert failed["state"] == "failed" and failed["generation"] == ready["generation"]
        assert restarted.read()[0] == saved and path.read_bytes() == persisted
    finally:
        release.set()
        restarted.close()


def test_workbench_overview_serves_snapshot_without_waiting_for_catalog(data_root, monkeypatch):
    release = Event()
    catalog_total = 10_000

    def build(self, runtime, include_runtime):
        assert include_runtime == "false" and release.wait(5)
        return _summary(catalog_total)

    monkeypatch.setattr(CatalogViews, "summary", build)
    owner = Owner(Config(data_root))
    app = create_app(owner, "snapshot-test", background_overview=True)
    summary_url = "/api/console/summary?include_runtime=false"
    status_url = "/api/console/overview_status"
    try:
        with TestClient(app, base_url="http://127.0.0.1", headers={"Authorization": "Bearer snapshot-test"}) as client:
            assert client.post("/api/action/gateway_open", json={}).status_code == 200
            cold = client.get(summary_url).json()
            assert cold["datasets"] == [] and cold["snapshot"]["generation"] is None
            assert cold["snapshot"]["state"] == "refreshing"
            release.set()
            first = _settled(lambda: client.get(status_url).json(), 1)
            assert client.get(summary_url).json()["totals"]["published"] == catalog_total

            catalog_total += 1
            owner.invalidate_overview()
            assert client.get(status_url).json()["request"] == 2
            second = _settled(lambda: client.get(status_url).json(), 2)
            assert second["generation"] != first["generation"]
            assert client.get(summary_url).json()["totals"]["published"] == catalog_total

            response = client.post(
                "/api/action/overview_refresh", json={}, headers={"Origin": "http://127.0.0.1"}
            )
            assert response.status_code == 200, response.text
            assert _settled(lambda: client.get(status_url).json(), response.json()["request"])["state"] == "ready"
    finally:
        release.set()
        app.state.overview.close()
        owner.close()
