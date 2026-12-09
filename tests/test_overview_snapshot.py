from threading import Event
from time import monotonic, sleep

from starlette.testclient import TestClient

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


def test_manual_refreshes_and_automatic_readers_join_the_same_scan(tmp_path):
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
        assert all(snapshot.status(force=True)["request"] == 1 for _ in range(50))
        release.set()
        ready = _settled(snapshot.status, 1)
        assert ready["state"] == "ready" and count == 1
        assert snapshot.read()[0] == _summary(1)
        # An explicit check made after completion still reads external file changes.
        assert snapshot.status(force=True)["request"] == 2
        assert _settled(snapshot.status, 2)["state"] == "ready"
        assert snapshot.read()[0] == _summary(2)
    finally:
        release.set()
        snapshot.close()


def test_changes_while_reading_queue_only_one_successor(tmp_path):
    entered = [Event(), Event()]
    release = [Event(), Event()]
    published = 1
    reads = []

    def build():
        index = len(reads)
        reads.append(published)
        entered[index].set()
        assert release[index].wait(5)
        return _summary(reads[index])

    snapshot = OverviewSnapshot(tmp_path / "overview.json", build, lambda: None)
    try:
        snapshot.read()
        assert entered[0].wait(5)
        for published in (2, 3):
            snapshot.invalidate()
            assert snapshot.status(force=True)["request"] == 2
        release[0].set()
        assert entered[1].wait(5)
        assert snapshot.status(force=True)["request"] == 2
        release[1].set()
        assert _settled(snapshot.status, 2)["state"] == "ready"
        assert snapshot.read()[0] == _summary(3)
        assert reads == [1, 3]
    finally:
        for event in release:
            event.set()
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
    builds = []

    def build(self, runtime, include_runtime):
        assert include_runtime == "false" and release.wait(5)
        builds.append(catalog_total)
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
            initial = client.get(summary_url).json()
            assert initial["totals"]["published"] == catalog_total
            assert initial["snapshot"]["activity"] == {"ids": [], "failed": 0}
            watch = {"generation": first["generation"], "activity": "true"}
            unchanged = client.get(status_url, params=watch).json()
            assert "summary" not in unchanged and unchanged["activity"] == initial["snapshot"]["activity"]

            catalog_total += 1
            owner.invalidate_overview()
            assert client.get(status_url).json()["request"] == 2
            second = _settled(lambda: client.get(status_url).json(), 2)
            assert second["generation"] != first["generation"]
            changed = client.get(status_url, params=watch).json()
            assert changed["summary"]["totals"]["published"] == catalog_total
            assert changed["generation"] == second["generation"] and "snapshot" not in changed["summary"]
            assert "activity" not in second and "summary" not in second
            assert client.get(status_url).json()["request"] == 2
            assert client.get(summary_url).json()["totals"]["published"] == catalog_total
            assert builds == [10_000, 10_001]

            response = client.post(
                "/api/action/overview_refresh", json={}, headers={"Origin": "http://127.0.0.1"}
            )
            assert response.status_code == 200, response.text
            assert _settled(lambda: client.get(status_url).json(), response.json()["request"])["state"] == "ready"
            assert builds == [10_000, 10_001, 10_001]
    finally:
        release.set()
        app.state.overview.close()
        owner.close()
