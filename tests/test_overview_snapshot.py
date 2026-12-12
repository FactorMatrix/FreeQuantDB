"""Verify the Java overview cache through the workbench HTTP contract."""
from time import monotonic, sleep

from fqdb.backend.services.core import Owner
from fqdb.config import Config
from workbench_http import Workbench
from test_magnet_catalog import DATASET_BODY, description, SCOPE


def _settled(client, request):
    deadline = monotonic() + 12
    while monotonic() < deadline:
        state = client.get("/api/console/overview_status").json()
        if state["completed"] >= request and state["state"] == "ready":
            return state
        sleep(0.02)
    raise AssertionError("Dashboard snapshot did not settle")


def test_workbench_overview_serves_snapshot_without_waiting_for_catalog(data_root):
    owner = Owner(Config(data_root))
    catalog = owner.catalogs.catalog
    catalog.write_dataset(SCOPE, DATASET_BODY)
    catalog.write_package(SCOPE, "20261201", description("2026-12-01", "a"))
    app = Workbench(owner, "snapshot-test", background_overview=True)
    url = "/api/console/summary?include_runtime=false"
    try:
        with app.client(headers={"Authorization": "Bearer snapshot-test"}) as client:
            assert client.post("/api/action/gateway_open", json={}).status_code == 200
            initial = client.get(url).json()
            first = _settled(client, initial["snapshot"]["request"])
            assert client.get(url).json()["totals"]["published"] == 1
            watch = {"generation": first["generation"], "activity": "true"}
            same = client.get("/api/console/overview_status", params=watch).json()
            assert "summary" not in same and same["activity"] == {"ids": [], "failed": 0}
            catalog.write_package(SCOPE, "20261202", description("2026-12-02", "b"))
            owner.invalidate_overview()
            next_state = _settled(client, first["request"] + 1)
            assert next_state["generation"] != first["generation"]
            changed = client.get("/api/console/overview_status", params=watch).json()
            assert changed["summary"]["totals"]["published"] == 2
            assert "snapshot" not in changed["summary"]
            refresh = client.post("/api/action/overview_refresh", json={}, headers={"Origin": str(client.base_url).rstrip("/")})
            assert refresh.status_code == 200
            end = _settled(client, refresh.json()["request"])
            assert end["completed"] == next_state["completed"] + 1
    finally:
        owner.overview.close()
        owner.close()
