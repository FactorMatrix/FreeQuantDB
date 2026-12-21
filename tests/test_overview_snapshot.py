"""Verify the Java overview cache through the workbench HTTP contract."""
from time import monotonic, sleep

from fqdb.config import Config
from workbench_http import Resident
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
    owner = Resident(Config(data_root))
    catalog = owner.catalog
    catalog.write_dataset(SCOPE, DATASET_BODY)
    catalog.write_package(SCOPE, "20261201", description("2026-12-01", "a"))
    url = "/api/console/summary?include_runtime=false"
    try:
        client = owner.browser()
        initial = client.get(url).json()
        first = _settled(client, initial["snapshot"]["request"])
        assert client.get(url).json()["totals"]["published"] == 1
        watch = {"generation": first["generation"], "activity": "true"}
        same = client.get("/api/console/overview_status", params=watch).json()
        assert "summary" not in same and same["activity"] == {"ids": [], "failed": 0}
        catalog.write_package(SCOPE, "20261202", description("2026-12-02", "b"))
        client.post("/api/action/overview_refresh", json={}).raise_for_status()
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
        owner.close()


def test_background_catalog_refresh_invalidates_the_warm_overview(data_root):
    from test_magnet_catalog import ANNUAL, DAY, install_mirror

    owner = Resident(Config(data_root))
    source = install_mirror(data_root / "synthetic-source", {ANNUAL: description(DAY, "a", period="2005")})
    try:
        browser = owner.browser()
        summary = browser.get("/api/console/summary?include_runtime=false").json()
        before = _settled(browser, summary["snapshot"]["request"])
        assert before["summary"]["totals"]["published"] == 0
        job = owner.client.call("job_submit", {"kind": "catalog_refresh", "args": {"source": str(source)}})
        deadline = monotonic() + 12
        while True:
            status = owner.client.call("job_status", {"id": job["job_id"]})
            if status["status"] == "complete":
                break
            assert status["status"] in ("queued", "running") and monotonic() < deadline, status
            sleep(0.05)
        after = _settled(browser, before["request"] + 1)
        assert after["generation"] != before["generation"]
        assert after["summary"]["totals"]["published"] == 1
    finally:
        owner.close()
