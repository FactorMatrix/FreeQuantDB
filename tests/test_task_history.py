from fastapi.testclient import TestClient
import pytest

from fqdb.catalog.models import Entry
from fqdb.service.core import Owner
from fqdb.storage.metadata import Store
from fqdb.web.app import create_app
from gateway_helpers import loopback_config


def synthetic_entry(day):
    return Entry.from_magnet("venue/stock/quotes", "daily", f"202612{day:02d}", f"magnet:?xt=urn:btih:{day:040x}")


def visible_ids(store):
    return {row["id"] for row in store.tasks(visible_only=True)}


def test_clear_history_preserves_scheduler_and_reappears_on_explicit_restart(data_root):
    store = Store(data_root)
    entries = [synthetic_entry(day) for day in (1, 2, 3, 4)]
    complete, failed, cancelled, paused = store.enqueue_subscription(entries, "venue/stock/quotes/daily")
    for identity, status in zip((complete, failed, cancelled, paused), ("complete", "failed", "cancelled", "paused")):
        store.set_task(identity, status=status)

    payload = data_root / entries[0].file
    payload.parent.mkdir(parents=True, exist_ok=True)
    payload.write_bytes(b"synthetic file contents")
    assert store.remove_task_history(failed) == {"removed": 1}
    assert store.remove_task_history(failed) == {"removed": 0}
    assert store.clear_task_history() == {"removed": 2}
    assert store.clear_task_history() == {"removed": 0}
    assert payload.read_bytes() == b"synthetic file contents"

    reopened = Store(data_root)
    assert visible_ids(reopened) == {paused}
    assert reopened.task(cancelled)["status"] == "cancelled"
    assert reopened.enqueue_subscription(entries, "venue/stock/quotes/daily") == []
    assert visible_ids(reopened) == {paused}

    assert reopened.enqueue(entries[0], force=True) == complete
    reopened.set_task(failed, status="queued")
    assert visible_ids(reopened) == {complete, failed, paused}


@pytest.mark.parametrize("container", [False, True])
def test_gateway_hides_finished_records_and_rejects_active_removal(data_root, container):
    owner = Owner(loopback_config(data_root))
    try:
        active, failed, complete = [owner.store.enqueue(synthetic_entry(day)) for day in (1, 2, 3)]
        owner.store.set_task(active, status="paused")
        owner.store.set_task(failed, status="failed")
        owner.store.set_task(complete, status="complete", progress=1)

        app = create_app(owner, "test-token", require_gateway_session=container)
        with TestClient(app, base_url="http://127.0.0.1") as client:
            assert client.post("/api/action/task_history_clear", json={}).status_code == 401
            gateway = client.post(
                "/api/action/gateway_open", json={}, headers={"Authorization": "Bearer test-token"}
            )
            assert gateway.is_success
            assert client.get("/", params={"session": gateway.json()["session_id"]}).is_success
            remove = "/api/action/task_history_remove"
            assert client.post(remove, json={"id": active}).status_code == 400
            assert client.post(remove, json={"id": failed}).json() == {"removed": 1}
            assert client.get("/api/console/tasks?status=failed").json()["items"] == []
            assert client.post("/api/action/task_history_clear", json={}).json() == {"removed": 1}
            assert [row["id"] for row in client.get("/api/console/tasks").json()["items"]] == [active]
            assert client.get("/api/console/summary?include_runtime=false").json()["task_counts"] == {"paused": 1}
    finally:
        owner.close()
