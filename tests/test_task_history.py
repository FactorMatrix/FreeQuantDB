from fqdb.catalog.models import Entry
from fqdb.backend.repositories.metadata import Store


def synthetic_entry(day):
    return Entry.from_magnet("venue/stock/quotes", "daily", f"202612{day:02d}", f"magnet:?xt=urn:btih:{day:040x}")


def visible_ids(store):
    return {row["id"] for row in store._storage("storage.task_list", visible_only=True)}


def test_clear_history_preserves_scheduler_and_reappears_on_explicit_restart(data_root):
    store = Store(data_root)
    entries = [synthetic_entry(day) for day in (1, 2, 3, 4)]
    batch = {"entries": [e.to_dict() for e in entries], "subscription_id": "venue/stock/quotes/daily", "observed": []}
    complete, failed, cancelled, paused = store._storage("storage.task_subscribe", **batch)
    for identity, status in zip((complete, failed, cancelled, paused), ("complete", "failed", "cancelled", "paused")):
        store._storage("storage.task_set", id=identity, values={"status": status})

    payload = data_root / entries[0].file
    payload.parent.mkdir(parents=True, exist_ok=True)
    payload.write_bytes(b"synthetic file contents")
    assert store._storage("storage.remove_task_history", id=failed) == {"removed": 1}
    assert store._storage("storage.remove_task_history", id=failed) == {"removed": 0}
    assert store._storage("storage.clear_task_history") == {"removed": 2}
    assert store._storage("storage.clear_task_history") == {"removed": 0}
    assert payload.read_bytes() == b"synthetic file contents"

    reopened = Store(data_root)
    assert visible_ids(reopened) == {paused}
    assert reopened._storage("storage.task_get", id=cancelled)["status"] == "cancelled"
    assert reopened._storage("storage.task_subscribe", **batch) == []
    assert visible_ids(reopened) == {paused}
    assert reopened._storage("storage.task_list", visible_only=True, status="failed") == []
    assert [row["id"] for row in reopened._storage("storage.task_list", status="failed")] == [failed]

    assert reopened._storage("storage.task_enqueue", id=complete, entry=entries[0].to_dict(), kind="day", force=True) == complete
    reopened._storage("storage.task_set", id=failed, values={"status": "queued"})
    assert visible_ids(reopened) == {complete, failed, paused}
