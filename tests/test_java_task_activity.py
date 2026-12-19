"""SQLite task activity is read by Java from the existing per-root database."""

import os
import sqlite3

import pytest

from fqdb.backend.repositories.metadata import Store
from fqdb.util import FQDBError


@pytest.mark.parametrize("directory", ["SYNTHETIC 中文 空格", pytest.param(
    "SYNTHETIC ?#%", marks=pytest.mark.skipif(os.name == "nt", reason="Windows disallows question marks"),
)])
def test_java_reads_committed_task_states_and_hidden_failures(data_root, monkeypatch, directory):
    store = Store(data_root / directory)
    for identity, state in (("active", "downloading"), ("failed", "failed"),
                            ("hidden", "failed"), ("queued", "queued")):
        store._storage("storage.task_enqueue", id=identity, kind="day", entry={"info_hash": identity})
        store._storage("storage.task_set", id=identity, values=dict(status=state))
    store._storage("storage.remove_task_history", id="hidden")

    def unexpected_python_db(*args, **kwargs):
        raise AssertionError("Task activity must be read by Java")

    monkeypatch.setattr(sqlite3, "connect", unexpected_python_db)
    assert store._storage("storage.task_enqueue", id="second", kind="day", entry={"info_hash": "second"}) == "second"
    store._storage("storage.task_set", id="second", values=dict(status="downloading", metrics={"received": 4}))
    assert store._storage("storage.task_get", id="second")["metrics"] == {"received": 4}
    store._storage("storage.task_set", id="second", values=dict(status="complete"))
    assert store._storage("storage.task_activity", include_failed=False) == {"ids": ["active"]}
    assert store._storage("storage.task_activity", include_failed=True) == {"ids": ["active"], "failed": 1}
    assert store._storage("storage.remove_task_history", id="failed") == {"removed": 1}
    assert store._storage("storage.task_activity", include_failed=True) == {"ids": ["active"], "failed": 0}
    assert store._storage("storage.clear_task_history") == {"removed": 1}
    assert {row["id"] for row in store._storage("storage.task_list", visible_only=True)} == {"active", "queued"}
    assert {r["id"] for r in store._storage("storage.task_by_ids", ids=["active", "hidden"])} == {"active", "hidden"}
    assert [row["id"] for row in store._storage("storage.task_scheduled", ids=["queued", "active"], states=["downloading"])] == ["active"]
    visible = {row["id"]: row["history_visible"] for row in store._storage("storage.task_overview", ids=["hidden"])}
    assert visible == {"active": True, "hidden": False, "queued": True}
    report_id = store._storage("storage.report_create", body={"result": "synthetic"})
    assert store._storage("storage.reports")[0]["id"] == report_id and store._storage("storage.reports")[0]["body"] == {"result": "synthetic"}


def test_java_does_not_create_a_missing_database(data_root):
    store = Store(data_root / "SYNTHETIC-missing")
    store.path.unlink()
    with pytest.raises(FQDBError, match="unavailable"):
        store._storage("storage.task_activity", include_failed=True)
    assert not store.path.exists()


def test_native_observations_commit_metrics_and_state_without_reviving_paused_tasks(data_root):
    store = Store(data_root / "SYNTHETIC-observations")
    for identity, state in (("receiving", "waiting_peers"), ("paused", "paused"),
                            ("metadata", "fetching_metadata"), ("stalled", "checking")):
        store._storage("storage.task_enqueue", id=identity, kind="day", entry={"info_hash": identity})
        store._storage("storage.task_set", id=identity, values=dict(status=state, progress=0.5, metrics={"downloaded": 10}, reason="original"))
    observation = {
        "elapsed": 1, "peers": 1, "authorized": True, "downloading": True,
        "progress": 0.5, "rate": 0, "payload_rate": 0, "downloaded": 15,
        "metrics": {"downloaded": 15},
    }
    actions = store._storage("storage.task_observe", rows=[
        observation | {"id": "receiving"},
        observation | {"id": "paused"},
        observation | {"id": "metadata", "metadata": True, "peers": 0},
        observation | {"id": "stalled", "elapsed": 12},
    ], peer_timeout=10)

    assert [(row["id"], row.get("receiving"), row.get("retry")) for row in actions] == [
        ("receiving", True, None), ("stalled", None, "no_available_peers_or_transfer_stalled"),
    ]
    states = {r["id"]: r for r in store._storage("storage.task_by_ids", ids=["receiving", "metadata", "paused", "stalled"])}
    assert states["receiving"]["status"] == "downloading" and states["receiving"]["reason"] is None
    assert states["receiving"]["metrics"] == {"downloaded": 15}
    assert states["paused"]["status"] == "paused" and states["paused"]["metrics"] == {"downloaded": 10}
    assert states["metadata"]["status"] == "waiting_metadata_peers" and states["metadata"]["progress"] == 0
    assert states["stalled"]["status"] == "checking" and states["stalled"]["reason"] == "original"


def test_selected_states_preserve_order_and_observe_without_resuming(data_root):
    store = Store(data_root)
    for identity in ("first", "second"):
        store._storage("storage.task_enqueue", id=identity, kind="day", entry={"info_hash": identity})
        store._storage("storage.task_set", id=identity, values=dict(status="downloading"))

    def selected(ids):
        return store._storage("downloads.selected_states", ids=ids, authorized=["first"])

    assert selected([]) == []
    assert [(t["id"], t["status"]) for t in selected(["second", "first", "second"])] == [
        ("second", "paused"), ("first", "downloading"), ("second", "paused"),
    ]
    assert store._storage("storage.task_get", id="second")["status"] == "downloading"
    with pytest.raises(ValueError, match="no longer exists"):
        selected(["first", "missing"])
    with pytest.raises(ValueError, match="list of transfer"):
        selected([None])
