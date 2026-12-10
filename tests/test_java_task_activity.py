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
        store.enqueue({"info_hash": identity})
        store.set_task(identity, status=state)
    store.remove_task_history("hidden")

    def unexpected_python_db(*args, **kwargs):
        raise AssertionError("Task activity must be read by Java")

    monkeypatch.setattr(sqlite3, "connect", unexpected_python_db)
    assert store.enqueue({"info_hash": "second"}) == "second"
    store.set_task("second", status="downloading", metrics={"received": 4})
    assert store.task("second")["metrics"] == {"received": 4}
    store.set_task("second", status="complete")
    assert store.download_activity(include_failed=False) == {"ids": ["active"]}
    assert store.download_activity(include_failed=True) == {"ids": ["active"], "failed": 1}
    assert store.remove_task_history("failed") == {"removed": 1}
    assert store.download_activity(include_failed=True) == {"ids": ["active"], "failed": 0}
    assert store.clear_task_history() == {"removed": 1}
    assert {row["id"] for row in store.tasks(visible_only=True)} == {"active", "queued"}
    assert set(store.tasks_by_ids(["active", "hidden"])) == {"active", "hidden"}
    assert [row["id"] for row in store.scheduled_tasks(["queued", "active"], ["downloading"])] == ["active"]
    visible = {row["id"]: shown for row, shown in store.overview_tasks(["hidden"])}
    assert visible == {"active": True, "hidden": False, "queued": True}
    report_id = store.report({"result": "synthetic"})
    assert store.reports()[0]["id"] == report_id and store.reports()[0]["body"] == {"result": "synthetic"}


def test_java_does_not_create_a_missing_database(data_root):
    store = Store(data_root / "SYNTHETIC-missing")
    store.path.unlink()
    with pytest.raises(FQDBError, match="unavailable"):
        store.download_activity(include_failed=True)
    assert not store.path.exists()
