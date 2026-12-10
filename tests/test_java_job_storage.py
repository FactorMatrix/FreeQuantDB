"""Background job records and transitions are owned by Java."""

import sqlite3
import pytest

from fqdb.backend.repositories.metadata import Store
from fqdb.util import FQDBError


def test_job_queue_and_transitions_do_not_use_python_sqlite(data_root, monkeypatch):
    store = Store(data_root / "SYNTHETIC-jobs")

    def unexpected_python_db(*args, **kwargs):
        raise AssertionError("Job persistence must use Java")

    monkeypatch.setattr(sqlite3, "connect", unexpected_python_db)
    def call(operation, **args):
        return store._storage("job." + operation, **args)
    call("initialize")
    call("create", id="a", kind="check", args={"value": 1})
    call("create", id="b", kind="publish", args={})
    assert call("has_unfinished", ids=["a", "b"], excluded=["publish"])
    assert call("queued", authorized=["a", "b"], active=["b"]) == [{"id": "a", "kind": "check"}]
    assert call("update", id="a", values={"status": "running"})
    assert call("update", id="a", values={"status": "cancelled"})
    assert not call("update", id="a", values={"status": "complete"})
    assert call("get", id="a")["status"] == "cancelled"
    assert {row["id"] for row in call("recent")} == {"a", "b"}
    with pytest.raises(FQDBError, match="Unknown service job"):
        call("get", id="unknown")
