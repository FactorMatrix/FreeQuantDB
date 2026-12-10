"""Background job records and transitions are owned by Java."""

import pytest

from fqdb.backend.repositories.jobs import JobRepository
from fqdb.backend.repositories.metadata import Store
from fqdb.util import FQDBError


def test_job_queue_and_transitions_do_not_use_python_sqlite(data_root, monkeypatch):
    store = Store(data_root / "SYNTHETIC-jobs")

    def unexpected_python_db():
        raise AssertionError("Job persistence must use Java")

    monkeypatch.setattr(store, "db", unexpected_python_db)
    jobs = JobRepository(store)
    jobs.create("a", "check", {"value": 1})
    jobs.create("b", "publish", {})
    assert jobs.has_unfinished({"a", "b"}, {"publish"})
    assert jobs.queued({"a", "b"}, {"b"}) == [{"id": "a", "kind": "check"}]
    assert jobs.update("a", {"status": "running"})
    assert jobs.update("a", {"status": "cancelled"})
    assert not jobs.update("a", {"status": "complete"})
    assert jobs.get("a")["status"] == "cancelled"
    assert {row["id"] for row in jobs.recent()} == {"a", "b"}
    with pytest.raises(FQDBError, match="Unknown service job"):
        jobs.get("unknown")
