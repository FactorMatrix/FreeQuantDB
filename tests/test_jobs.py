from database_helpers import database_connection
import json
import time
import threading

from fqdb.config import Config
from fqdb.backend.services.jobs import Jobs
from fqdb.backend.repositories.metadata import Store


def wait_until(fn, timeout=10):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = fn()
        if result:
            return result
        time.sleep(0.02)
    raise AssertionError("Job did not finish")


def test_persistent_bounded_jobs_progress_failure_and_restart(data_root):
    store = Store(Config(data_root).ensure().root)

    def execute(kind, args, progress):
        progress(1, 2, "reading explicitly chosen local metadata")
        if args.get("fail"):
            raise ValueError("synthetic failure")
        return {"value": args["value"]}

    jobs = Jobs(store, execute)
    try:
        first = jobs.submit("check", {"value": 42})["job_id"]
        wait_until(lambda: jobs.get(first)["status"] == "complete")
        assert jobs.get(first)["result"] == {"value": 42}
        failed = jobs.submit("check", {"fail": True})["job_id"]
        wait_until(lambda: jobs.get(failed)["status"] == "failed")
        assert jobs.get(failed)["error"] == "synthetic failure"
    finally:
        jobs.close()
    with database_connection(store) as c:
        c.execute("UPDATE service_jobs SET status='running',result=NULL WHERE id=?", (first,))
    restarted = Jobs(store, execute)
    try:
        restarted.tick()
        assert restarted.get(first)["status"] == "paused"
        assert not restarted.has_work()
        assert len(restarted.list()) == 2
    finally:
        restarted.close()


def test_recent_jobs_read_one_snapshot_and_apply_owner_state(data_root):
    checks = []

    def check_root():
        checks.append(True)

    store = Store(Config(data_root).ensure().root, check_available=check_root)
    entered, release = threading.Event(), threading.Event()
    def execute(*_):
        entered.set()
        assert release.wait(10)
        return {}

    jobs = Jobs(store, execute)
    try:
        authorized = jobs.submit("check", {})["job_id"]
        assert entered.wait(5)
        with database_connection(store) as connection:
            for i in range(52):
                identity = f"synthetic-{i:02d}"
                stamp = f"2026-01-01T00:00:{i:02d}Z"
                connection.execute(
                    "INSERT INTO service_jobs VALUES(?,?,?,?,0,NULL,?,NULL,?,?)",
                    (
                        identity, "check", json.dumps({"index": i}), "running" if i % 2 else "complete",
                        None if i % 2 else json.dumps({"value": i}), stamp, stamp,
                    ),
                )
        expected = [jobs.get(authorized)] + [jobs.get(f"synthetic-{i:02d}") for i in range(51, 2, -1)]
        checks.clear()
        recent = jobs.list()
        assert len(checks) == 1
        assert recent == expected
        assert recent[0]["status"] == "running"
        assert recent[1]["status"] == "paused" and recent[1]["detail"] == "manual_resume_required"
        assert recent[2]["result"] == {"value": 50}
    finally:
        release.set()
        jobs.close()
