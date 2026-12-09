"""Persistent bounded service jobs for file/network work, outside the BT owner lock."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import threading

from fqdb.backend.repositories.jobs import JobRepository
from fqdb.backend.spring import manage
from fqdb.util import FQDBError


class Jobs:
    def __init__(self, store, execute):
        self.repository = JobRepository(store)
        self.execute = execute
        self.capacity = 2
        self.pool = ThreadPoolExecutor(max_workers=self.capacity, thread_name_prefix="fqdb-job")
        self.guard = threading.Lock()
        self.active = {}
        self.authorized = set()
        self.closed = False

    def has_work(self, *, exclude=()):
        with self.guard:
            if any(kind not in exclude for kind in self.active.values()):
                return True
            return self.repository.has_unfinished(self.authorized, exclude)

    def submit(self, kind, args):
        with self.guard:
            job = manage("jobs.submit", {"closed": self.closed})
            identity = job["job_id"]
            self.repository.create(identity, kind, args)
            self.authorized.add(identity)
        self.tick()
        return job

    def tick(self):
        with self.guard:
            slots = self.capacity - len(self.active)
            if self.closed or not slots or not self.authorized:
                return
            rows = self.repository.queued(self.authorized, self.active)
            if rows:
                for row in manage("jobs.queue", {"rows": [dict(row) for row in rows], "slots": slots}):
                    identity = row["id"]
                    self.active[identity] = row["kind"]
                    self.pool.submit(self._run, identity)

    def _run(self, identity):
        try:
            # Claim atomically: a concurrent queued cancellation wins without
            # being overwritten by the worker entering its running state.
            if not self.set(identity, status="running"):
                return
            row = self.get(identity)
            if row["status"] == "cancelled":
                return

            def progress(done, total, detail=""):
                update = manage("jobs.progress", {"done": done, "total": total, "detail": detail})
                if not self.set(identity, **update):
                    raise FQDBError("Job cancelled; completed immutable files remain")

            result = self.execute(row["kind"], row["args"], progress)
            self.set(identity, status="complete", progress=1, result=json.dumps(result), detail="completed")
        except Exception as exc:
            self.set(identity, status="failed", error=str(exc))
        finally:
            with self.guard:
                self.active.pop(identity, None)

    def get(self, identity):
        record = self.repository.get(identity)
        return record if identity in self.authorized else self._project([record])[0]

    def list(self):
        return self._project(self.repository.recent())

    def _project(self, rows):
        if not rows:
            return []
        return manage("jobs.project", {
            "rows": rows, "authorized": [row["id"] for row in rows if row["id"] in self.authorized],
        })

    def set(self, identity, **values):
        return self.repository.update(identity, values)

    def close(self):
        with self.guard:
            self.closed = True
        self.pool.shutdown(wait=True, cancel_futures=True)
