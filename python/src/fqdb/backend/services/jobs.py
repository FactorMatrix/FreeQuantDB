"""Persistent bounded service jobs for file/network work, outside the BT owner lock."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import threading
import uuid

from fqdb.backend.repositories.jobs import JobRepository
from fqdb.util import FQDBError


class Jobs:
    def __init__(self, store, execute):
        self.repository = JobRepository(store)
        self.execute = execute
        self.pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="fqdb-job")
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
        identity = uuid.uuid4().hex
        with self.guard:
            if self.closed:
                raise FQDBError("Service jobs are stopping; restart the service before submitting work")
            self.repository.create(identity, kind, args)
            self.authorized.add(identity)
        self.tick()
        return {"job_id": identity, "status": "queued"}

    def tick(self):
        with self.guard:
            if self.closed:
                return
            for row in self.repository.queued():
                identity = row["id"]
                if identity in self.authorized and identity not in self.active and len(self.active) < 2:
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
                if self.get(identity)["status"] == "cancelled":
                    raise FQDBError("Job cancelled; completed immutable files remain")
                if not self.set(identity, progress=float(done / total) if total else 0, detail=detail):
                    raise FQDBError("Job cancelled; completed immutable files remain")

            result = self.execute(row["kind"], row["args"], progress)
            self.set(identity, status="complete", progress=1, result=json.dumps(result), detail="completed")
        except Exception as exc:
            self.set(identity, status="failed", error=str(exc))
        finally:
            with self.guard:
                self.active.pop(identity, None)

    def _state(self, record):
        if record["id"] not in self.authorized and record["status"] in ("queued", "running"):
            record.update(status="paused", detail="manual_resume_required")
        return record

    def get(self, identity):
        return self._state(self.repository.get(identity))

    def list(self):
        return [self._state(record) for record in self.repository.recent()]

    def set(self, identity, **values):
        return self.repository.update(identity, values)

    def close(self):
        with self.guard:
            self.closed = True
        self.pool.shutdown(wait=True, cancel_futures=True)
