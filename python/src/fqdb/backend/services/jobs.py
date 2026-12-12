"""Bridge unfinished file operations to the Java-owned background scheduler."""

import time
import threading

from fqdb.backend.spring import core, manage
from fqdb.util import FQDBError


class Jobs:
    def __init__(self, store, execute, *, data_root=None):
        self.store, self.execute = store, execute
        self.data_root = str(data_root) if data_root is not None else None
        self.closed = False
        self._inflight = set()
        self._inflight_lock = threading.Lock()
        self._recover_lock = threading.Lock()
        self.callback = core.register_job_callback(self._execute)
        try:
            self.scheduler = self._open()["id"]
        except BaseException:
            core.unregister_job_callback(self.callback)
            raise

    def _call(self, operation, **args):
        try:
            return self.store._storage("jobs.scheduler_" + operation, scheduler=self.scheduler, **args)
        except FQDBError as error:
            if "Job scheduler is unavailable; restart the service" not in str(error):
                raise
            with self._recover_lock:
                self._open()
            return self.store._storage("jobs.scheduler_" + operation, scheduler=self.scheduler, **args)

    def _open(self):
        with self._inflight_lock:
            inflight = list(self._inflight)
        return self.store._storage("jobs.scheduler_open", callback=self.callback, inflight=inflight, closed=self.closed, root=self.data_root)

    def _execute(self, request):
        identity = request["id"]
        with self._inflight_lock:
            self._inflight.add(identity)

        def progress(done, total, detail=""):
            update = manage("jobs.progress", {"done": done, "total": total, "detail": detail})
            if not self.set(identity, **update):
                raise FQDBError("Job cancelled; completed immutable files remain")

        progress.job_id = identity
        try:
            try:
                result = self.execute(request["kind"], request["args"], progress)
            except Exception as error:
                self._call("finish", id=identity, success=False, error=str(error))
                return None
            self._call("finish", id=identity, success=True, result=result)
            return None
        finally:
            with self._inflight_lock:
                self._inflight.discard(identity)

    def has_work(self, *, exclude=()):
        return self._call("work", exclude=list(exclude))

    def submit(self, kind, args):
        return self._call("submit", kind=kind, args=args)

    def tick(self):
        self._call("tick")

    def get(self, identity):
        return self._call("get", id=identity)

    def list(self):
        return self._call("list")

    def set(self, identity, **values):
        return self._call("set", id=identity, values=values)

    def close(self):
        try:
            state = self._call("close")
            self.closed = True
            while not state["closed"]:
                time.sleep(0.05)
                state = self._call("close")
        finally:
            core.unregister_job_callback(self.callback)
