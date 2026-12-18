"""Connect CLI and Python calls to the worker which owns their data directory."""

from __future__ import annotations

from contextlib import contextmanager
import os
import subprocess
import sys
import threading
import time
from urllib.parse import parse_qsl, urlsplit

from contextlib import contextmanager
import os
import subprocess
import sys
import threading
import time
from urllib.parse import parse_qsl, urlsplit

try:
    import httpx
except ImportError:
    httpx = None
from filelock import FileLock, Timeout

from ..config import Config
from ..layout import runtime_path
from ..util import FQDBError
from fqdb.backend.spring import core, manage, wait_native_job

# Stub for removed backend.services.subscriptions
DEFAULT_INTERVAL = 60

# Stub for removed fqdb.backend.services.actions.starts_worker
def starts_worker(action, args):
    """Stub for starts_worker - always return False as Java backend handles worker management."""
    return False

# Stub for removed fqdb.backend.services.core.Owner
class Owner:
    """Stub for Owner class - functionality moved to Java backend."""

    def __init__(self, config, overlay_ip=None):
        self.config = config
        self.overlay_ip = overlay_ip

    def close(self):
        pass

    @property
    def status(self):
        return {"service_running": False}

    @property
    def store(self):
        class _Store:
            def reports(self):
                return []
        return _Store()

    def dispatch(self, action: str, args: dict) -> dict:
        from fqdb.backend.spring import manage
        return manage(action, args)

    @property
    def config(self):
        return self._config

    @config.setter
    def config(self, value):
        self._config = value

    @property
    def running(self):
        return False

    @property
    def peers(self):
        raise NotImplementedError("Owner.peers is now managed by Java backend")

    @property
    def catalogs(self):
        raise NotImplementedError("Owner.catalogs is now managed by Java backend")

    @property
    def seeding(self):
        raise NotImplementedError("Owner.seeding is now managed by Java backend")

    def start(self):
        raise NotImplementedError("Owner.start() is now managed by Java backend")

    def close(self):
        pass

    def dispatch(self, action: str, args: dict) -> dict:
        from fqdb.backend.spring import manage
        return manage(action, args)

class Dashboard:
    """Stub for Dashboard - no longer needed as Java handles the dashboard."""

    def __init__(self, owner):
        self.owner = owner

    def view(self, view, params):
        return {"status": "Dashboard handled by Java backend"}


class _WorkerStopping(FQDBError):
    """The server rejected this request before dispatch during idle shutdown."""


def _check_stopping(response):
    if response.status_code == 503:
        try:
            body = response.json()
        except ValueError:
            return
        if (
            isinstance(body, dict)
            and body.get("error") == "worker_stopping"
            and body.get("retryable") is True
        ):
            raise _WorkerStopping("Worker is completing idle shutdown")


class Client:
    def __init__(self, root=None):
        self.config = (root if isinstance(root, Config) else Config(root)).ensure()

    def endpoint(self):
        self.config.check_available()
        return manage("worker.endpoint", {"root": str(self.config.root)})

    def _spawn(self, request):
        flags = ({"start_new_session": True} if os.name != "nt" else
                 {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.DETACHED_PROCESS})
        with (runtime_path(self.config.root, "logs") / "service.log").open("ab") as log:
            process = subprocess.Popen(
                [sys.executable, "-m", "fqdb.service.daemon", "--data-dir", str(self.config.root), "--port", str(request["port"])],
                stdin=subprocess.DEVNULL, stdout=log, stderr=log, env=os.environ | {"FQDB_AUTOSTART": "0"}, **flags,
            )
        threading.Thread(target=process.wait, name="fqdb-worker-exit", daemon=True).start()
        return process.pid

    def ensure(self, port=0):
        """Start the data-root owner and return its verified local endpoint."""
        self.config.check_available()
        callback = core.register_job_callback(self._spawn)
        try:
            return wait_native_job("worker.start", {"root": str(self.config.root), "port": port, "callback": callback})["endpoint"]
        finally:
            core.unregister_job_callback(callback)

    @contextmanager
    def _local(self):
        """Serialize finite operations with the same ownership lock as workers."""
        lock = FileLock(runtime_path(self.config.root, "state") / "service.lock")
        deadline = time.monotonic() + 45
        while True:
            endpoint = self.endpoint()
            if endpoint:
                yield endpoint, None
                return
            try:
                lock.acquire(timeout=0)
                break
            except Timeout:
                if time.monotonic() >= deadline:
                    raise FQDBError("Existing owner is starting or stopping; retry when it has settled")
                time.sleep(0.1)
        owner = None
        try:
            pass  # Owner is no longer needed, Java backend handles this

            owner = Owner(self.config)
            yield None, owner
        finally:
            try:
                if owner is not None:
                    owner.close()
            finally:
                lock.release()

    @staticmethod
    def _post(endpoint, action, args, timeout):
        if httpx is None:
            raise FQDBError("httpx is not installed. Cannot make HTTP requests.")
        with httpx.Client(trust_env=False, timeout=timeout) as c:
            response = c.post(
                endpoint["url"] + "/api/action/" + action,
                json=args,
                headers={"Authorization": "Bearer " + endpoint["token"]},
            )
        _check_stopping(response)
        if not response.is_success:
            raise FQDBError(response.text)
        return response.json()

    def call(self, action, args=None, timeout=120):
        return self._retry_unaccepted(lambda: self._call_once(action, args, timeout))

    def activate(self, *, explicit=False):
        """Start or reuse this root's sharing and subscription worker without a webpage."""
        def activate_owner():
            endpoint = self.ensure()
            self._post(endpoint, "background_activate", {"explicit": explicit}, timeout=30)
            return endpoint

        return self._retry_unaccepted(activate_owner)

    def release_implicit(self):
        """Retire an implicit worker after current operations, preserving explicit ownership."""
        endpoint = self.endpoint()
        if endpoint is not None:
            try:
                result = self._post(endpoint, "background_release", {}, timeout=30)
            except (_WorkerStopping,) + ((httpx.ConnectError,) if httpx else ()):
                pass
            else:
                if result["status"] in {"kept", "draining"}:
                    return result
        self.config.check_available()
        ownership = FileLock(runtime_path(self.config.root, "state") / "service.lock", timeout=45)
        with ownership:
            return {"status": "stopped"}

    def open_gateway(self, port=0, *, persistent=False):
        def open_session():
            endpoint = self.ensure(port=port)
            return endpoint, self._post(endpoint, "gateway_open", {"persistent": persistent}, timeout=120)

        return self._retry_unaccepted(open_session)

    def start_gateway(self, port=0, *, persistent=False):
        def enable_background():
            endpoint = self.ensure(port=port)
            self._post(endpoint, "gateway_background_start", {"persistent": persistent}, timeout=120)
            return endpoint["url"]

        return self._retry_unaccepted(enable_background)

    @staticmethod
    def _retry_unaccepted(operation):
        for attempt in range(2):
            try:
                return operation()
            except (httpx.ConnectError, _WorkerStopping) as exc:
                # Connection failure occurs before dispatch. A worker can finish
                # its idle shutdown between endpoint discovery and this POST.
                # Timeouts/read failures may follow a mutation and never retry.
                if attempt:
                    raise FQDBError(
                        "Worker stopped before accepting the request; retry the operation"
                    ) from exc
                time.sleep(0.1)

    def _call_once(self, action, args=None, timeout=120):
        args = args or {}
        endpoint = self.endpoint()
        if endpoint:
            return self._post(endpoint, action, args, timeout)
        if starts_worker(action, args):
            return self._post(self.ensure(), action, args, timeout)
        if action == "shutdown":
            return {"status": "stopped"}
        if action.startswith("gateway_"):
            return {"status": "stopped", "gateway": False}
        with self._local() as (endpoint, owner):
            if endpoint:
                return self._post(endpoint, action, args, timeout)
            return owner.dispatch(action, args)

    @staticmethod
    def _get(endpoint, path):
        with httpx.Client(trust_env=False, timeout=30) as c:
            response = c.get(endpoint["url"] + path, headers={"Authorization": "Bearer " + endpoint["token"]})
        _check_stopping(response)
        response.raise_for_status()
        return response.json()

    def get(self, path):
        for attempt in range(2):
            try:
                return self._get_once(path)
            except (httpx.ConnectError, _WorkerStopping) as exc:
                if attempt:
                    raise FQDBError("Worker stopped before accepting the read; retry the operation") from exc
                time.sleep(0.1)

    def _get_once(self, path):
        endpoint = self.endpoint()
        if endpoint:
            return self._get(endpoint, path)
        with self._local() as (endpoint, owner):
            if endpoint:
                return self._get(endpoint, path)
            route = urlsplit(path)
            if route.path == "/api/status":
                return owner.status() | {"service_running": False}
            if route.path == "/api/health":
                return {"data_dir": str(self.config.root), "status": "stopped"}
            if route.path == "/api/reports":
                return owner.store.reports()
            if route.path == "/api/logs":
                return manage("worker.logs", {"root": str(self.config.root), "foreground": False})
            if route.path.startswith("/api/console/"):
                pass  # Dashboard is no longer needed

                view = route.path.removeprefix("/api/console/")
                params = dict(parse_qsl(route.query))
                if view == "coverage":
                    return manage("calendar.read", {"root": str(owner.config.root), "params": params})
                return Dashboard(owner).view(view, params)
            raise FQDBError(f"Unknown local read: {route.path}")

    def wait(self, result, timeout=300):
        self.config.check_available()
        outcome = wait_native_job("downloads.wait_tasks", {
            "root": str(self.config.root), "ids": list(result.get("task_ids", ())), "timeout": timeout,
        })
        outcome.pop("ready")
        return result | outcome
