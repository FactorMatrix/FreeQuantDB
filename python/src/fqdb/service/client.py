"""Connect CLI and Python calls to the worker which owns their data directory."""

from __future__ import annotations

import os
import subprocess
import threading
import time

import httpx

from ..config import Config
from ..layout import runtime_path
from ..util import FQDBError
from fqdb.backend.spring import _command, core, manage, wait_native_job

DEFAULT_INTERVAL = 60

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
                _command() + ["service", "run", "--data-dir", str(self.config.root)],
                stdin=subprocess.DEVNULL, stdout=log, stderr=log, env=os.environ | {"FQDB_WEB_PORT": str(request["port"])}, **flags,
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

    @staticmethod
    def _post(endpoint, action, args, timeout):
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
        return self.ensure()

    def release_implicit(self):
        return {"status": "kept"} if self.endpoint() else {"status": "stopped"}

    def open_gateway(self, port=0, *, persistent=False):
        endpoint = self.ensure(port=port)
        return endpoint, {"url": endpoint["url"]}

    def start_gateway(self, port=0, *, persistent=False):
        return self.ensure(port=port)["url"]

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
        if action == "shutdown":
            return {"status": "stopped"}
        return self._post(self.ensure(), action, args, timeout)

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
        return self._get(self.ensure(), path)

    def wait(self, result, timeout=300):
        self.config.check_available()
        outcome = wait_native_job("downloads.wait_tasks", {
            "root": str(self.config.root), "ids": list(result.get("task_ids", ())), "timeout": timeout,
        })
        outcome.pop("ready")
        return result | outcome
