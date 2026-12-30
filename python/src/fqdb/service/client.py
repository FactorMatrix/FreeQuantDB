"""Connect CLI and Python calls to the worker which owns their data directory."""

from __future__ import annotations

import atexit
import os
import sys
from threading import Lock
import time

import httpx

from ..config import Config
from ..upgrade.detect import detect_install_mode
from ..util import FQDBError
from fqdb.backend.spring import manage, wait_native_job


_pool_lock = Lock()
_pool = None
_pool_factory = None
_verified_endpoints: set[tuple[str, int | None]] = set()


def _http():
    global _pool, _pool_factory
    with _pool_lock:
        if _pool is None or _pool_factory is not httpx.Client:
            if _pool is not None:
                _pool.close()
            _pool_factory = httpx.Client
            _pool = httpx.Client(trust_env=False, limits=httpx.Limits(max_keepalive_connections=8))
        return _pool


@atexit.register
def _close_pool():
    if _pool is not None:
        _pool.close()


def _after_fork():
    global _pool, _pool_lock
    _pool, _pool_lock = None, Lock()
    _verified_endpoints.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork)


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

    def ensure(self, port=0, *, listen=None):
        """Ask the JVM to start or reuse the owner of this data root."""
        self.config.check_available()
        options = {key: os.environ[key] for key in (
            "FQDB_USER_CONFIG", "FQDB_DATA_DIR", "FQDB_DEFAULT_CATALOG_SOURCE",
            "FQDB_UPGRADE_SOCKET", "FQDB_RELEASE_API_BASE", "FQDB_PYPI_BASE", "FQDB_VERSION_OVERRIDE",
        ) if key in os.environ}
        options["FQDB_PYTHON"] = sys.executable
        options["FQDB_INSTALL_MODE"] = detect_install_mode()
        if listen is not None:
            options["listen"] = listen
        return wait_native_job("worker.start", {
            "root": str(self.config.root), "port": port, **options,
        })["endpoint"]

    @staticmethod
    def _assert_protocol(remote_proto, endpoint_url, remote_ver="unknown"):
        if remote_proto is None:
            return
        from .. import PROTOCOL_VERSION, __version__

        try:
            parsed = int(remote_proto)
        except (TypeError, ValueError):
            return
        if parsed != PROTOCOL_VERSION:
            raise FQDBError(
                f"FreeQuantDB protocol version mismatch: Python SDK expects protocol v{PROTOCOL_VERSION} "
                f"(fqdb {__version__}), but resident service at {endpoint_url} reports protocol "
                f"v{parsed} (fqdb {remote_ver}). Run `fqdb service stop` and retry."
            )

    @staticmethod
    def _verify_protocol(endpoint):
        key = (endpoint["url"], endpoint.get("pid"))
        if key in _verified_endpoints:
            return
        response = _http().get(
            endpoint["url"] + "/api/health",
            timeout=10,
            headers={"Authorization": "Bearer " + endpoint["token"]},
        )
        _check_stopping(response)
        if response.is_success:
            try:
                body = response.json()
            except ValueError:
                body = {}
            remote_proto = body.get("protocol_version") if isinstance(body, dict) else None
            if remote_proto is None:
                remote_proto = response.headers.get("X-FQDB-Protocol-Version")
            remote_ver = body.get("version", "unknown") if isinstance(body, dict) else "unknown"
            Client._assert_protocol(remote_proto, endpoint["url"], remote_ver)
            _verified_endpoints.add(key)

    @staticmethod
    def _post(endpoint, action, args, timeout):
        response = _http().post(
            endpoint["url"] + "/api/action/" + action, timeout=timeout, json=args,
            headers={"Authorization": "Bearer " + endpoint["token"]},
        )
        _check_stopping(response)
        # Always allow `shutdown` so operators can stop a mismatched background service cleanly.
        if action != "shutdown":
            Client._assert_protocol(response.headers.get("X-FQDB-Protocol-Version"), endpoint["url"])
        if not response.is_success:
            raise FQDBError(response.text)
        return response.json()

    def call(self, action, args=None, timeout=120):
        return self._retry_unaccepted(lambda: self._call_once(action, args, timeout), read_only=action == "plan")

    def activate(self, *, explicit=False):
        return self.ensure()

    def release_implicit(self):
        return {"status": "kept"} if self.endpoint() else {"status": "stopped"}

    def open_gateway(self, port=0, *, persistent=False):
        def request():
            endpoint = self.ensure(port=port)
            lease = self._post(endpoint, "gateway_open", {"persistent": persistent}, 120)
            return endpoint, lease

        return self._retry_unaccepted(request)

    def start_gateway(self, port=0, *, persistent=False):
        endpoint, lease = self.open_gateway(port=port, persistent=persistent)
        return endpoint["url"] + "/?session=" + lease["session_id"]

    @staticmethod
    def _retry_unaccepted(operation, *, read_only=False):
        for attempt in range(2):
            try:
                return operation()
            except (httpx.ConnectError, httpx.RemoteProtocolError, _WorkerStopping) as exc:
                if isinstance(exc, httpx.RemoteProtocolError) and not read_only:
                    raise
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
        if action == "provider_start" and "listen" in args:
            return self._post(self.ensure(listen=args["listen"]), action, args, timeout)
        return self._post(self.ensure(), action, args, timeout)

    @staticmethod
    def _get(endpoint, path):
        response = _http().get(endpoint["url"] + path, timeout=30,
                               headers={"Authorization": "Bearer " + endpoint["token"]})
        _check_stopping(response)
        if path != "/api/health":
            Client._assert_protocol(response.headers.get("X-FQDB-Protocol-Version"), endpoint["url"])
        response.raise_for_status()
        return response.json()

    def get(self, path):
        for attempt in range(2):
            try:
                return self._get_once(path)
            except (httpx.ConnectError, httpx.RemoteProtocolError, _WorkerStopping) as exc:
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
        return result | outcome
