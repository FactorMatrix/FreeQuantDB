"""Exercise the Spring HTTP listener against each test's own native worker ports."""

from contextlib import ExitStack
from contextvars import ContextVar
import threading
import time

import httpx
import pytest

from fqdb.backend.controllers.native import WorkerPorts
from fqdb.backend.dashboard import Dashboard
from fqdb.backend.services.lifetime import Lifetime
from fqdb.backend.spring import CoreProcess
from fqdb.frontend import STATIC_DIR


_resources = ContextVar("workbench_http_resources")


@pytest.fixture(autouse=True)
def _close_workbench_listeners():
    with ExitStack() as stack:
        token = _resources.set(stack)
        try:
            yield
        finally:
            _resources.reset(token)


class Workbench:
    def __init__(self, owner, token, *, container=False, background_overview=False):
        if not hasattr(owner, "lifetime"):
            owner.lifetime = Lifetime(owner)
        if not hasattr(owner, "lifecycle_lock"):
            owner.lifecycle_lock = threading.RLock()
            owner.lifecycle_requests = 0
            owner.lifecycle_stopping = False
        dashboard = Dashboard(owner, background_overview=background_overview)
        if dashboard.overview is not None:
            owner.overview = dashboard.overview
            _resources.get().callback(dashboard.overview.close)
        ports = WorkerPorts(owner, dashboard, container)
        listener = CoreProcess()
        _resources.get().callback(listener.close)
        self.port = listener.listen(ports, {
            "port": 0, "container": container, "token": token, "assets": str(STATIC_DIR),
            "dataDir": str(owner.config.root),
            "seedPeers": sorted(ports.seed_admin.peers) if ports.seed_admin else [],
        })

    def client(self, *, source="127.0.0.1", headers=None, host="127.0.0.1"):
        client = httpx.Client(
            base_url=f"http://{host}:{self.port}", headers=headers, trust_env=False,
            transport=httpx.HTTPTransport(local_address=source, trust_env=False),
            follow_redirects=True, timeout=20,
        )
        _resources.get().callback(client.close)
        return client


def checked_calendar(client, params):
    deadline = time.monotonic() + 10
    while True:
        response = client.get("/api/console/coverage", params=params)
        assert response.status_code == 200, response.text
        body = response.json()
        if body["catalog_ready"] and body["verification"] == "ready":
            return body
        assert time.monotonic() < deadline, body
        time.sleep(0.05)
