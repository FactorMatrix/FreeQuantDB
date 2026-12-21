"""Test resources for the real, authenticated Java workbench on loopback."""

import time

import httpx

from fqdb.backend.repositories.metadata import Store
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.service.client import Client


class Resident:
    def __init__(self, config):
        self.config = config
        self.store = Store(config.root)
        self.catalog = MagnetCatalog(config.root)
        self.client = Client(config)
        self._browsers = []

    def browser(self):
        url = self.client.ensure()["url"]
        http = httpx.Client(base_url=url, trust_env=False, timeout=20, follow_redirects=True)
        self._browsers.append(http)
        http.get(self.client.start_gateway()).raise_for_status()
        return http

    def close(self):
        for browser in self._browsers:
            browser.close()
        self.client.call("shutdown")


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


def accept_fixture(store, entry, source):
    """Install test bytes through the same checked Java snapshot transaction."""
    from fqdb.backend.spring import wait_native_job
    from fqdb.catalog.models import Entry

    result = wait_native_job("snapshot.accept_bt", {
        "root": str(store.root), "source": str(source), "size": source.stat().st_size,
        "entry": entry.to_dict(),
    })
    return Entry(**result["entry"])


def calendar_snapshot(index, packages, *, today, **window):
    """Send a distinct, immutable snapshot to the same Java calendar used by the workbench."""
    from uuid import uuid4
    from fqdb.backend.spring import core

    return core.call({
        "generation": uuid4().hex, "dataDir": "/synthetic", "today": today.isoformat(),
        "index": index, "packages": packages, **window,
    })


def coverage_timeline(index, packages, *, today):
    return calendar_snapshot(index, packages, today=today, operation="timeline")
