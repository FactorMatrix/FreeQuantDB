"""Synthetic lifecycle checks: work runs only after an explicit activation."""

import time

from filelock import FileLock, Timeout
import httpx

import fqdb
from fqdb.config import Config
from fqdb.service.client import Client
from test_contracts import setup_store


def wait_for(predicate, *, timeout=20):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = predicate()
        if value:
            return value
        time.sleep(0.1)
    raise AssertionError("Synthetic lifecycle transition did not finish")


def stopped(client):
    if client.endpoint() is not None:
        return False
    try:
        with FileLock(client.config.root / ".state/state/service.lock", timeout=0):
            return not (client.config.root / ".state/state/service.json").exists()
    except Timeout:
        return False


def shutdown(client):
    if client.endpoint() is not None:
        client.call("shutdown")
    wait_for(lambda: stopped(client))


def test_empty_worker_persists_until_explicit_shutdown(data_root):
    fqdb.init(data_root)
    client = Client(data_root)
    try:
        endpoint = client.ensure()
        assert endpoint["url"].startswith("http://127.0.0.1:")
        with httpx.Client(trust_env=False, timeout=3) as http:
            response = http.get(client.start_gateway(), follow_redirects=True)
        assert response.status_code == 200
        assert client.endpoint() == endpoint
        shutdown(client)
        assert client.endpoint() is None
    finally:
        if client.endpoint():
            shutdown(client)


def test_new_root_defaults_to_public_discovery_and_keeps_saved_network_settings(data_root):
    config = Config(data_root / "SYNTHETIC-fresh").ensure()
    defaults = config.read()
    assert defaults["discovery"] is True
    assert defaults["listen"] == "0.0.0.0:0"
    assert defaults["auto_seed"] is True
    config.update(discovery=False, listen="127.0.0.2:0")
    saved = Config(config.root).ensure().read()
    assert saved["discovery"] is False
    assert saved["listen"] == "127.0.0.2:0"


def test_explicit_provider_keeps_worker_alive_until_stopped(data_root):
    setup_store(data_root)
    fqdb.init(data_root)
    client = Client(data_root)
    try:
        result = fqdb.provider.start(upload_limit=12345)
        assert result["provider"] is True
        endpoint = client.endpoint()
        assert endpoint is not None
        time.sleep(6)
        assert client.endpoint()["pid"] == endpoint["pid"]
        assert fqdb.provider.status()["provider"] is True
        fqdb.provider.stop()
        assert client.endpoint() == endpoint
        shutdown(client)
        assert client.endpoint() is None
    finally:
        if client.endpoint():
            shutdown(client)


def test_browser_exit_preserves_worker_and_upload_preference(data_root):
    store, _, _ = setup_store(data_root)
    client = Client(store.root)
    try:
        endpoint, session = client.open_gateway()
        assert session["active"]
        wait_for(lambda: any(t["seeding"] for t in client.get("/api/status")["transfers"]))
        with httpx.Client(trust_env=False) as browser:
            assert browser.get(endpoint["url"] + "/?session=" + session["session_id"], follow_redirects=True).status_code == 200
        assert client.endpoint()["pid"] == endpoint["pid"]
        client.call("provider_stop")
        assert not client.get("/api/status")["provider"]
        shutdown(client)
        assert client.ensure()["pid"] != endpoint["pid"]
        assert not client.get("/api/status")["provider"]
    finally:
        shutdown(client)
