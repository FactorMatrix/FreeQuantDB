"""Exercise the actual Java listener, browser policy and one loopback torrent session."""

import json
import os
import signal

import httpx

from fqdb.service.client import Client
from fqdb.util import sha256
from gateway_helpers import loopback_config, wait_for
from magnet_helpers import mirror
from test_contracts import setup_store


def test_authenticated_workbench_task_controls_and_integrity(data_root):
    source = data_root / "provider"
    setup_store(source)
    catalog = mirror(source)
    descriptor = json.loads((catalog / "index.json").read_text())["packages"][0]
    provider = Client(source)
    receiver = Client(loopback_config(data_root / "consumer"))
    try:
        receiver.call("update", {"source": str(catalog)})
        endpoint = receiver.ensure()
        assert receiver.ensure() == endpoint
        with httpx.Client(base_url=endpoint["url"], trust_env=False, timeout=15) as browser:
            assert browser.get("/api/status").status_code == 401
            assert browser.get("/").status_code == 200
            assert browser.get("/api/status").status_code == 200
            assert browser.post("/api/action/shutdown", json={}, headers={"Origin": "https://example.org"}).status_code == 403
            scope = {"dataset": "cn/stock/base", "frequency": "1d"}
            for page in ("dataset", "browse", "instruments"):
                result = browser.get("/api/console/" + page, params=scope)
                assert result.status_code == 200, result.text
            for action in ("easytier_client_profiles", "easytier_public_status", "easytier_network_list"):
                response = browser.post("/api/action/" + action, json={})
                assert response.status_code == 200, (action, response.text)
        transfer = receiver.call("download_package", {"catalog_path": descriptor})
        task_id, = transfer["task_ids"]
        for action in ("pause", "resume", "cancel", "retry"):
            row = receiver.call("task", {"id": task_id, "operation": action})
            assert row["id"] == task_id
            if action == "pause":
                assert row["status"] == "paused"
            if action == "cancel":
                assert row["status"] == "cancelled"
        second = json.loads((catalog / "index.json").read_text())["packages"][1]
        paused_id, = receiver.call("download_package", {"catalog_path": second})["task_ids"]
        receiver.call("task", {"id": paused_id, "operation": "pause"})
        # Kill only the isolated test service after confirming the owner PID and data root.
        health = receiver.get("/api/health")
        assert health["pid"] == endpoint["pid"] and health["data_dir"] == str(receiver.config.root)
        os.kill(endpoint["pid"], signal.SIGTERM if os.name == "nt" else signal.SIGKILL)
        wait_for(lambda: receiver.endpoint() is None)
        restarted = receiver.ensure()
        assert restarted["pid"] != endpoint["pid"] and restarted["token"] != endpoint["token"]
        assert httpx.get(restarted["url"] + "/api/status", trust_env=False,
                         headers={"Authorization": "Bearer " + endpoint["token"]}).status_code == 401
        port = provider.call("provider_start")["listen_port"]
        receiver.call("peers_add", {"ip": "127.0.0.1", "port": port})
        completed = receiver.wait(transfer, timeout=35)
        assert completed["status"] == "complete", completed
        statuses = {task["id"]: task["status"] for task in receiver.get("/api/status")["tasks"]}
        assert statuses[paused_id] == "paused"
        task = completed["tasks"][0]
        assert task["metrics"]["bt_pieces_verified"] and task["metrics"]["downloaded"] > 0
        assert sha256(receiver.config.root / task["body"]["entry"]["file"]) == json.loads(
            (catalog / descriptor).read_text()
        )["sha256"]
    finally:
        receiver.call("shutdown")
        provider.call("shutdown")
        wait_for(lambda: receiver.endpoint() is None and provider.endpoint() is None)


def test_local_folder_selection_and_profile_secrets(empty_data_root):
    root = empty_data_root / "first"
    target = empty_data_root / "second"
    client = Client(loopback_config(root))
    next_client = Client(loopback_config(target))
    try:
        endpoint = client.ensure()
        with httpx.Client(base_url=endpoint["url"], trust_env=False) as browser:
            assert browser.get("/").status_code == 200
            assert browser.post("/api/action/task", json={"operation": "resume"}).status_code == 400
            assert browser.post("/api/action/storage_list", json={"path": str(root)},
                                headers={"X-Forwarded-For": "127.0.0.1"}).status_code == 404
            assert browser.post("/api/action/storage_switch", json={"path": str(root / "data")}).status_code == 400
        assert "data" in client.call("storage_list", {"path": str(root)})["directories"]
        auth = {"network_name": "synthetic", "network_secret": "synthetic-shared-test"}
        profile = {"name": "synthetic", "profile": {"virtual_ip": "10.79.73.4/24",
                   "bootstrap": ["tcp://bootstrap.example:11010"], "instance_dir": "../synthetic-instance"}}
        saved = client.call("easytier_network_save", profile | {"auth": auth})
        assert auth["network_secret"] not in json.dumps(saved)
        assert auth["network_secret"] not in json.dumps(client.call("easytier_network_list"))
        assert client.call("easytier_host_shared_auth", {"id": saved["id"]})["auth"] == auth
        result = client.call("storage_switch", {"path": str(target)})
        assert result["url"] == next_client.endpoint()["url"]
        assert next_client.get("/api/health")["data_dir"] == str(target)
        wait_for(lambda: client.endpoint() is None)
    finally:
        client.call("shutdown")
        next_client.call("shutdown")
