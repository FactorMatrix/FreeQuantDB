from contextlib import suppress
import json
from pathlib import Path
from socketserver import StreamRequestHandler, UnixStreamServer
import sys
from tempfile import TemporaryDirectory
import threading

from starlette.testclient import TestClient
import pytest

from fqdb.config import Config
from fqdb.backend.services.core import Owner
from fqdb.web.app import create_app


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Production Unix socket is a Linux interface")
_HOST = "http://127.0.0.1:18787"
_TRUSTED = ("172.30.10.1", 42001)
_TOKEN = {"Authorization": "Bearer test-token"}
_STATUS = "/api/action/easytier_seed_status"
_SET = "/api/action/easytier_seed_set"
_STATE = {
    "enabled": True, "network_name": "synthetic-public", "ip": "10.189.0.3",
    "port": 34037, "error": None, "starting": False,
}


@pytest.fixture
def seed_controller(monkeypatch):
    requests = []
    replies = []

    class Controller(StreamRequestHandler):
        def handle(self):
            requests.append(json.loads(self.rfile.readline()))
            response = replies.pop(0) if replies else {"ok": True, "status": _STATE}
            if isinstance(response, dict):
                response = json.dumps(response).encode() + b"\n"
            with suppress(BrokenPipeError, ConnectionResetError):
                self.wfile.write(response)

    with TemporaryDirectory(prefix="fqdb-seed-") as directory:
        path = str(Path(directory) / "control.sock")
        monkeypatch.setenv("FQDB_EASYTIER_ADMIN_SOCKET", path)
        monkeypatch.setenv("FQDB_EASYTIER_ADMIN_PEER", _TRUSTED[0])
        with UnixStreamServer(path, Controller) as server:
            worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
            worker.start()
            try:
                yield requests, replies
            finally:
                server.shutdown()
                worker.join(timeout=2)


@pytest.fixture
def owner(data_root):
    service = Owner(Config(data_root))
    try:
        yield service
    finally:
        service.close()


def test_docker_workbench_uses_the_private_socket_without_enabling_legacy_routes(owner, seed_controller):
    requests, _ = seed_controller
    app = create_app(owner, "test-token", require_gateway_session=True)
    with TestClient(app, base_url=_HOST, client=_TRUSTED) as browser:
        assert browser.post(_STATUS, json={}).status_code == 401
        assert not requests
        session = browser.post("/api/action/gateway_open", json={}, headers=_TOKEN).json()["session_id"]
        assert browser.get("/", params={"session": session}).status_code == 200
        settings = browser.get("/api/console/settings").json()
        assert settings["easytier_can_manage_seed"] is True
        assert settings["easytier_can_manage"] is False
        assert settings["easytier_can_join_public"] is False
        assert browser.post(_STATUS, json={}, headers={"Origin": _HOST}).json() == _STATE
        assert browser.post(_SET, json={"enabled": True}, headers={"Origin": _HOST}).json() == _STATE
        assert browser.post("/api/action/easytier_public_set", json={"enabled": True}).status_code == 404
        assert browser.post(_SET, json={"enabled": 1}).status_code == 400
        assert browser.post(_SET, json={"enabled": True, "unit": "anything"}).status_code == 400
        assert browser.post(_STATUS, json={"path": "/tmp/other.sock"}).status_code == 400
        assert requests == [{"action": "status"}, {"action": "set", "enabled": True}]


@pytest.mark.parametrize(
    ("peer", "headers", "status"),
    [
        (("172.30.10.42", 42001), {}, 404),
        (_TRUSTED, {"X-Forwarded-For": "127.0.0.1"}, 404),
        (_TRUSTED, {"Forwarded": "for=127.0.0.1"}, 404),
        (_TRUSTED, {"Via": "1.1 local-proxy"}, 404),
        (_TRUSTED, {"X-Real-IP": "127.0.0.1"}, 404),
        (_TRUSTED, {"Origin": "http://127.0.0.1:18788"}, 403),
        (_TRUSTED, {"Origin": "http://example.invalid"}, 403),
        (_TRUSTED, {"Sec-Fetch-Site": "cross-site"}, 403),
        (_TRUSTED, {"Host": "example.invalid"}, 403),
    ],
)
def test_docker_seed_actions_reject_untrusted_requests(owner, seed_controller, peer, headers, status):
    requests, _ = seed_controller
    app = create_app(owner, "test-token", require_gateway_session=True)
    with TestClient(app, base_url=_HOST, client=peer) as client:
        result = client.post(_SET, json={"enabled": False}, headers=_TOKEN | headers)
        assert result.status_code == status
        assert not requests


def test_docker_loopback_can_manage_seed_but_noncontainer_and_unconfigured_apps_cannot(
    owner, seed_controller, monkeypatch,
):
    requests, _ = seed_controller
    app = create_app(owner, "test-token", require_gateway_session=True)
    with TestClient(app, base_url=_HOST, client=("127.0.0.1", 42001)) as client:
        assert client.post(_STATUS, json={}, headers=_TOKEN).status_code == 200
    with TestClient(create_app(owner, "test-token"), base_url=_HOST, client=("127.0.0.1", 42001)) as client:
        assert client.post(_STATUS, json={}, headers=_TOKEN).status_code == 404
    monkeypatch.delenv("FQDB_EASYTIER_ADMIN_SOCKET")
    app = create_app(owner, "test-token", require_gateway_session=True)
    with TestClient(app, base_url=_HOST, client=_TRUSTED) as client:
        assert client.post(_STATUS, json={}, headers=_TOKEN).status_code == 404
    assert requests == [{"action": "status"}]


def test_bad_unix_replies_do_not_leak_controller_details(owner, seed_controller):
    _, replies = seed_controller
    app = create_app(owner, "test-token", require_gateway_session=True)
    with TestClient(app, base_url=_HOST, client=_TRUSTED) as client:
        replies.extend([
            {"ok": False, "error": "private-controller-path"},
            {"ok": True, "status": _STATE | {"port": True}},
            b'{"unexpected":"' + b"x" * 5000 + b'"}\n',
        ])
        for _ in range(3):
            result = client.post(_STATUS, json={}, headers=_TOKEN)
            assert result.status_code == 503 and "private-controller-path" not in result.text
        replies.append({"ok": True, "status": _STATE | {"error": "private-controller-path"}})
        result = client.post(_STATUS, json={}, headers=_TOKEN)
        assert result.status_code == 200
        assert result.json()["error"] and "private-controller-path" not in result.text
