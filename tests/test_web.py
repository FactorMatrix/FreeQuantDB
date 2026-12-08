from fastapi.testclient import TestClient

from fqdb.config import Config
from fqdb.service.core import Owner
from fqdb.service.lifetime import Lifetime
from fqdb.web.app import create_app


def test_container_gateway_exchanges_each_link_for_one_browser_cookie(data_root):
    owner = Owner(Config(data_root))
    owner.lifetime = Lifetime(owner, resident=True)
    owner.start()
    try:
        app = create_app(owner, "test-token", require_gateway_session=True)
        with TestClient(app, base_url="http://localhost") as browser, TestClient(
            app, base_url="http://localhost"
        ) as other:
            for path in ("/", "/?session=invalid", "/api/status"):
                rejected = other.get(path)
                assert rejected.status_code == 401 and "set-cookie" not in rejected.headers
            assert other.post("/api/action/gateway_open", json={}).status_code == 401
            session = browser.post(
                "/api/action/gateway_open", json={}, headers={"Authorization": "Bearer test-token"}
            ).json()["session_id"]
            link = f"/?session={session}"
            assert other.get(link, headers={"sec-fetch-site": "cross-site"}).status_code == 403
            assert browser.get(link).status_code == 200
            assert other.get(link).status_code == 401
            assert browser.get("/api/health").status_code == 200
            browser.post("/api/action/gateway_close", json={"session_id": session}).raise_for_status()
            assert browser.get("/").status_code == 200
            assert other.get("/").status_code == 401
    finally:
        owner.close()


def test_public_easytier_join_requires_explicit_local_action(data_root, monkeypatch):
    owner = Owner(Config(data_root))
    changes = []

    def status():
        enabled = changes[-1] if changes else False
        return {
            "supported": True,
            "enabled": enabled,
            "starting": False,
            "connected": enabled,
            "peers": int(enabled),
            "error": None,
        }

    def set_enabled(enabled):
        changes.append(enabled)
        return status()

    monkeypatch.setattr(owner.public_easytier, "status", status)
    monkeypatch.setattr(owner.public_easytier, "set_enabled", set_enabled)
    try:
        with TestClient(
            create_app(owner, "test-token"), base_url="http://127.0.0.1", client=("127.0.0.1", 50000),
        ) as client:
            toggle = "/api/action/easytier_public_set"
            read = "/api/action/easytier_public_status"
            assert client.post(toggle, json={"enabled": True}).status_code == 401
            assert client.post(read, json={}).status_code == 401
            client.headers["Authorization"] = "Bearer test-token"
            client.post("/api/action/gateway_open", json={}).raise_for_status()
            settings = client.get("/api/console/settings").json()
            assert settings["easytier_can_join_public"] is True
            assert client.post(read, json={}).json() == status()
            for invalid in ({}, {"enabled": "true"}, {"enabled": True, "peer": "unmanaged.example"}):
                assert client.post(toggle, json=invalid).status_code == 400
            assert not changes
            assert client.post(toggle, json={"enabled": True}).json()["connected"] is True
            assert client.post(read, json={}).json()["peers"] == 1
            assert client.post(toggle, json={"enabled": False}).json()["enabled"] is False
            assert changes == [True, False]
    finally:
        owner.close()


def test_local_web_security_real_publish_query_and_settings(data_root):
    from test_contracts import sample_schema, prepare_inputs

    owner = Owner(Config(data_root))
    owner.shutdown = lambda: None
    owner.start()
    try:
        c = TestClient(create_app(owner, "test-token"), base_url="http://127.0.0.1")
        assert c.get("/api/status").status_code == 401
        assert c.post(
            "/api/action/gateway_open",
            json={},
            headers={"Authorization": "Bearer test-token"},
        ).status_code == 200
        assert c.get("/").status_code == 200
        assert c.get("/static/app.js").status_code == 200
        assert c.get("/api/status").status_code == 200
        assert (
            c.post(
                "/api/action/provider_start", json={}, headers={"origin": "https://untrusted.example"}
            ).status_code
            == 403
        )
        assert c.get("/", headers={"host": "rebinding.example"}).status_code == 403
        assert c.post("/api/action/register", json=sample_schema().to_dict()).status_code == 200
        inputs = prepare_inputs(data_root)
        result = c.post(
            "/api/action/publish",
            json={"dataset": "cn/stock/base", "frequency": "1d", "input_path": inputs["input"]},
        )
        assert result.status_code == 200, result.text
        query = {
            "instruments": ["000100.SZ"],
            "start_date": "2026-11-12",
            "end_date": "2026-11-13",
            "fields": ["trading_date", "close"],
            "limit": 1,
        }
        first = c.post("/api/query", json=query).json()
        assert len(first["records"]) == 1 and first["next_offset"] == 1 and first["metadata"]["synthetic"]
        second = c.post("/api/query", json=query | {"offset": 1}).json()
        assert first["records"][0]["trading_date"] != second["records"][0]["trading_date"]
        assert second["next_offset"] is None
        csv = c.post("/api/query", json=query | {"export": True})
        assert csv.status_code == 200 and "close" in csv.text and "text/csv" in csv.headers["content-type"]
        report = c.post("/api/action/check", json={"dataset": "cn/stock/base", "frequency": "1d", "deep": True})
        assert report.status_code == 200
        assert report.json()["summary"]["file_verified"] == 2
        assert c.post("/api/action/settings", json={"max_active": 2}).json()["max_active"] == 2
        assert (
            c.post(
                "/api/action/subscribe", json={"dataset": "cn/stock/base", "frequency": "1d", "interval": 3600}
            ).status_code
            == 200
        )
        assert c.get("/api/status").json()["subscriptions"]
    finally:
        owner.close()
