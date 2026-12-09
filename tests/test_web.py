from starlette.testclient import TestClient

from fqdb.config import Config
from fqdb.backend.services.core import Owner
from fqdb.backend.services.lifetime import Lifetime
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


def test_windows_easytier_profiles_and_routes_are_local_only(data_root, monkeypatch):
    owner = Owner(Config(data_root))
    client_easytier = owner.public_easytier
    monkeypatch.setattr(client_easytier, "supported", True)
    monkeypatch.setattr(client_easytier, "_worker", lambda stop, *_: stop.wait(2))
    credentials = data_root / "synthetic-auth.toml"
    credentials.write_text('network_name = "synthetic-network"\nnetwork_secret = "synthetic-secret"\n')
    credentials.chmod(0o600)
    actions = {
        "easytier_client_profiles": {},
        "easytier_client_profile_get": {"id": "public"},
        "easytier_client_profile_save": {
            "name": "Synthetic network", "ipv4_subnet": "10.77.0.0/24",
            "credentials": str(credentials), "bootstrap": ["tcp://example.invalid:11010"],
        },
        "easytier_client_profile_remove": {"id": "public"},
        "easytier_public_status": {},
        "easytier_public_set": {"enabled": True, "profile_id": "public"},
        "easytier_host_status": {},
        "easytier_host_start": {"id": "1" * 32},
        "easytier_host_stop": {"id": "1" * 32},
        "easytier_host_invite": {"id": "1" * 32},
        "easytier_host_shared_auth": {"id": "1" * 32},
        "easytier_host_credential_list": {"id": "1" * 32},
        "easytier_host_credential_issue": {"id": "1" * 32, "ttl": 3600, "reusable": True},
        "easytier_host_credential_revoke": {"id": "1" * 32, "credential_id": "0" * 20},
    }
    auth = {"Authorization": "Bearer test-token"}
    try:
        with (
            TestClient(create_app(owner, "test-token"), base_url="http://127.0.0.1",
                       client=("127.0.0.1", 50000)) as browser,
            TestClient(create_app(owner, "test-token", require_gateway_session=True), base_url="http://127.0.0.1",
                       client=("127.0.0.1", 50000), headers=auth) as container,
        ):
            for action, args in actions.items():
                path = f"/api/action/{action}"
                assert browser.post(path, json=args).status_code == 401
                assert browser.post(path, json=args, headers=auth | {"X-Forwarded-For": "127.0.0.1"}).status_code == 404
                assert container.post(path, json=args).status_code == 404

            browser.headers.update(auth)

            def post(action, args):
                return browser.post(f"/api/action/{action}", json=args)

            saved = post("easytier_client_profile_save", actions["easytier_client_profile_save"])
            saved.raise_for_status()
            profile_id = saved.json()["profile"]["id"]
            assert "synthetic-secret" not in saved.text
            started = post("easytier_public_set", {"enabled": True, "profile_id": profile_id})
            assert started.json()["profile_id"] == profile_id
            assert post("easytier_client_profile_remove", {"id": profile_id}).status_code == 400
            assert post("settings", {"easytier_profile_id": "public"}).status_code == 400
            post("easytier_public_set", {"enabled": False}).raise_for_status()
            removed = post("easytier_client_profile_remove", {"id": profile_id})
            assert [row["id"] for row in removed.json()["profiles"]] == ["public"]
            assert post("easytier_public_status", {}).json()["profile_id"] == "public"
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
