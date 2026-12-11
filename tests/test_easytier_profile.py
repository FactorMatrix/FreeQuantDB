from ipaddress import IPv4Network
import json
from pathlib import Path
import shlex
import stat
import secrets
import subprocess
import sys
import tomllib

import pytest

from fqdb.config import Config
from fqdb.catalog.remote import MirrorRequestError
from fqdb.catalog.magnet import OFFICIAL_SOURCE, MagnetCatalog
from fqdb.easytier.supervisor import _core_config, _node, _profile
from fqdb.easytier.public import _public_config, read_public_config
from fqdb.easytier.worker import initialize
from fqdb.backend.services.core import Owner
from fqdb.util import FQDBError
from workbench_http import Workbench
from test_magnet_catalog import serve_github_snapshot as serve_github_snapshot


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="isolated EasyTier requires Linux")
_LOCAL_CLIENT = "127.0.0.1"


def test_private_profile_and_port_only_peer(empty_data_root):
    directory = empty_data_root
    auth = directory / "auth.toml"
    secret = secrets.token_urlsafe()
    auth.write_text(f'network_name = "fqdb-test"\nnetwork_secret = "{secret}"\n')
    auth.chmod(0o600)
    path = directory / "profile.toml"
    path.write_text(
        'virtual_ip = "10.88.1.1/24"\nbootstrap = ["tcp://bootstrap.example:443", "wss://relay.example"]\n'
        'credentials = "auth.toml"\ninstance_dir = "instance"\npeer_file = "peer.json"\n'
    )
    profile, ip = _profile(path)
    core = tomllib.loads(_core_config(profile, "fqdbtun0"))
    assert [entry["uri"] for entry in core["peer"]] == ["tcp://bootstrap.example:443", "wss://relay.example"]
    assert core["network_identity"]["network_secret"] == secret
    assert core["listeners"] == [] and core["flags"]["private_mode"]
    assert not core["flags"]["enable_exit_node"]
    peer = profile["peer_file"]
    peer.write_text(json.dumps({"ip": "10.88.1.2", "port": 41703}))
    assert _node(peer, ip) == {"ip": "10.88.1.2", "port": 41703}
    for invalid in (
        {"ip": "10.88.1.2", "port": 0},
        {"ip": "10.88.1.2", "port": True},
        {"ip": "10.88.2.2", "port": 80},
        {"ip": "10.88.1.255", "port": 10},
        {"ip": "10.88.1.2", "port": 80, "network_secret": secret},
    ):
        peer.write_text(json.dumps(invalid))
        with pytest.raises(FQDBError) as error:
            _node(peer, ip)
        assert secret not in str(error.value)
    auth.chmod(0o644)
    with pytest.raises(FQDBError, match="private regular file"):
        _core_config(profile, "fqdbtun0")
    path.write_text(path.read_text().replace("10.88.1.1/24", "10.88.1.1/0"))
    with pytest.raises(FQDBError, match="overlay subnet"):
        _profile(path)


def test_init_does_not_select_a_root_or_start_a_worker(empty_data_root, monkeypatch):
    instance = empty_data_root / "overlay"
    selection = empty_data_root / "normal.json"
    monkeypatch.setenv("FQDB_AUTOSTART", "1")
    monkeypatch.setenv("FQDB_USER_CONFIG", str(selection))
    subprocess.run([sys.executable, "-m", "fqdb", "easytier", "init", str(instance)], check=True)
    assert initialize(instance) == instance and not selection.exists()
    assert sorted(x.name for x in instance.iterdir()) == [".fqdb-easytier"]
    foreign = empty_data_root / "existing"
    foreign.mkdir(mode=0o700)
    (foreign / "data").mkdir()
    with pytest.raises(FQDBError, match="empty directory"):
        initialize(foreign)


def test_gateway_edits_the_cli_profile_without_activating_or_reading_references(empty_data_root):
    owner = Owner(Config(empty_data_root / "user's test root"))
    try:
        with Workbench(owner, "test-token").client() as client:
            get = "/api/action/easytier_profile_get"
            save = "/api/action/easytier_profile_save"
            assert client.post(get, json={}).status_code == 401
            client.headers["Authorization"] = "Bearer test-token"
            client.post("/api/action/gateway_open", json={}).raise_for_status()
            assert client.get("/api/console/settings").json()["easytier_can_manage"] is True
            blank = client.post(get, json={}).json()
            target = Path(blank["path"])
            assert blank == {
                "path": str(target), "command": None, "profile": None, "supported": True, "public_config": None,
            }
            assert target == owner.config.root / ".state" / "easytier.toml" and not target.exists()
            profile = {
                "virtual_ip": "10.97.0.3/24",
                "bootstrap": [
                    "tcp://bootstrap.example:443",
                    "udp://bootstrap.example:38741",
                    "wss://relay.example:8443",
                ],
                "credentials": '入网/"local".toml',
                "instance_dir": "../isolated",
                "peer_file": "remote-node.json",
                "catalog": "../catalog",
                "package": "cn/stock/base/1d/2097/2097.parquet.json",
            }
            assert (
                client.post(
                    save, json={"profile": profile}, headers={"Origin": "http://remote.invalid"}
                ).status_code
                == 403
            )
            saved = client.post(save, json={"profile": profile})
            assert saved.status_code == 200 and saved.json()["profile"] == profile
            assert client.post(get, json={}).json() == saved.json()
            assert (
                tomllib.loads(target.read_text()) == profile and stat.S_IMODE(target.stat().st_mode) == 0o600
            )
            assert shlex.split(saved.json()["command"]) == [
                "sudo",
                sys.executable,
                "-I",
                "-m",
                "fqdb",
                "easytier",
                "run",
                "--config",
                str(target),
            ]
            resolved, _ = _profile(target)
            assert resolved["peer_file"] == target.parent / "remote-node.json"
            assert resolved["credentials"] == target.parent / profile["credentials"]
            assert not resolved["instance_dir"].exists()
            target.write_text(target.read_text().replace("10.97.0.3", "10.97.0.4"))
            assert client.post(get, json={}).json()["profile"]["virtual_ip"] == "10.97.0.4/24"
            previous = target.read_bytes()
            secret = secrets.token_urlsafe()
            for invalid in (
                profile | {"virtual_ip": secret},
                profile | {"bootstrap": ["tcp://user:" + secret + "@bootstrap.example:443"]},
                profile | {"bootstrap": ["udp://bootstrap.example:65536"]},
                profile | {"bootstrap": ["tcp://bootstrap.example"]},
                profile | {"bootstrap": ["wss://relay.example:0"]},
                profile | {"bootstrap": ["wss://relay.example?token=" + secret]},
                profile | {"peer_file": profile["credentials"]},
                profile | {"network_secret": secret},
                profile | {"instance_dir": None},
                profile | {"package": "../outside.parquet.json"},
                profile | {"public_bootstrap": "true"},
            ):
                rejected = client.post(save, json={"profile": invalid})
                assert rejected.status_code == 400 and secret not in rejected.text
                assert target.read_bytes() == previous
            credentials = resolved["credentials"]
            credentials.parent.mkdir()
            credentials.write_text(f'network_secret = "{secret}"\n')
            target.unlink()
            target.symlink_to(credentials)
            hidden = client.post(get, json={}).json()
            assert hidden["profile"] is None and hidden["error"] and secret not in str(hidden)
            target.unlink()
            target.write_text(f'network_secret = "{secret}"\n')
            hidden = client.post(get, json={}).json()
            assert hidden["profile"] is None and hidden["error"] and secret not in str(hidden)
            assert client.post(save, json={"profile": profile}).json()["profile"] == profile
            assert owner._engine is None and not owner.background_active
    finally:
        owner.close()


@pytest.mark.parametrize(
    ("peer", "proxy_headers", "container"),
    [
        pytest.param("127.0.0.2", {}, False, id="remote-with-localhost-host"),
        pytest.param(_LOCAL_CLIENT, {"Forwarded": "for=192.0.2.42"}, False, id="standard-forwarded"),
        pytest.param(_LOCAL_CLIENT, {"X-Forwarded-For": "127.0.0.1"}, False, id="forwarded-for"),
        pytest.param(_LOCAL_CLIENT, {"X-Forwarded-Host": "localhost"}, False, id="forwarded-host"),
        pytest.param(_LOCAL_CLIENT, {"X-Real-IP": "127.0.0.1"}, False, id="real-ip"),
        pytest.param(_LOCAL_CLIENT, {"Via": "1.1 loopback-proxy"}, False, id="via"),
        pytest.param(_LOCAL_CLIENT, {}, True, id="authenticated-container-browser"),
    ],
)
def test_remote_workbench_can_manage_host_easytier(empty_data_root, monkeypatch, peer, proxy_headers, container):
    source = empty_data_root / "catalog"
    source.mkdir()
    (source / "easytier.json").write_text(json.dumps({
        "schema_version": 1, "bootstrap": ["tcp://relay.example:443"],
    }))
    monkeypatch.setenv("FQDB_DEFAULT_CATALOG_SOURCE", str(source / "index.json"))
    owner = Owner(Config(empty_data_root / "managed"))
    profile = {
        "virtual_ip": "10.97.0.3/24", "bootstrap": ["tcp://relay.example:443"],
        "credentials": "auth.toml", "instance_dir": "../instance",
    }
    actions = {
        "profile_get": {"role": "host"},
        "profile_save": {"role": "host", "profile": profile},
        "network_list": {},
        "network_get": {"id": "0" * 32},
        "network_save": {"name": "SYNTHETIC", "profile": profile},
        "public_refresh": {},
        "public_status": {},
        "public_set": {"enabled": True},
    }
    try:
        app = Workbench(owner, "test-token", container=container)
        with app.client(host="localhost", source=peer, headers=proxy_headers) as client:
            auth = {"Authorization": "Bearer test-token"}
            session = client.post("/api/action/gateway_open", json={}, headers=auth)
            session.raise_for_status()
            if container:
                client.get("/", params={"session": session.json()["session_id"]}).raise_for_status()
                assert client.cookies.get(f"fqdb_{client.base_url.port}") == "test-token"
            else:
                client.headers.update(auth)

            settings = client.get("/api/console/settings")
            assert settings.status_code == 200
            capabilities = settings.json()
            assert capabilities["local_data_can_delete"] is False
            assert capabilities["easytier_can_manage_seed"] is False
            assert client.post("/api/action/local_delete_preview", json={}).status_code == 404
            assert client.post("/api/action/easytier_seed_set", json={}).status_code == 404
            if container:
                assert capabilities["easytier_can_manage"] is False
                assert capabilities["easytier_can_join_public"] is False
                for action, payload in actions.items():
                    assert client.post(f"/api/action/easytier_{action}", json=payload).status_code == 404
                malformed = client.post(
                    "/api/action/easytier_network%5fsave", content="{", headers={"Content-Type": "application/json"},
                )
                assert malformed.status_code == 404
                assert not list((owner.config.root / ".state").glob("easytier*"))
                return

            assert capabilities["easytier_can_manage"] is True
            assert capabilities["easytier_can_isolate"] is True
            save = "/api/action/easytier_profile_save"
            payload = actions["profile_save"]
            rejected = client.post(save, json=payload, headers={"Origin": "http://remote.invalid"})
            assert rejected.status_code == 403
            assert not list((owner.config.root / ".state").glob("easytier*"))
            client.post(save, json=payload).raise_for_status()
            actual = client.post("/api/action/easytier_profile_get", json=actions["profile_get"]).json()
            assert actual["profile"] == profile
            assert tomllib.loads(Path(actual["path"]).read_text()) == profile
            del client.headers["Authorization"]
            assert client.post(save, json=payload).status_code == 401
    finally:
        owner.close()


@pytest.mark.parametrize(
    ("legacy_fields", "legacy_role", "runnable"),
    [
        ({}, "host", True),
        ({"peer_file": "node.json"}, "join", True),
        ({"package": "cn/stock/base/1d/2097/2097.parquet.json"}, "join", False),
    ],
    ids=["host", "join", "package-only"],
)
def test_gateway_keeps_role_profiles_and_legacy_separate(empty_data_root, legacy_fields, legacy_role, runnable):
    owner = Owner(Config(empty_data_root / "two roles"))
    profile = {
        "virtual_ip": "10.97.0.3/24",
        "bootstrap": ["tcp://bootstrap.example:443"],
        "credentials": "auth.toml",
        "instance_dir": "../legacy-instance",
    }
    directory = owner.config.root / ".state"
    legacy_path = directory / "easytier.toml"
    host_path = directory / "easytier-host.toml"
    join_path = directory / "easytier-join.toml"
    auth = directory / "auth.toml"
    secret = secrets.token_urlsafe()
    auth.write_text(f'network_name = "synthetic"\nnetwork_secret = "{secret}"\n')
    auth.chmod(0o600)
    try:
        with Workbench(owner, "test-token").client(headers={"Authorization": "Bearer test-token"}) as client:
            get = "/api/action/easytier_profile_get"
            save = "/api/action/easytier_profile_save"
            paths = {"host": host_path, "join": join_path}
            for role, path in paths.items():
                assert client.post(get, json={"role": role}).json() == {
                    "path": str(path), "profile": None, "command": None, "supported": True, "public_config": None,
                }

            legacy = profile | legacy_fields
            assert client.post(save, json={"profile": legacy}).status_code == 200
            previous_legacy = legacy_path.read_bytes()
            other_role = "join" if legacy_role == "host" else "host"
            assert client.post(get, json={"role": other_role}).json()["profile"] is None
            assert client.post(get, json={"role": other_role}).json()["path"] == str(paths[other_role])
            fallback = client.post(get, json={"role": legacy_role}).json()
            assert fallback["profile"] == legacy and fallback["path"] == str(legacy_path)
            if runnable:
                assert shlex.split(fallback["command"])[-1] == str(legacy_path)
            else:
                assert fallback["command"] is None and "对端节点文件" in fallback["error"]
            assert all(not path.exists() for path in paths.values())
            assert legacy_path.read_bytes() == previous_legacy

            for bad_role in ("../../auth.toml", None, ["host"]):
                assert client.post(get, json={"role": bad_role}).status_code == 400
                assert client.post(save, json={"role": bad_role, "profile": profile}).status_code == 400

            host = profile | {"instance_dir": "../host-instance", "catalog": "../catalog"}
            join = profile | {
                "virtual_ip": "10.97.0.4/24", "instance_dir": "../join-instance", "peer_file": "node.json",
            }
            for role, values in (("host", host), ("join", join)):
                response = client.post(save, json={"role": role, "profile": values})
                assert response.status_code == 200 and secret not in response.text
                result = response.json()
                assert result["profile"] == values and result["path"] == str(paths[role])
                assert shlex.split(result["command"])[-1] == str(paths[role])
                assert client.post(get, json={"role": role}).json() == result
                resolved, _ = _profile(paths[role])
                assert resolved["credentials"] == auth
                assert resolved["instance_dir"] == owner.config.root / f"{role}-instance"
                assert not resolved["instance_dir"].exists()
                assert stat.S_IMODE(paths[role].stat().st_mode) == 0o600
            assert _profile(join_path)[0]["peer_file"] == directory / "node.json"
            assert tomllib.loads(host_path.read_text()) == host
            assert tomllib.loads(join_path.read_text()) == join
            assert legacy_path.read_bytes() == previous_legacy

            for role, invalid in (
                ("host", host | {"peer_file": "node.json"}),
                ("host", host | {"package": "cn/stock/base/1d/2097/2097.parquet.json"}),
                ("join", profile | {"package": "cn/stock/base/1d/2097/2097.parquet.json"}),
            ):
                previous = paths[role].read_bytes()
                assert client.post(save, json={"role": role, "profile": invalid}).status_code == 400
                assert paths[role].read_bytes() == previous
            assert owner._engine is None and not owner.background_active
    finally:
        owner.close()


def test_refresh_public_nodes_updates_enabled_profiles_at_launch(empty_data_root, monkeypatch):
    mirror = empty_data_root / "public-catalog"
    mirror.mkdir()
    published = mirror / "easytier.json"
    first = {
        "schema_version": 1,
        "bootstrap": ["wss://relay.example", "udp://relay.example:11010"],
        "network_name": "SYNTHETIC Public Network",
    }
    relay_only = {"join_supported": False}
    published.write_text(json.dumps(first))
    monkeypatch.setenv("FQDB_DEFAULT_CATALOG_SOURCE", str(mirror / "index.json"))
    owner = Owner(Config(empty_data_root / "reader"))
    directory = owner.config.root / ".state"
    configuration = owner.config.root / "catalog" / "easytier.json"
    cache = directory / "easytier-public.json"
    manual = ["wss://RELAY.example:0443", "tcp://private-node.example:443"]
    common = {
        "virtual_ip": "10.97.0.3/24", "credentials": "auth.toml", "instance_dir": "../instance",
        "public_bootstrap": True,
    }
    profiles = {
        "host": common | {"bootstrap": manual},
        "join": common | {"bootstrap": [], "peer_file": "node.json"},
    }
    try:
        with Workbench(owner, "test-token").client(headers={"Authorization": "Bearer test-token"}) as client:
            get = "/api/action/easytier_profile_get"
            save = "/api/action/easytier_profile_save"
            refresh = "/api/action/easytier_public_refresh"
            assert client.post(get, json={"role": "host"}).json()["public_config"] is None
            assert not cache.exists()
            assert client.post(save, json={"role": "join", "profile": profiles["join"]}).status_code == 400
            assert client.post(refresh, json={"source": 42}).status_code == 400
            owner.config.update(sources=[str(empty_data_root / "untrusted-magnet-source")])
            assert client.post(refresh, json={}).json() == {"public_config": first | relay_only}
            assert json.loads(configuration.read_bytes()) == first and not cache.exists()
            for role, profile in profiles.items():
                response = client.post(save, json={"role": role, "profile": profile})
                assert response.status_code == 200, response.text
                body = response.json()
                assert body["profile"] == profile and body["public_config"] == first | relay_only
                assert client.post(get, json={"role": role}).json() == body
                assert tomllib.loads(Path(body["path"]).read_text()) == profile

            host, join = (directory / f"easytier-{role}.toml" for role in ("host", "join"))
            assert _profile(host)[0]["bootstrap"] == [*manual, "udp://relay.example:11010"]
            assert _profile(join)[0]["bootstrap"] == first["bootstrap"]

            updated = first | {"bootstrap": ["wss://new-relay.example"]}
            published.write_text(json.dumps(updated))
            assert _profile(join)[0]["bootstrap"] == first["bootstrap"]
            assert client.post(refresh, json={}).json() == {"public_config": updated | relay_only}
            assert _profile(host)[0]["bootstrap"] == [*manual, *updated["bootstrap"]]
            assert _profile(join)[0]["bootstrap"] == updated["bootstrap"]
            assert tomllib.loads(host.read_text()) == profiles["host"]
            assert tomllib.loads(join.read_text()) == profiles["join"]

            (directory / "auth.toml").write_text('network_name = "SYNTHETIC Private Network"\nnetwork_secret = "synthetic"\n')
            (directory / "auth.toml").chmod(0o600)
            core = tomllib.loads(_core_config(_profile(join)[0], "fqdbtun0"))
            assert core["network_identity"]["network_name"] == "SYNTHETIC Private Network"

            secret = secrets.token_urlsafe()
            for invalid in (
                updated | {"network_secret": secret}, updated | {"schema_version": True},
                updated | {"bootstrap": [f"tcp://name:{secret}@relay.example:443"]},
                updated | {"network_name": "line\nbreak"},
            ):
                published.write_text(json.dumps(invalid))
                failure = client.post(refresh, json={})
                assert failure.status_code == 400 and secret not in failure.text
                assert client.post(get, json={"role": "join"}).json()["public_config"] == updated | relay_only
                assert _profile(join)[0]["bootstrap"] == updated["bootstrap"]

            empty = first | {"bootstrap": []}
            published.write_text(json.dumps(empty))
            assert client.post(refresh, json={}).json() == {"public_config": empty | relay_only}
            assert json.loads(configuration.read_bytes()) == empty
            assert _profile(host)[0]["bootstrap"] == manual
            with pytest.raises(FQDBError, match="暂无公共组网入口"):
                _profile(join)
            unavailable = client.post(get, json={"role": "join"}).json()
            assert unavailable["public_config"] == empty | relay_only and unavailable["command"] is None

            cache.write_text(json.dumps(first))
            configuration.unlink()
            assert _profile(host)[0]["bootstrap"] == manual
            with pytest.raises(FQDBError, match="暂无公共组网入口"):
                _profile(join)
            unavailable = client.post(get, json={"role": "join"}).json()
            assert unavailable["profile"] == profiles["join"] and unavailable["command"] is None
            assert unavailable["public_config"] is None and "暂无公共组网入口" in unavailable["error"]
            assert owner._engine is None and not owner.background_active
    finally:
        owner.close()


def test_explicit_public_configuration_source_stays_selected(empty_data_root, monkeypatch):
    default_source = empty_data_root / "default-catalog"
    selected_source = empty_data_root / "selected-catalog"
    default_source.mkdir()
    selected_source.mkdir()
    default = {"schema_version": 1, "bootstrap": ["tcp://default.example:443"]}
    selected = {"schema_version": 1, "bootstrap": ["tcp://selected.example:443"]}
    (default_source / "easytier.json").write_text(json.dumps(default))
    published = selected_source / "easytier.json"
    published.write_text(json.dumps(selected))
    monkeypatch.setenv("FQDB_DEFAULT_CATALOG_SOURCE", str(default_source))
    owner = Owner(Config(empty_data_root / "reader"))
    try:
        def refresh(**args):
            return owner.dispatch("easytier_public_refresh", args)["public_config"]

        assert refresh(source=str(selected_source)) == selected | {"join_supported": False}
        selected["bootstrap"] = ["tcp://updated.example:443"]
        published.write_text(json.dumps(selected))
        assert refresh() == selected | {"join_supported": False}
        owner.catalogs.import_local(default_source / "easytier.json")
        assert refresh() == default | {"join_supported": False}
        assert json.loads((owner.config.root / "catalog" / "easytier.json").read_bytes()) == default
    finally:
        owner.close()


def test_standalone_public_configuration_is_validated_by_java(tmp_path):
    config = {"schema_version": 1, "bootstrap": ["tcp://local.example:443"]}
    cache = tmp_path / "easytier-public.json"
    cache.write_text(json.dumps(config))
    assert read_public_config(tmp_path) == config
    for invalid in (json.dumps(config) + " {}", '{"schema_version": 1, "bootstrap": [], "bootstrap": []}'):
        cache.write_text(invalid)
        assert read_public_config(tmp_path) is None
    source = tmp_path / "valid.json"
    cache.unlink()
    source.write_text(json.dumps(config))
    cache.symlink_to(source)
    assert read_public_config(tmp_path) is None


@pytest.mark.parametrize("network_failures", [0, 2])
def test_public_configuration_uses_github_archive_fallback(
    empty_data_root, monkeypatch, network_failures, serve_github_snapshot,
):
    public = {"schema_version": 1, "bootstrap": ["tcp://relay.example:11010"]}
    requests = serve_github_snapshot(
        monkeypatch, {"easytier.json": json.dumps(public).encode()}, raw_unavailable=True,
    )
    read_remote = MagnetCatalog._read_remote
    attempts = []

    def interrupted(source, read):
        attempts.append(source)
        if len(attempts) <= network_failures:
            raise FQDBError("GitHub archive fallback failed") from MirrorRequestError("TLS connection closed")
        return read_remote(source, read)

    monkeypatch.setattr(MagnetCatalog, "_read_remote", staticmethod(interrupted))
    monkeypatch.setenv("FQDB_DEFAULT_CATALOG_SOURCE", OFFICIAL_SOURCE)
    owner = Owner(Config(empty_data_root / "reader"))
    try:
        assert owner.dispatch("easytier_public_refresh", {}) == {"public_config": public | {"join_supported": False}}
        assert len(attempts) == network_failures + 1
        assert requests[0] == OFFICIAL_SOURCE.removesuffix("index.json") + "easytier.json"
        assert requests[1] == "https://codeload.github.com/FactorMatrix/FreeQuantDB/zip/main"
    finally:
        owner.close()


def test_gateway_manages_independent_local_networks_and_excludes_joiners(empty_data_root):
    owner = Owner(Config(empty_data_root / "managed networks"))
    directory = owner.config.root / ".state"
    secret = secrets.token_urlsafe()
    auth = directory / "auth.toml"
    auth.write_text(f'network_name = "SYNTHETIC"\nnetwork_secret = "{secret}"\n')
    auth.chmod(0o600)
    profile = {
        "virtual_ip": "10.98.0.1/24", "bootstrap": ["tcp://relay.example:443"],
        "credentials": "auth.toml", "instance_dir": "../first-instance",
    }
    try:
        with Workbench(owner, "test-token").client() as client:
            listing = "/api/action/easytier_network_list"
            get = "/api/action/easytier_network_get"
            save = "/api/action/easytier_network_save"
            assert client.post(listing, json={}).status_code == 401
            client.headers["Authorization"] = "Bearer test-token"
            joiner = profile | {"peer_file": "host.json", "auth_mode": "credential"}
            saved_join = client.post("/api/action/easytier_profile_save", json={"role": "join", "profile": joiner})
            assert saved_join.status_code == 200
            assert client.post(listing, json={}).json() == {"networks": [], "supported": True}

            first = client.post(save, json={"name": "合成组网", "profile": profile})
            assert first.status_code == 200 and secret not in first.text
            first = first.json()
            next_profile = profile | {"virtual_ip": "10.99.0.1/24", "instance_dir": "../second-instance",
                                      "auth_mode": "credential"}
            second = client.post(save, json={"name": "合成组网", "profile": next_profile})
            assert second.status_code == 200 and secret not in second.text
            second = second.json()
            assert first["id"] != second["id"] and first["path"] != second["path"]
            for item, value, auth_mode in (
                (first, profile, "shared_password"), (second, next_profile, "credential"),
            ):
                path = Path(item["path"])
                assert path == directory / f"easytier-network-{item['id']}.toml"
                assert item["profile"] == value and item["auth_mode"] == auth_mode
                assert shlex.split(item["command"])[-1] == str(path)
                assert tomllib.loads(path.read_text()) == value | {"display_name": "合成组网"}
                assert stat.S_IMODE(path.stat().st_mode) == 0o600
                assert _profile(path)[0]["auth_mode"] == auth_mode
                assert client.post(get, json={"id": item["id"]}).json() == item

            summary = client.post(listing, json={}).json()["networks"]
            assert {row["id"]: row for row in summary} == {
                item["id"]: {key: item[key] for key in ("id", "name", "auth_mode", "path", "command")}
                for item in (first, second)
            }
            first_bytes = Path(first["path"]).read_bytes()
            edit = {"id": second["id"], "name": " 合成组网 B ", "profile": next_profile}
            edited = client.post(save, json=edit).json()
            assert edited["id"] == second["id"] and edited["path"] == second["path"]
            assert edited["name"] == "合成组网 B" and edited["profile"] == next_profile
            assert Path(first["path"]).read_bytes() == first_bytes

            fake_id = "0" * 32
            (directory / f"easytier-network-{fake_id}.toml").symlink_to(first["path"])
            for invalid_id in (None, "../auth.toml", "easytier-join.toml", fake_id, "1" * 32):
                assert client.post(get, json={"id": invalid_id}).status_code == 400
                assert client.post(save, json=edit | {"id": invalid_id}).status_code == 400
            for invalid in (
                {"name": "", "profile": profile},
                {"name": "bad\nname", "profile": profile},
                {"name": "joined network", "profile": joiner},
                {"name": "bad mode", "profile": profile | {"auth_mode": "unsupported"}},
                {"name": "raw secret", "profile": profile | {"network_secret": secret}},
            ):
                rejected = client.post(save, json=invalid)
                assert rejected.status_code == 400 and secret not in rejected.text
            assert {row["id"] for row in client.post(listing, json={}).json()["networks"]} == {
                first["id"], second["id"],
            }
            assert Path(first["path"]).read_bytes() == first_bytes
            assert auth.read_text().endswith(f'network_secret = "{secret}"\n')
            assert owner._engine is None and not owner.background_active
    finally:
        owner.close()


@pytest.mark.parametrize("role", [None, "host"])
def test_gateway_lists_and_edits_legacy_host_in_place(empty_data_root, role):
    owner = Owner(Config(empty_data_root / "legacy network"))
    initial = {
        "virtual_ip": "10.98.0.1/24", "bootstrap": ["wss://relay.example"],
        "credentials": "unopened-auth.toml", "instance_dir": "../legacy-instance",
    }
    role_args = {"role": role} if role is not None else {}
    try:
        previous = owner.dispatch("easytier_profile_save", role_args | {"profile": initial})
        legacy = owner.dispatch("easytier_network_list", {})["networks"]
        assert len(legacy) == 1 and legacy[0]["id"] == "legacy" and legacy[0]["path"] == previous["path"]
        edit = initial | {"virtual_ip": "10.98.0.2/24", "auth_mode": "shared_password"}
        updated = owner.dispatch("easytier_network_save", {"id": "legacy", "name": "编辑后的旧组网", "profile": edit})
        assert updated["path"] == previous["path"] and updated["name"] == "编辑后的旧组网"
        assert owner.dispatch("easytier_network_get", {"id": "legacy"}) == updated
        assert owner.dispatch("easytier_profile_get", role_args)["profile"] == edit
        path = Path(updated["path"])
        assert list(path.parent.glob("easytier-network-*.toml")) == []
        assert _profile(path)[0]["credentials"] == path.parent / "unopened-auth.toml"
        assert owner.dispatch("easytier_profile_save", role_args | {"profile": initial})["profile"] == initial
        assert owner.dispatch("easytier_network_get", {"id": "legacy"})["name"] == "编辑后的旧组网"
    finally:
        owner.close()


def test_public_join_uses_current_catalog_configuration_without_private_inputs(empty_data_root, monkeypatch):
    mirror = empty_data_root / "public-catalog"
    mirror.mkdir()
    published = mirror / "easytier.json"
    relay = {"schema_version": 1, "bootstrap": ["tcp://relay.example:11010"], "network_name": "SYNTHETIC"}
    public_password = secrets.token_urlsafe()
    public = relay | {"network_secret": public_password, "ipv4_subnet": "10.189.0.0/16"}
    published.write_text(json.dumps(relay))
    monkeypatch.setenv("FQDB_DEFAULT_CATALOG_SOURCE", str(mirror / "index.json"))
    owner = Owner(Config(empty_data_root / "reader"))
    directory = owner.config.root / ".state"
    args = {"role": "join"}
    profile = {
        "public_network": True,
        "instance_dir": "../public-instance",
        "catalog": "../catalog-snapshot",
        "package": "zz/spot/sample/daily/2025/2025.parquet.json",
    }
    try:
        with Workbench(owner, "test-token").client(headers={"Authorization": "Bearer test-token"}) as client:
            get = "/api/action/easytier_profile_get"
            save = "/api/action/easytier_profile_save"
            refresh = "/api/action/easytier_public_refresh"
            path = Path(client.post(get, json=args).json()["path"])
            pending = client.post(save, json=args | {"profile": profile})
            assert pending.status_code == 400 and "先刷新" in pending.json()["error"] and not path.exists()
            assert not client.post(refresh, json={}).json()["public_config"]["join_supported"]
            assert client.post(save, json=args | {"profile": profile}).status_code == 400

            published.write_text(json.dumps(public))
            refreshed = client.post(refresh, json={})
            public_view = relay | {"ipv4_subnet": public["ipv4_subnet"], "join_supported": True}
            assert refreshed.status_code == 200 and refreshed.json() == {"public_config": public_view}
            assert public_password not in refreshed.text
            for forbidden in (
                {"bootstrap": []}, {"virtual_ip": "10.189.0.9/16"}, {"credentials": "auth.toml"},
                {"auth_mode": "shared_password"}, {"public_bootstrap": True}, {"peer_file": "peer.json"},
                {"public_network": False}, {"package": "../outside.parquet.json"},
            ):
                assert client.post(save, json=args | {"profile": profile | forbidden}).status_code == 400
            for invalid_role in ({}, {"role": "host"}):
                rejected = client.post(save, json=invalid_role | {"profile": profile})
                assert rejected.status_code == 400 and "只用于加入组网" in rejected.json()["error"]
            hosted = {key: value for key, value in profile.items() if key != "package"}
            rejected = client.post("/api/action/easytier_network_save", json={"name": "Synthetic", "profile": hosted})
            assert rejected.status_code == 400 and "只用于加入组网" in rejected.json()["error"]

            response = client.post(save, json=args | {"profile": profile})
            assert response.status_code == 200 and public_password not in response.text
            result = response.json()
            assert result["profile"] == profile and result["public_config"] == public_view
            assert result == client.post(get, json=args).json()
            assert shlex.split(result["command"])[-1] == str(path)
            assert tomllib.loads(path.read_text()) == profile
            effective, subnet = _profile(path)
            assert effective == profile | {
                "instance_dir": owner.config.root / "public-instance", "catalog": owner.config.root / "catalog-snapshot",
                "bootstrap": public["bootstrap"], "public_config": public,
            }
            assert subnet == IPv4Network(public["ipv4_subnet"])
            assert not client.post("/api/action/easytier_network_list", json={}).json()["networks"]

            empty = public | {"bootstrap": []}
            published.write_text(json.dumps(empty))
            assert _profile(path)[0]["bootstrap"] == public["bootstrap"]
            assert client.post(refresh, json={}).json() == {
                "public_config": public_view | {"bootstrap": [], "join_supported": False},
            }
            assert json.loads((owner.config.root / "catalog" / "easytier.json").read_bytes()) == empty
            assert tomllib.loads(path.read_text()) == profile
            disabled = client.post(get, json=args).json()
            assert disabled["profile"] == profile and disabled["command"] is None
            with pytest.raises(FQDBError, match="暂无可用的公共组网入口"):
                _profile(path)
            assert owner._engine is None and not owner.background_active
    finally:
        owner.close()


@pytest.mark.parametrize("subnet", ["8.8.0.0/16", "fd00::/24", "10.189.0.3/16", "10.189.0.0/25", "10.0.0.0/16", 1])
def test_public_network_rejects_unusable_subnets(subnet):
    record = {
        "schema_version": 1, "bootstrap": [], "network_name": "SYNTHETIC",
        "network_secret": "SYNTHETIC", "ipv4_subnet": subnet,
    }
    with pytest.raises(FQDBError, match="IPv4 子网"):
        _public_config(json.dumps(record))
