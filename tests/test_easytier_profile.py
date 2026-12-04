import json
from pathlib import Path
import shlex
import stat
import secrets
import subprocess
import sys
import tomllib

import pytest
from fastapi.testclient import TestClient

from fqdb.config import Config
from fqdb.easytier import _core_config, _node, _profile
from fqdb.easytier_worker import initialize
from fqdb.service.core import Owner
from fqdb.util import FQDBError
from fqdb.web.app import create_app


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="isolated EasyTier requires Linux")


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
        with TestClient(create_app(owner, "test-token"), base_url="http://127.0.0.1") as client:
            get = "/api/action/easytier_profile_get"
            save = "/api/action/easytier_profile_save"
            assert client.post(get, json={}).status_code == 401
            client.headers["Authorization"] = "Bearer test-token"
            blank = client.post(get, json={}).json()
            target = Path(blank["path"])
            assert blank == {"path": str(target), "command": None, "profile": None, "supported": True}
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
