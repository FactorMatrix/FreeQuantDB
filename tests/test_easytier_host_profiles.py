import json
import os
from pathlib import Path
import stat
import sys
import tomllib
from types import SimpleNamespace

import pytest

from fqdb import easytier_profile as profiles
from fqdb.config import Config
from fqdb.util import FQDBError


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Managed seed instances require Linux")


@pytest.fixture
def host_config(data_root):
    return Config(data_root).ensure(), {
        "name": "Synthetic seed node",
        "profile": {
            "virtual_ip": "10.79.73.4/24",
            "bootstrap": ["tcp://bootstrap.example:11010"],
            "instance_dir": "../synthetic-instance",
        },
    }


def test_generated_host_auth_is_stored_separately_for_each_network(host_config):
    config, args = host_config
    shared = profiles.save_gateway_network(config, args | {
        "auth": {"network_name": 'Synthetic "quoted" network', "network_secret": "synthetic-shared-secret"},
    })
    independent = profiles.save_gateway_network(config, args | {
        "name": "Synthetic per-device seed node",
        "profile": args["profile"] | {"auth_mode": "credential"},
        "auth": {"network_name": "synthetic-instance"},
    })
    assert shared["id"] != independent["id"]
    secrets = []
    for saved in (shared, independent):
        path = Path(saved["path"])
        profile, _ = profiles.load_profile(path)
        auth_path = path.parent / saved["profile"]["credentials"]
        assert profile["credentials"] == auth_path
        assert auth_path.name == f"easytier-auth-{saved['id']}.toml"
        assert stat.S_IMODE(auth_path.stat().st_mode) == 0o600
        auth = tomllib.loads(auth_path.read_text(encoding="utf-8"))
        secrets.append(auth["network_secret"])
        assert auth["network_secret"] not in path.read_text(encoding="utf-8")
        assert auth["network_secret"] not in json.dumps(saved)
        result = profiles.gateway_network(config, {"id": saved["id"]})
        assert result["profile"]["credentials"] == auth_path.name
        assert auth["network_secret"] not in json.dumps(result)
    assert secrets[0] == "synthetic-shared-secret" and len(secrets[1]) >= 40
    listed = profiles.gateway_networks(config, {})["networks"]
    assert {row["id"] for row in listed} == {shared["id"], independent["id"]}
    assert all(secret not in json.dumps(listed) for secret in secrets)


def test_host_auth_validation_and_failed_profile_save_leave_no_private_files(host_config, monkeypatch):
    config, args = host_config
    auth = {"network_name": "synthetic-instance", "network_secret": "synthetic-secret"}
    with pytest.raises(FQDBError):
        profiles.save_gateway_network(config, args | {"auth": auth | {"network_name": "invalid\nname"}})
    with pytest.raises(FQDBError):
        profiles.save_gateway_network(config, args | {
            "auth": auth,
            "profile": args["profile"] | {"credentials": "synthetic-existing.toml"},
        })
    with pytest.raises(FQDBError):
        profiles.save_gateway_network(config, args | {
            "auth": auth,
            "profile": args["profile"] | {"virtual_ip": "invalid"},
        })

    def fail_write(*_, **__):
        raise OSError("Synthetic write failure")

    monkeypatch.setattr(profiles, "_write_managed_profile", fail_write)
    with pytest.raises(OSError, match="Synthetic write failure"):
        profiles.save_gateway_network(config, args | {"auth": auth})
    assert not list(config.path.parent.glob("easytier-auth-*.toml"))
    assert not list(config.path.parent.glob("easytier-network-*.toml"))


def test_native_host_uses_current_root_and_keeps_runtime_assets_private(host_config):
    config, args = host_config
    args["profile"].pop("instance_dir")
    saved = profiles.save_gateway_network(config, args | {"auth": {"network_name": "Synthetic native"}})
    assert saved["native"] and saved["command"] is None
    assert "instance_dir" not in saved["profile"]
    assert profiles.gateway_networks(config, {})["networks"][0]["native"] is True
    runtime = profiles.load_native_host(config, saved["id"])
    assert runtime["instance_dir"] == config.root
    assert runtime["network_name"] == "Synthetic native"
    assert runtime["virtual_ip"] == "10.79.73.4/24" and runtime["ipv4_subnet"] == "10.79.73.0/24"
    assert len(runtime["network_secret"]) >= 40
    directory = profiles.native_host_directory(config, saved["id"])
    assert directory.is_dir() and stat.S_IMODE(directory.stat().st_mode) == 0o700
    directory.chmod(0o755)
    with pytest.raises(FQDBError, match="当前用户私有目录"):
        profiles.native_host_directory(config, saved["id"])


def test_windows_named_host_keeps_auth_outside_data_root(host_config, monkeypatch):
    config, args = host_config
    args["profile"].pop("instance_dir")
    monkeypatch.setattr(profiles, "sys", SimpleNamespace(platform="win32"))
    monkeypatch.setattr(profiles, "os", SimpleNamespace(name="nt", path=os.path))
    private = config.root.with_name(f"{config.root.name}-synthetic-appdata")

    def private_directory(_, identity):
        directory = private / identity
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        return directory

    monkeypatch.setattr(profiles, "native_host_directory", private_directory)
    try:
        result = profiles.save_gateway_network(config, args | {"auth": {"network_name": "Synthetic Windows"}})
        assert result["native"] and result["supported"] and result["command"] is None
        credential = Path(result["profile"]["credentials"])
        assert credential.parent == private / result["id"]
        assert not list(config.path.parent.glob("easytier-auth-*.toml"))
        assert profiles.gateway_network(config, {"id": result["id"]}) == result
        assert profiles.load_native_host(config, result["id"])["network_name"] == "Synthetic Windows"
    finally:
        if private.exists():
            import shutil

            shutil.rmtree(private)
