import json
from pathlib import Path
import secrets
import subprocess
import sys
import tomllib

import pytest

from fqdb.config import Config
from fqdb.catalog.magnet import OFFICIAL_SOURCE
from easytier_probes import _core_config, _node
from fqdb.easytier.profile import load_profile as _profile
from fqdb.easytier.public import _public_config, read_public_config
from fqdb.easytier.worker import initialize
from workbench_http import Resident
from fqdb.util import FQDBError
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
        monkeypatch, {"easytier.json": json.dumps(public).encode()}, raw_unavailable=True, archive_failures=network_failures,
    )
    monkeypatch.setenv("FQDB_DEFAULT_CATALOG_SOURCE", OFFICIAL_SOURCE)
    from fqdb.easytier.public import refresh_public_config
    config = Config(empty_data_root / "reader").ensure()
    assert refresh_public_config(config, {}) == {"public_config": public | {"join_supported": False}}
    assert requests.count("https://codeload.github.com/FactorMatrix/FreeQuantDB/zip/main") >= network_failures + 1
    assert requests[0] == OFFICIAL_SOURCE.removesuffix("index.json") + "easytier.json"
    assert requests[1] == "https://codeload.github.com/FactorMatrix/FreeQuantDB/zip/main"



@pytest.mark.parametrize("role", [None, "host"])
def test_gateway_lists_and_edits_legacy_host_in_place(empty_data_root, role):
    owner = Resident(Config(empty_data_root / "legacy network"))
    initial = {
        "virtual_ip": "10.98.0.1/24", "bootstrap": ["wss://relay.example"],
        "credentials": "unopened-auth.toml", "instance_dir": "../legacy-instance",
    }
    role_args = {"role": role} if role is not None else {}
    try:
        previous = owner.client.call("easytier_profile_save", role_args | {"profile": initial})
        legacy = owner.client.call("easytier_network_list", {})["networks"]
        assert len(legacy) == 1 and legacy[0]["id"] == "legacy" and legacy[0]["path"] == previous["path"]
        edit = initial | {"virtual_ip": "10.98.0.2/24", "auth_mode": "shared_password"}
        updated = owner.client.call("easytier_network_save", {"id": "legacy", "name": "编辑后的旧组网", "profile": edit})
        assert updated["path"] == previous["path"] and updated["name"] == "编辑后的旧组网"
        assert owner.client.call("easytier_network_get", {"id": "legacy"}) == updated
        assert owner.client.call("easytier_profile_get", role_args)["profile"] == edit
        path = Path(updated["path"])
        assert list(path.parent.glob("easytier-network-*.toml")) == []
        assert _profile(path)[0]["credentials"] == path.parent / "unopened-auth.toml"
        assert owner.client.call("easytier_profile_save", role_args | {"profile": initial})["profile"] == initial
        assert owner.client.call("easytier_network_get", {"id": "legacy"})["name"] == "编辑后的旧组网"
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
