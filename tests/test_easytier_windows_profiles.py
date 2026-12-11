import json
import os
from pathlib import Path

import pytest

from fqdb.easytier import windows_profiles as profiles
from fqdb.config import Config
from fqdb.util import FQDBError


@pytest.fixture
def profile_files(data_root):
    config = Config(data_root).ensure()
    auth = data_root / ".state" / "synthetic-auth.toml"
    auth.write_text('network_name = "synthetic"\nnetwork_secret = "synthetic-secret"\n', encoding="utf-8")
    auth.chmod(0o600)
    peer = data_root / ".state" / "synthetic-node.json"
    peer.write_text(json.dumps({"ip": "10.77.48.6", "port": 20281}), encoding="utf-8")
    settings = {
        "name": "Synthetic network",
        "credentials": str(auth),
        "bootstrap": ["tcp://peer.example:11010", "tcp://peer.example:11010"],
        "ipv4_subnet": "10.77.48.0/24",
        "virtual_ip": "10.77.48.5/24",
        "peer_file": str(peer),
    }
    return config, settings, auth, peer


def test_windows_profiles_are_independent_and_do_not_store_credentials(profile_files):
    config, settings, auth, peer = profile_files
    public = profiles.list_profiles(config)
    assert public == [{"id": "public", "name": "FreeQuantDB 公开组网"}]
    first = profiles.save_profile(config, settings)
    second = profiles.save_profile(config, settings | {"name": "Another network"})
    assert first["id"] != second["id"]
    assert first["bootstrap"] == ["tcp://peer.example:11010"]

    def summary(profile):
        return {key: profile[key] for key in ("id", "name", "auth_mode", "ipv4_subnet")}

    assert profiles.list_profiles(config) == [public[0], summary(second), summary(first)]
    edited = profiles.save_profile(config, first | {"name": "Updated", "virtual_ip": ""})
    assert "virtual_ip" not in edited and edited["id"] == first["id"]
    assert profiles.get_profile(config, edited["id"]) == edited
    assert profiles.get_profile(config, second["id"]) == second
    assert "synthetic-secret" not in json.dumps((public, first, second, edited))
    registry = config.path.with_name("easytier-windows-profiles.json")
    assert "synthetic-secret" not in registry.read_text(encoding="utf-8")
    assert profiles.remove_profile(config, edited["id"]) == {"id": edited["id"]}
    assert profiles.list_profiles(config) == [public[0], summary(second)]
    assert auth.is_file() and peer.is_file()
    with pytest.raises(FQDBError, match="请选择已保存"):
        profiles.remove_profile(config, "public")


def test_windows_connection_loads_only_safe_fields_for_runtime(profile_files):
    config, settings, auth, _ = profile_files
    saved = profiles.save_profile(config, settings)
    assert profiles.load_profile(config, saved["id"]) == {
        "network_name": "synthetic",
        "network_secret": "synthetic-secret",
        "auth_mode": "shared_password",
        "bootstrap": ["tcp://peer.example:11010"],
        "ipv4_subnet": "10.77.48.0/24",
        "virtual_ip": "10.77.48.5/24",
        "peer_endpoint": ("10.77.48.6", 20281),
    }
    credential = profiles.save_profile(config, saved | {"auth_mode": "credential"})
    with pytest.raises(FQDBError, match="network_name 和 credential"):
        profiles.load_profile(config, credential["id"])
    auth.write_text('network_name = "synthetic"\ncredential = "synthetic-credential"\n', encoding="utf-8")
    runtime = profiles.load_profile(config, credential["id"])
    assert runtime["credential"] == "synthetic-credential"
    assert "network_secret" not in runtime


def test_connection_files_under_data_root_survive_a_root_move(profile_files):
    config, settings, auth, peer = profile_files
    saved = profiles.save_profile(config, settings)
    registry = config.path.with_name("easytier-windows-profiles.json")
    row = json.loads(registry.read_text(encoding="utf-8"))[saved["id"]]
    assert row["credentials"] == auth.relative_to(config.root).as_posix()
    assert row["peer_file"] == peer.relative_to(config.root).as_posix()

    moved = Config(config.root.rename(config.root.with_name("moved-root"))).ensure()
    assert profiles.get_profile(moved, saved["id"]) == saved | {
        "credentials": str(moved.root / row["credentials"]),
        "peer_file": str(moved.root / row["peer_file"]),
    }
    assert profiles.load_profile(moved, saved["id"])["peer_endpoint"] == ("10.77.48.6", 20281)


@pytest.mark.skipif(os.name == "nt", reason="Windows managed credentials are stored on a host-private local drive")
def test_legacy_managed_connection_auth_survives_a_root_move(profile_files):
    config, settings, _, _ = profile_files
    request = {key: value for key, value in settings.items() if key != "credentials"}
    auth_toml = 'network_name = "synthetic"\nnetwork_secret = "synthetic-import"\n'
    saved = profiles.save_profile(config, request | {"auth_toml": auth_toml})
    registry = config.path.with_name("easytier-windows-profiles.json")
    previous = json.loads(registry.read_text(encoding="utf-8"))
    previous[saved["id"]]["credentials"] = saved["credentials"]
    registry.write_text(json.dumps(previous), encoding="utf-8")

    moved = Config(config.root.rename(config.root.with_name("moved-root"))).ensure()
    credential = moved.root / Path(saved["credentials"]).relative_to(config.root)
    assert profiles.load_profile(moved, saved["id"])["network_secret"] == "synthetic-import"
    assert profiles.get_profile(moved, saved["id"])["credentials"] == str(credential)
    profiles.remove_profile(moved, saved["id"])
    assert not credential.exists()


def test_connection_registry_rejects_relative_paths_outside_root(profile_files):
    config, settings, _, _ = profile_files
    saved = profiles.save_profile(config, settings)
    registry = config.path.with_name("easytier-windows-profiles.json")
    data = json.loads(registry.read_text(encoding="utf-8"))
    data[saved["id"]]["credentials"] = "../outside.toml"
    registry.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(FQDBError, match="组网连接配置无法读取"):
        profiles.get_profile(config, saved["id"])


def test_imported_connection_auth_is_private_replaceable_and_never_returned(profile_files):
    config, settings, external, _ = profile_files
    auth_toml = 'network_name = "synthetic"\ncredential = "synthetic-member-secret"\n'
    request = {key: value for key, value in settings.items() if key != "credentials"}
    first = profiles.save_profile(config, request | {"auth_mode": "credential", "auth_toml": auth_toml})
    stored = Path(first["credentials"])
    assert stored.is_file() and stored.parent.name == first["id"]
    if os.name == "posix":
        assert stored.stat().st_mode & 0o777 == 0o600
        assert stored.parent.stat().st_mode & 0o777 == 0o700
    assert profiles.load_profile(config, first["id"])["credential"] == "synthetic-member-secret"
    assert "auth_toml" not in first
    registry = config.path.with_name("easytier-windows-profiles.json")
    visible = json.dumps((first, profiles.list_profiles(config), profiles.get_profile(config, first["id"])))
    assert "synthetic-member-secret" not in visible + registry.read_text(encoding="utf-8")

    updated = profiles.save_profile(config, request | {
        "id": first["id"], "auth_mode": "credential", "auth_toml": auth_toml.replace("member-secret", "rotated-secret"),
    })
    assert first["id"] == updated["id"] and not stored.exists()
    assert profiles.load_profile(config, updated["id"])["credential"] == "synthetic-rotated-secret"
    assert profiles.remove_profile(config, updated["id"]) == {"id": updated["id"]}
    assert not Path(updated["credentials"]).exists() and external.is_file()


@pytest.mark.skipif(os.name != "posix" or os.geteuid() == 0, reason="requires non-root POSIX permissions")
def test_connection_import_preserves_previous_auth_after_failed_registry_write(profile_files):
    config, settings, _, _ = profile_files
    request = {key: value for key, value in settings.items() if key != "credentials"}
    auth_toml = 'network_name = "synthetic"\nnetwork_secret = "synthetic-import"\n'
    original = profiles.save_profile(config, request | {"auth_toml": auth_toml})
    stored = Path(original["credentials"])
    registry_dir = config.path.parent
    mode = registry_dir.stat().st_mode
    try:
        registry_dir.chmod(0o500)
        with pytest.raises(FQDBError, match="无法访问本机组网连接配置"):
            profiles.save_profile(config, request | {"id": original["id"], "auth_toml": auth_toml + "\n"})
    finally:
        registry_dir.chmod(mode)
    assert profiles.get_profile(config, original["id"]) == original
    assert list(stored.parent.glob("*.toml")) == [stored]
    assert profiles.load_profile(config, original["id"])["network_secret"] == "synthetic-import"


def test_connection_import_rejects_mixed_invalid_or_oversized_auth(profile_files):
    config, settings, _, _ = profile_files
    request = {key: value for key, value in settings.items() if key != "credentials"}
    valid = 'network_name = "synthetic"\nnetwork_secret = "synthetic-import"\n'
    with pytest.raises(FQDBError, match="上传认证文件"):
        profiles.save_profile(config, settings | {"auth_toml": valid})
    for auth_toml in ("", "界" * 25000, valid + 'credential = "synthetic-extra"\n', 'network_name = "synthetic-import'):
        with pytest.raises(FQDBError) as raised:
            profiles.save_profile(config, request | {"auth_toml": auth_toml})
        assert "synthetic-import" not in str(raised.value)
    assert [row["id"] for row in profiles.list_profiles(config)] == ["public"]


def test_windows_connection_rejects_invalid_network_local_paths_and_seed_node(profile_files):
    config, settings, auth, peer = profile_files
    cases = (
        {"virtual_ip": "10.78.48.5/24"},
        {"virtual_ip": "10.77.48.0/24"},
        {"ipv4_subnet": "10.0.2.0/24"},
        {"credentials": "../synthetic-auth.toml"},
        {"credentials": r"\\bootstrap.invalid\share\input.toml"},
        {"bootstrap": ["https://peer.example/?secret=synthetic"]},
        {"peer_file": str(auth)},
        {"network_secret": "synthetic-secret"},
    )
    for overrides in cases:
        with pytest.raises(FQDBError):
            profiles.save_profile(config, settings | overrides)
    saved = profiles.save_profile(config, settings)
    for invalid_node in (
        {"ip": "10.77.48.5", "port": 20281},
        {"ip": "10.78.48.6", "port": 20281},
        {"ip": "10.77.48.6", "port": True},
        {"ip": "10.77.48.6", "port": 20281, "credential": "synthetic-secret"},
    ):
        peer.write_text(json.dumps(invalid_node), encoding="utf-8")
        with pytest.raises(FQDBError, match="组网节点文件") as raised:
            profiles.load_profile(config, saved["id"])
        assert "synthetic-secret" not in str(raised.value)


@pytest.mark.skipif(os.name == "nt", reason="Creating a Windows symlink requires a special user privilege")
def test_windows_connection_registry_and_credential_do_not_follow_symlinks(profile_files):
    config, settings, auth, _ = profile_files
    link = auth.with_name("synthetic-auth-link.toml")
    link.symlink_to(auth)
    saved = profiles.save_profile(config, settings | {"credentials": str(link)})
    with pytest.raises(FQDBError, match="无法读取本机凭据"):
        profiles.load_profile(config, saved["id"])
    registry = config.path.with_name("easytier-windows-profiles.json")
    moved = registry.with_name("synthetic-moved-profiles.json")
    registry.rename(moved)
    registry.symlink_to(moved)
    with pytest.raises(FQDBError, match="组网连接配置无法读取"):
        profiles.list_profiles(config)
