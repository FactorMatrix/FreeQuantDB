from base64 import b64encode
import json
from pathlib import Path
import secrets
import stat
import sys
from types import SimpleNamespace
import tomllib

import pytest

from fqdb.easytier.supervisor import _core_config, _credential_database, _require_credential_support
from fqdb.util import FQDBError


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="isolated EasyTier requires Linux")


def _auth(path, **values):
    path.write_text("".join(f"{key} = {json.dumps(value)}\n" for key, value in values.items()))
    path.chmod(0o600)
    return path


def test_shared_password_and_independent_credentials_use_native_toml(empty_data_root):
    name = "synthetic"
    password = secrets.token_urlsafe()
    credential = b64encode(secrets.token_bytes(32)).decode()
    auth = _auth(empty_data_root / "host.toml", network_name=name, network_secret=password)
    profile = {"credentials": auth, "virtual_ip": "10.88.1.1/24", "bootstrap": ["tcp://relay.example:11010"]}
    legacy = tomllib.loads(_core_config(profile, "fqdbtun0"))
    assert legacy["network_identity"] == {"network_name": name, "network_secret": password}
    assert "secure_mode" not in legacy and "credential_file" not in legacy
    assert tomllib.loads(_core_config(profile | {"auth_mode": "shared_password"}, "fqdbtun0")) == legacy

    database = empty_data_root / "credentials.json"
    host = tomllib.loads(_core_config(profile | {"auth_mode": "credential"}, "fqdbtun0", credential_file=database))
    assert host["network_identity"] == legacy["network_identity"]
    assert host["secure_mode"] == {"enabled": True}
    assert host["credential_file"] == str(database)

    guest = profile | {
        "auth_mode": "credential",
        "peer_file": empty_data_root / "node.json",
        "credentials": _auth(empty_data_root / "guest.toml", network_name=name, credential=credential),
    }
    join = tomllib.loads(_core_config(guest, "fqdbtun0"))
    assert join["network_identity"] == {"network_name": name}
    assert join["secure_mode"] == {"enabled": True, "local_private_key": credential}
    assert "credential_file" not in join
    for config in (host, join):
        assert config["listeners"] == [] and config["peer"] == legacy["peer"]
        assert config["flags"] == legacy["flags"]

    with pytest.raises(FQDBError, match="network_name and credential") as rejected:
        _core_config(guest | {"credentials": auth}, "fqdbtun0")
    assert password not in str(rejected.value)
    with pytest.raises(FQDBError, match="network_name and network_secret") as rejected:
        _core_config(profile | {"credentials": guest["credentials"]}, "fqdbtun0")
    assert credential not in str(rejected.value)
    guest["credentials"].chmod(0o644)
    with pytest.raises(FQDBError, match="private regular file"):
        _core_config(guest, "fqdbtun0")


def test_native_credential_database_is_private_and_distinct(empty_data_root):
    directory = empty_data_root / "admin-owned"
    profile = empty_data_root / "host.toml"
    instance = empty_data_root / "instance"
    path = _credential_database(profile, instance, 1000, directory=directory)
    assert path.parent == directory
    assert stat.S_IMODE(directory.stat().st_mode) == 0o700
    assert not path.exists() and not instance.exists()
    assert path == _credential_database(profile, instance, 1000, directory=directory)
    assert path != _credential_database(profile, instance, 1001, directory=directory)
    assert path != _credential_database(profile.with_name("other.toml"), instance, 1000, directory=directory)
    assert path != _credential_database(profile, instance.with_name("other"), 1000, directory=directory)

    path.write_text("{}")
    path.chmod(0o600)
    assert _credential_database(profile, instance, 1000, directory=directory) == path
    path.chmod(0o644)
    with pytest.raises(FQDBError, match="私有的常规文件"):
        _credential_database(profile, instance, 1000, directory=directory)
    path.unlink()
    unrelated = empty_data_root / "other.json"
    unrelated.write_text("keep")
    path.symlink_to(unrelated)
    with pytest.raises(FQDBError, match="私有的常规文件"):
        _credential_database(profile, instance, 1000, directory=directory)
    assert unrelated.read_text() == "keep"
    directory.chmod(0o755)
    with pytest.raises(FQDBError, match="管理员专用目录"):
        _credential_database(profile, instance, 1000, directory=directory)


@pytest.mark.parametrize(
    ("output", "accepted"),
    [
        (b"easytier-core 2.7.1-0d9c52b1-20261115\n", True),
        (b"easytier-core 2.6.4\n", False),
        (b"easytier-core 2.7.1-unknown-20261115\n", False),
        (b"easytier-core 2.8.0\n", False),
    ],
)
def test_only_the_verified_official_build_enables_credentials(monkeypatch, output, accepted):
    binary = Path("/test/easytier-core")

    def version(argv, **_options):
        assert argv == [binary, "--version"]
        return SimpleNamespace(returncode=0, stdout=output)

    monkeypatch.setattr("fqdb.easytier.supervisor.subprocess.run", version)
    if accepted:
        _require_credential_support(binary)
    else:
        with pytest.raises(FQDBError, match="官方 EasyTier v2.7.1"):
            _require_credential_support(binary)
