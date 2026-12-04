import json
import secrets
import subprocess
import sys
import tomllib

import pytest

from fqdb.easytier import _core_config, _node, _profile
from fqdb.easytier_worker import initialize
from fqdb.util import FQDBError


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="isolated EasyTier requires Linux")


def test_private_profile_and_port_only_peer(empty_data_root):
    directory = empty_data_root
    auth = directory / "auth.toml"
    secret = secrets.token_urlsafe()
    auth.write_text(f'network_name = "fqdb-test"\nnetwork_secret = "{secret}"\n')
    auth.chmod(0o600)
    path = directory / "profile.toml"
    path.write_text(
        'virtual_ip = "10.88.1.1/24"\nbootstrap = ["tcp://bootstrap.example:443"]\n'
        'credentials = "auth.toml"\ninstance_dir = "instance"\npeer_file = "peer.json"\n'
    )
    profile, ip = _profile(path)
    core = tomllib.loads(_core_config(profile, "fqdbtun0"))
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
