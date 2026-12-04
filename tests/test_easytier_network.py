from contextlib import ExitStack
import json
import os
import sys
from unittest.mock import Mock

import pytest

from fqdb import easytier_network as network
from fqdb.easytier_reaper import _remove_directory
from fqdb.util import FQDBError


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="isolated EasyTier requires Linux")


@pytest.fixture
def nat(monkeypatch):
    net = network._IsolatedNetwork("test-namespace", "10.70.32.2")
    net.nat = Mock()
    net.nat.poll.return_value = None
    net._nft = Mock()
    return net


def _kernel(monkeypatch, endpoint, ports, *, owner=97, tun="10.70.32.2", policy="drop"):
    def command(argv):
        if "address" in argv:
            return json.dumps([{"addr_info": [{"local": tun}]}])
        if "ss" in argv:
            return f'LISTEN 0 5 {endpoint} 0.0.0.0:* users:(("python",pid={owner},fd=4))'
        assert argv[-4:] == ["list", "table", "inet", network._TABLE]
        return json.dumps(
            {
                "nftables": [
                    {"set": {"name": "bt", "elem": ports}},
                    *({"chain": {"hook": name, "policy": policy}} for name in ("input", "forward", "output")),
                ]
            }
        )

    monkeypatch.setattr(network, "_command", command)


def test_only_verified_listener_replaces_old_element_in_one_transaction(monkeypatch, nat):
    port = 35171
    _kernel(monkeypatch, f"{nat.ip}%{nat.interface}:{port}", [port])
    nat.allow_port(port, owner_pid=97)
    nat._nft.assert_called_once_with(
        "flush set inet fqdb_easytier bt\nadd element inet fqdb_easytier bt { 35171 }\n"
    )


@pytest.mark.parametrize(
    "endpoint,owner,tun,ports,policy",
    [
        ("0.0.0.0:35171", 97, "10.70.32.2", [35171], "drop"),
        ("10.70.32.2:35171", 98, "10.70.32.2", [35171], "drop"),
        ("10.70.32.2:35171", 97, "10.70.32.1", [35171], "drop"),
        ("10.70.32.2:35171", 97, "10.70.32.2", [35171, 35172], "drop"),
        ("10.70.32.2:35171", 97, "10.70.32.2", [35171], "accept"),
    ],
)
def test_missing_bind_wrong_owner_or_incorrect_firewall_revokes_old_access(
    monkeypatch, nat, endpoint, owner, tun, ports, policy
):
    _kernel(monkeypatch, endpoint, ports, owner=owner, tun=tun, policy=policy)
    with pytest.raises(FQDBError):
        nat.allow_port(35171, owner_pid=97)
    assert nat._nft.call_args.args == (
        "flush set inet fqdb_easytier bt\nflush set inet fqdb_easytier peer\n",
    )


def test_unrecoverable_firewall_error_disconnects_nat(nat):
    nat._nft.side_effect = FQDBError("netlink failed")
    with pytest.raises(FQDBError):
        nat.revoke()
    nat.nat.terminate.assert_called_once()
    nat.nat.wait.assert_called_once()


def test_outbound_peer_port_is_an_independent_atomic_replacement(nat):
    nat.allow_peer("10.70.32.3", 35172)
    nat._nft.assert_called_once_with(
        "flush set inet fqdb_easytier peer\nadd element inet fqdb_easytier peer { 10.70.32.3 . 35172 }\n"
    )


@pytest.mark.parametrize("bad_socket", ["0.0.0.0:15888", "[::]:15888", "10.70.32.2:15888"])
def test_rpc_rejects_any_additional_non_loopback_listener(monkeypatch, nat, bad_socket):
    local = 'LISTEN 0 5 127.0.0.1%lo:15888 0.0.0.0:* users:(("easytier-core",pid=97,fd=4))'
    monkeypatch.setattr(network, "_command", lambda argv: local)
    nat.check_rpc(15888, 97)
    monkeypatch.setattr(
        network, "_command", lambda argv: local + "\n" + local.replace("127.0.0.1%lo:15888", bad_socket)
    )
    with pytest.raises(FQDBError):
        nat.check_rpc(15888, 97)


def test_slirp_sandbox_is_launched_from_a_recursively_private_mount_namespace(monkeypatch, nat):
    launched = []

    def start(argv, *, pass_fds, **kwargs):
        launched.extend(argv)
        ready, _exit = pass_fds
        os.write(ready, b"1")
        proc = Mock()
        proc.poll.return_value = None
        return proc

    monkeypatch.setattr(network.subprocess, "Popen", start)
    with ExitStack() as stack:
        network._start_nat(nat, stack)
    assert launched[:6] == ["unshare", "--mount", "--propagation", "private", "--", "slirp4netns"]
    assert "--enable-sandbox" in launched and "--enable-seccomp" in launched


def test_reaper_preserves_replacement_directory_and_external_file_targets(tmp_path):
    runtime = tmp_path / "fqdb-et-test"
    runtime.mkdir()
    original = tmp_path / "original"
    external = tmp_path / "credentials"
    external.write_text("private input")
    fd = os.open(runtime, os.O_RDONLY | os.O_DIRECTORY)
    try:
        runtime.rename(original)
        runtime.mkdir()
        replacement = runtime / "node.json"
        replacement.write_text("other instance")
        _remove_directory(runtime, fd)
        assert replacement.read_text() == "other instance"
        (original / "core.toml").symlink_to(external)
        _remove_directory(original, fd)
        assert not original.exists() and external.read_text() == "private input"
    finally:
        os.close(fd)
