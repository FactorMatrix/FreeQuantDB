import asyncio
import json
import shlex
import sys
from ipaddress import IPv4Address, IPv4Network
import struct
import threading
from types import SimpleNamespace
import tomllib

import pytest

from fqdb.easytier import windows
from fqdb.config import Config
from fqdb.backend.services.core import Owner
from fqdb.util import FQDBError


def test_generated_windows_network_runs_without_tun_and_binds_only_loopback():
    profile = {
        "network_name": "SYNTHETIC-public",
        "network_secret": "SYNTHETIC",
        "bootstrap": ["tcp://bootstrap.example.invalid:11010"],
    }
    subnet = IPv4Network("10.189.0.0/16")
    config = tomllib.loads(windows._core_config(profile, subnet, "SYNTHETIC-join", 30454))
    assert config["dhcp"] == str(subnet)
    assert config["socks5_proxy"] == "socks5://127.0.0.1:30454"
    assert config["listeners"] == []
    assert config["flags"]["no_tun"] is True
    assert config["flags"]["enable_exit_node"] is False
    assert config["flags"]["relay_network_whitelist"] == ""
    chains = config["acl"]["acl_v1"]["chains"]
    assert [chain["default_action"] for chain in chains] == [2, 2, 2]
    assert "rules" not in chains[0] and "rules" not in chains[2]
    assert chains[1]["rules"][0]["stateful"] is True
    peer = {"hostname": "SYNTHETIC-join", "ipv4": "10.189.0.2/16", "path_len": 0}
    assert windows._local_address([peer], "SYNTHETIC-join", subnet) == IPv4Address("10.189.0.2")
    assert windows._local_address([peer], "different-host", subnet) is None
    assert windows._local_address([peer | {"ipv4": "10.190.0.2/16"}], "SYNTHETIC-join", subnet) is None


def test_enable_and_disable_drive_opt_in_and_hide_stopped_routes(monkeypatch):
    monkeypatch.setattr(windows, "sys", SimpleNamespace(platform="win32"))
    cfg = {}
    service = windows.WindowsPublicEasyTier(cfg)
    assert service.status()["supported"] and not service.status()["enabled"]
    monkeypatch.setattr(service, "_worker", lambda stop, *_: stop.wait(2))
    assert service.set_enabled(True)["starting"]
    assert cfg["easytier_public_enabled"] is True
    stop = service.stop
    service._update(stop, connected=True, forwards=(("127.0.0.1", 30454),))
    assert service.status()["peers"] == 1
    assert not service.set_enabled(False)["enabled"]
    assert cfg["easytier_public_enabled"] is False
    service._update(stop, connected=True, forwards=(("127.0.0.1", 30454),))
    assert not service.endpoints()
    service.close()


def test_switch_discards_old_routes_and_starts_only_latest_profile_after_stop(monkeypatch):
    monkeypatch.setattr(windows, "sys", SimpleNamespace(platform="win32"))
    cfg = {}
    service = windows.WindowsPublicEasyTier(cfg)
    started = []
    first_ready, first_drained, second_ready = (threading.Event() for _ in range(3))

    def load_profile(config, identity):
        if identity == "c" * 32:
            raise FQDBError("Missing local credentials")
        return {"network_name": identity}

    def core(stop, identity, profile):
        started.append(identity)
        if identity == "public":
            service._update(stop, connected=True, network_name="old", virtual_ip="10.2.0.2",
                            forwards=(("127.0.0.1", 31001),), seed_nodes=({"ip": "10.2.0.3"},))
            first_ready.set()
            assert stop.wait(3)
            assert first_drained.wait(3)
            service._update(stop, connected=True, network_name="old retry")
        else:
            assert profile == {"network_name": identity}
            service._update(stop, connected=True, network_name="new", virtual_ip="10.4.0.2")
            second_ready.set()
            stop.wait(3)

    monkeypatch.setattr(windows, "load_profile", load_profile)
    monkeypatch.setattr(service, "_worker", core)
    try:
        service.set_enabled(True)
        assert first_ready.wait(3)
        assert service.status()["updated_at"]
        assert service.status()["peers"] == 1
        with pytest.raises(FQDBError, match="Missing local credentials"):
            service.set_enabled(True, "c" * 32)
        assert service.status()["profile_id"] == "public" and service.status()["peers"] == 1
        service.set_enabled(True, "a" * 32)
        switched = service.set_enabled(True, "b" * 32)
        assert switched["starting"] and switched["profile_id"] == "b" * 32
        assert switched["network_name"] is switched["virtual_ip"] is switched["updated_at"] is None
        assert not switched["seed_nodes"] and not service.endpoints()
        assert started == ["public"]
        assert cfg == {"easytier_public_enabled": True, "easytier_profile_id": "b" * 32}
        first_drained.set()
        assert second_ready.wait(3)
        assert started == ["public", "b" * 32]
        assert service.status()["network_name"] == "new"
        assert service.set_enabled(False)["profile_id"] == "b" * 32
        assert service.set_enabled(False, "public")["profile_id"] == "public"
    finally:
        first_drained.set()
        service.close()


def test_credential_core_uses_private_key_and_static_address_in_no_tun_mode():
    profile = {
        "network_name": "SYNTHETIC-private",
        "credential": "SYNTHETIC-key",
        "auth_mode": "credential",
        "virtual_ip": "10.189.0.2/24",
        "bootstrap": ["tcp://bootstrap.example.invalid:11010"],
    }
    config = tomllib.loads(windows._core_config(profile, IPv4Network("10.189.0.0/24"), "SYNTHETIC-join", 30454))
    assert config["ipv4"] == profile["virtual_ip"] and config["dhcp"] is False
    assert config["network_identity"] == {"network_name": profile["network_name"]}
    assert config["secure_mode"] == {"enabled": True, "local_private_key": profile["credential"]}
    assert config["flags"]["no_tun"] and config["listeners"] == []


def test_seed_route_telemetry_only_uses_selected_routed_peers():
    subnet = IPv4Network("10.189.0.0/24")
    local = IPv4Address("10.189.0.2")
    routes = [
        {"ipv4": "10.189.0.3/24", "hostname": "fqdb-bt-v1-31000", "path_len": 1, "next_hop_lat": 14.25},
        {"ipv4": "10.189.0.4/24", "hostname": "fqdb-bt-v1-32000", "path_len": 2, "next_hop_lat": 16.5},
        {"ipv4": "10.189.0.5/24", "hostname": "other", "path_len": 3},
        {"ipv4": "10.189.0.5/16", "hostname": "fqdb-bt-v1-33000", "path_len": 1},
        {"ipv4": "10.189.0.2/24", "hostname": "SYNTHETIC-join", "path_len": 0},
    ]
    assert windows._seed_nodes(routes, subnet, local, "SYNTHETIC-join", None) == (
        {"ip": "10.189.0.3", "port": 31000, "hops": 1, "latency_ms": 14.25},
        {"ip": "10.189.0.4", "port": 32000, "hops": 2, "latency_ms": None},
    )
    assert windows._seed_nodes(routes, subnet, local, "SYNTHETIC-join", ("10.189.0.5", 34000)) == (
        {"ip": "10.189.0.5", "port": 34000, "hops": 3, "latency_ms": None},
    )
    assert not windows._seed_nodes(routes, subnet, local, "SYNTHETIC-join", ("10.189.0.6", 34000))


@pytest.mark.skipif(sys.platform != "linux", reason="uses a synthetic Linux runtime executable")
def test_java_process_routes_and_drain_on_peer_loss(tmp_path):
    async def run():
        service = windows.WindowsPublicEasyTier({})
        local = {"ipv4": "10.189.0.2/24", "hostname": "SYNTHETIC-join", "path_len": 0}
        remote = {"ipv4": "10.189.0.3/24", "hostname": "fqdb-bt-v1-43021", "path_len": 1}
        routes = tmp_path / "routes.json"
        routes.write_text(json.dumps([local]))
        core = tmp_path / "SYNTHETIC easytier-core"
        core.write_text("#!/bin/sh\nexec sleep 90\n")
        cli = tmp_path / "SYNTHETIC easytier-cli"
        cli.write_text(f"#!/bin/sh\nexec cat {shlex.quote(str(routes))}\n")
        core.chmod(0o700)
        cli.chmod(0o700)
        config = tmp_path / "runtime.toml"
        config.write_text('instance_name = "SYNTHETIC"')
        _, rpc = windows._private_ports()

        requests = []

        async def proxy(reader, writer):
            try:
                assert await reader.readexactly(3) == b"\x05\x01\x00"
                writer.write(b"\x05\x00")
                await writer.drain()
                request = await reader.readexactly(10)
                requests.append(request)
                writer.write(b"\x05\x00\x00\x01" + b"\x00" * 6)
                await writer.drain()
                writer.write(await reader.readexactly(10))
                await writer.drain()
                await reader.read()
            except asyncio.IncompleteReadError:
                pass
            finally:
                writer.close()

        async def until(predicate):
            for _ in range(75):
                observed = service.status()
                if predicate(observed):
                    return observed
                await asyncio.sleep(0.1)
            raise AssertionError(service.status())

        server = await asyncio.start_server(proxy, "127.0.0.1", 0)
        async with server:
            proxy_port = server.sockets[0].getsockname()[1]
            subnet = IPv4Network("10.189.0.0/24")
            with windows._run_core(core, config, rpc, subnet) as process:
                task = asyncio.create_task(service._discover(
                    service.stop, process, cli, rpc, proxy_port, local["hostname"], subnet, None,
                ))
                try:
                    before = await until(lambda state: state["waiting"])
                    routes.write_text(json.dumps([local, remote]))
                    joined = await until(lambda state: state["connected"])
                    ((host, port),) = service.endpoints()
                    assert host == "127.0.0.1"
                    reader, writer = await asyncio.open_connection(host, port)
                    try:
                        writer.write(b"BitTorrent")
                        await writer.drain()
                        assert await reader.readexactly(10) == b"BitTorrent"
                        assert requests == [b"\x05\x01\x00\x01" + IPv4Address("10.189.0.3").packed + struct.pack("!H", 43021)]
                        routes.write_text(json.dumps([local]))
                        after = await until(lambda state: state["waiting"])
                        assert await reader.read() == b""
                        assert not service.endpoints()
                    finally:
                        writer.close()
                    assert all(state["virtual_ip"] == "10.189.0.2" and state["updated_at"] for state in (before, joined, after))
                    assert not before["seed_nodes"] and not after["seed_nodes"]
                    assert joined["seed_nodes"][0]["port"] == 43021
                finally:
                    service.stop.set()
                    await task
            assert process.poll() is not None

    asyncio.run(asyncio.wait_for(run(), timeout=25))


def test_generic_settings_cannot_persist_a_public_easytier_opt_in(data_root):
    owner = Owner(Config(data_root))
    try:
        with pytest.raises(FQDBError, match="local gateway EasyTier"):
            owner.dispatch("settings", {"easytier_public_enabled": True})
        assert owner.config.read()["easytier_public_enabled"] is False
    finally:
        owner.close()
