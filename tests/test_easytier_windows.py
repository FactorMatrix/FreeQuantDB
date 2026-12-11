import asyncio
import json
import os
from pathlib import Path
import shlex
import sys
from ipaddress import IPv4Address, IPv4Network
import struct
import time
import tomllib

import pytest

from fqdb.easytier import windows
import easytier_probes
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
    config = tomllib.loads(easytier_probes._client_config(profile, subnet, "SYNTHETIC-join", 30454))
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


@pytest.fixture
def synthetic_client(data_root, tmp_path, monkeypatch):
    if sys.platform != "linux":
        pytest.skip("Uses synthetic Linux EasyTier executables")
    from fqdb.backend import spring

    scripts = tmp_path / "tools"
    scripts.mkdir()
    events = tmp_path / "events"
    events.touch()
    gate = tmp_path / "drain"
    for name in ("easytier-cli", "easytier-core"):
        script = scripts / name
        script.write_text(
            "#!" + sys.executable + "\nimport sys, time, tomllib, signal\nfrom pathlib import Path\n"
            + f"if '--version' in sys.argv: print('{name} 2.7.1-0d9c52b1-20261115'); sys.exit()\n"
            + ("print('[]')\n" if name.endswith("cli") else
               "cfg=tomllib.loads(Path(sys.argv[sys.argv.index('-c')+1]).read_text())\n"
               + f"with Path({str(events)!r}).open('a') as f: print(cfg['network_identity']['network_name'], file=f)\n"
               + "def stop(*_):\n"
               + f" while Path({str(gate)!r}).exists(): time.sleep(.02)\n"
               + " sys.exit()\nsignal.signal(signal.SIGTERM, stop)\nwhile True: time.sleep(.1)\n")
        )
        script.chmod(0o700)
    monkeypatch.setenv("PATH", str(scripts) + os.pathsep + os.environ["PATH"])
    isolated = spring.CoreProcess()
    monkeypatch.setattr(spring, "core", isolated)
    config = Config(data_root)
    (data_root / "catalog/easytier.json").write_text(json.dumps({
        "schema_version": 1, "network_name": "old", "network_secret": "synthetic-only",
        "bootstrap": ["tcp://relay.example:443"], "ipv4_subnet": "10.70.0.0/24",
    }))
    client = windows.WindowsPublicEasyTier(config)
    try:
        yield config, client, events, gate
    finally:
        gate.unlink(missing_ok=True)
        client.close()
        isolated.close()


def test_enable_and_disable_drive_opt_in_and_hide_stopped_routes(synthetic_client):
    from gateway_helpers import wait_for

    config, client, events, _ = synthetic_client
    assert client.status()["supported"] and not client.status()["enabled"]
    assert client.set_enabled(True)["starting"]
    wait_for(lambda: events.read_text().splitlines() == ["old"])
    assert config.read()["easytier_public_enabled"] is True
    assert not client.set_enabled(False)["enabled"]
    assert config.read()["easytier_public_enabled"] is False
    assert not client.endpoints() and not client.status()["starting"]


def test_switch_discards_old_routes_and_starts_only_latest_profile_after_stop(synthetic_client):
    from gateway_helpers import wait_for
    from fqdb.easytier.windows_profiles import save_profile

    config, service, events, gate = synthetic_client
    def custom(name):
        return save_profile(config, {"name": name, "ipv4_subnet": "10.70.0.0/24",
                                     "bootstrap": ["tcp://relay.example:443"],
                                     "auth_toml": f'network_name = "{name}"\nnetwork_secret = "synthetic"\n'})["id"]

    first, second = custom("first"), custom("new")
    service.set_enabled(True)
    wait_for(lambda: events.read_text().splitlines() == ["old"])
    with pytest.raises(FQDBError):
        service.set_enabled(True, "c" * 32)
    assert service.status()["profile_id"] == "public"
    gate.touch()
    service.set_enabled(True, first)
    switched = service.set_enabled(True, second)
    assert switched["starting"] and switched["profile_id"] == second
    assert switched["network_name"] is switched["virtual_ip"] is switched["updated_at"] is None
    assert not switched["seed_nodes"] and not service.endpoints()
    assert events.read_text().splitlines() == ["old"]
    gate.unlink()
    wait_for(lambda: events.read_text().splitlines() == ["old", "new"])
    assert service.status()["network_name"] == "new"
    assert service.set_enabled(False)["profile_id"] == second
    assert service.set_enabled(False, "public")["profile_id"] == "public"


def test_credential_core_uses_private_key_and_static_address_in_no_tun_mode():
    profile = {
        "network_name": "SYNTHETIC-private",
        "credential": "SYNTHETIC-key",
        "auth_mode": "credential",
        "virtual_ip": "10.189.0.2/24",
        "bootstrap": ["tcp://bootstrap.example.invalid:11010"],
    }
    config = tomllib.loads(easytier_probes._client_config(profile, IPv4Network("10.189.0.0/24"), "SYNTHETIC-join", 30454))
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
    assert easytier_probes._seed_nodes(routes, subnet, local, "SYNTHETIC-join", None) == (
        {"ip": "10.189.0.3", "port": 31000, "hops": 1, "latency_ms": 14.25},
        {"ip": "10.189.0.4", "port": 32000, "hops": 2, "latency_ms": None},
    )
    assert easytier_probes._seed_nodes(routes, subnet, local, "SYNTHETIC-join", ("10.189.0.5", 34000)) == (
        {"ip": "10.189.0.5", "port": 34000, "hops": 3, "latency_ms": None},
    )
    assert not easytier_probes._seed_nodes(routes, subnet, local, "SYNTHETIC-join", ("10.189.0.6", 34000))


@pytest.mark.skipif(sys.platform != "linux", reason="uses a synthetic Linux runtime executable")
def test_java_process_routes_and_drain_on_peer_loss(tmp_path):
    async def run():
        from fqdb.backend.spring import manage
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
        _, rpc = easytier_probes._private_ports()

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
                observed = manage("easytier.client_routes_get", {"id": discovery})
                if predicate(observed):
                    return observed
                await asyncio.sleep(0.1)
            raise AssertionError(observed)

        server = await asyncio.start_server(proxy, "127.0.0.1", 0)
        async with server:
            proxy_port = server.sockets[0].getsockname()[1]
            subnet = IPv4Network("10.189.0.0/24")
            with easytier_probes._run_core(core, config, rpc, subnet) as process:
                discovery = manage("easytier.client_routes_start", {
                    "core": process.identity, "cli": str(cli), "rpc": rpc, "proxy": proxy_port,
                    "hostname": local["hostname"], "subnet": str(subnet),
                })
                try:
                    before = await until(lambda state: state.get("waiting"))
                    routes.write_text(json.dumps([local, remote]))
                    joined = await until(lambda state: state.get("connected"))
                    ((host, port),) = joined["forwards"]
                    assert host == "127.0.0.1"
                    reader, writer = await asyncio.open_connection(host, port)
                    try:
                        writer.write(b"BitTorrent")
                        await writer.drain()
                        assert await reader.readexactly(10) == b"BitTorrent"
                        assert requests == [b"\x05\x01\x00\x01" + IPv4Address("10.189.0.3").packed + struct.pack("!H", 43021)]
                        routes.write_text(json.dumps([local]))
                        after = await until(lambda state: state.get("waiting"))
                        assert await reader.read() == b""
                        assert not after.get("forwards")
                    finally:
                        writer.close()
                    assert all(state["virtual_ip"] == "10.189.0.2" and state["observed_at"] for state in (before, joined, after))
                    assert not before.get("seed_nodes") and not after.get("seed_nodes")
                    assert joined["seed_nodes"][0]["port"] == 43021
                finally:
                    manage("easytier.client_routes_stop", {"id": discovery})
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
