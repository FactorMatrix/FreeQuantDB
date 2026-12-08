import asyncio
from ipaddress import IPv4Address, IPv4Network
import struct
from types import SimpleNamespace
import tomllib

import pytest

from fqdb import easytier_windows as windows
from fqdb.config import Config
from fqdb.service.core import Owner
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
    monkeypatch.setattr(service, "_worker", lambda stop: stop.wait(2))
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


def test_generic_settings_cannot_persist_a_public_easytier_opt_in(data_root):
    owner = Owner(Config(data_root))
    try:
        with pytest.raises(FQDBError, match="local gateway EasyTier"):
            owner.dispatch("settings", {"easytier_public_enabled": True})
        assert owner.config.read()["easytier_public_enabled"] is False
    finally:
        owner.close()


def test_loopback_forward_only_connects_the_advertised_peer_and_closes_on_removal():
    async def run():
        endpoint = "10.189.0.7", 43021
        seen = []

        async def fake_socks(reader, writer):
            try:
                seen.append(await reader.readexactly(3))
                writer.write(b"\x05\x00")
                await writer.drain()
                seen.append(await reader.readexactly(10))
                writer.write(b"\x05\x00\x00\x01" + b"\x00" * 6)
                await writer.drain()
                writer.write(await reader.readexactly(10))
                await writer.drain()
                await reader.read()
            finally:
                writer.close()

        proxy = await asyncio.start_server(fake_socks, "127.0.0.1", 0)
        forwards = windows._Forwarders(proxy.sockets[0].getsockname()[1])
        async with proxy:
            try:
                ((host, port),) = await forwards.set_routes((endpoint,))
                assert host == "127.0.0.1"
                assert await forwards.set_routes((endpoint,)) == ((host, port),)
                reader, writer = await asyncio.open_connection(host, port)
                try:
                    writer.write(b"BitTorrent")
                    await writer.drain()
                    assert await reader.readexactly(10) == b"BitTorrent"
                    assert seen == [
                        b"\x05\x01\x00",
                        b"\x05\x01\x00\x01" + IPv4Address(endpoint[0]).packed + struct.pack("!H", endpoint[1]),
                    ]
                    assert await forwards.set_routes(()) == ()
                    assert await reader.read() == b""
                finally:
                    writer.close()
            finally:
                await forwards.set_routes(())

    asyncio.run(asyncio.wait_for(run(), timeout=5))
