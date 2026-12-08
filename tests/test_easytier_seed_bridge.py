import asyncio
from io import BytesIO
import json
import tomllib

import pytest

from scripts import easytier_host_peer, easytier_seed_control
from scripts.easytier_seed_bridge import _Bridge, _native_config


@pytest.mark.parametrize(
    ("url", "listen_port", "provider", "expected"),
    [
        ("http://127.0.0.1:8787", 35120, True, 35120),
        ("http://127.0.0.1:8787", 8787, True, None),
        ("http://127.0.0.1:8787", 35120, False, None),
        ("http://192.0.2.1:8787", 35120, True, None),
    ],
)
def test_host_bridge_reads_only_the_active_local_bt_endpoint(tmp_path, monkeypatch, url, listen_port, provider, expected):
    endpoint = tmp_path / "service.json"
    endpoint.write_text(json.dumps({"url": url, "token": "synthetic-local-token"}))

    class LocalGateway:
        def open(self, request, *, timeout):
            assert request.full_url == "http://127.0.0.1:8787/api/status"
            assert request.get_header("Authorization") == "Bearer synthetic-local-token"
            return BytesIO(json.dumps({"listen_port": listen_port, "provider": provider}).encode())

    monkeypatch.setattr(easytier_host_peer, "build_opener", lambda proxy: LocalGateway())
    if expected is None:
        with pytest.raises(ValueError):
            easytier_host_peer._read_bt_port(endpoint)
    else:
        assert easytier_host_peer._read_bt_port(endpoint) == expected


@pytest.mark.parametrize(("enabled", "command"), [(True, "enable"), (False, "disable")])
def test_seed_control_changes_only_the_designated_service(monkeypatch, enabled, command):
    calls = []
    service, container = "another-fqdb-seed.service", "another-fqdb-seed-1"
    monkeypatch.setattr(easytier_seed_control, "_run", lambda *args: calls.append(args))
    monkeypatch.setattr(easytier_seed_control, "_status", lambda *_: {"enabled": enabled})
    request = {"action": "set", "enabled": enabled}
    assert easytier_seed_control._operate(request, {}, service, container) == {"enabled": enabled}
    assert calls == [("systemctl", "--no-block", command, "--now", service)]
    with pytest.raises(ValueError, match="Invalid request"):
        easytier_seed_control._operate(request | {"service": "other.service"}, {}, service, container)
    assert len(calls) == 1


def test_seed_advertises_and_admits_only_the_actual_tcp_port():
    profile = {
        "network_name": "synthetic-public",
        "network_secret": "synthetic",
        "ipv4_subnet": "10.189.0.0/16",
        "bootstrap": ["tcp://bootstrap.example.invalid:11010"],
    }
    config = tomllib.loads(_native_config(profile, 49921))
    assert config["hostname"] == "fqdb-bt-v1-49921"
    assert config["listeners"] == []
    assert "socks5_proxy" not in config
    assert config["flags"]["no_tun"]
    assert not config["flags"]["enable_exit_node"]
    assert config["flags"]["relay_network_whitelist"] == ""
    inbound, outbound, forward = config["acl"]["acl_v1"]["chains"]
    assert [chain["default_action"] for chain in (inbound, outbound, forward)] == [2, 2, 2]
    assert [chain["chain_type"] for chain in (inbound, outbound, forward)] == [1, 2, 3]
    assert [(rule["action"], rule["protocol"], rule["ports"]) for rule in inbound["rules"]] == [
        (1, 1, ["49921"]),
    ]
    assert outbound["rules"][0]["destination_ips"] == ["10.189.0.0/16"]
    assert "rules" not in forward


def test_seed_bridge_preserves_a_bidirectional_loopback_stream(tmp_path):
    async def run():
        path = tmp_path / "bt.sock"

        async def upstream(reader, writer):
            try:
                data = await reader.read()
                writer.write(b"response:" + data)
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        destination = await asyncio.start_unix_server(upstream, path)
        bridge = _Bridge(path)
        bridge.accepting = True
        frontend = await asyncio.start_server(bridge.accept, "127.0.0.1", 0)
        async with destination, frontend:
            try:
                host, port = frontend.sockets[0].getsockname()
                assert host == "127.0.0.1" and port > 0
                reader, writer = await asyncio.open_connection(host, port)
                try:
                    writer.write(b"synthetic-tcp")
                    await writer.drain()
                    writer.write_eof()
                    assert await reader.read() == b"response:synthetic-tcp"
                finally:
                    writer.close()
                    await writer.wait_closed()
            finally:
                await bridge.close()

    asyncio.run(asyncio.wait_for(run(), 5))


def test_seed_bridge_requires_an_actual_unix_socket(tmp_path):
    path = tmp_path / "ordinary-file"
    path.touch()
    with pytest.raises(ValueError, match="Unix-domain socket"):
        _Bridge(path)
