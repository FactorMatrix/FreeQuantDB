import asyncio
from ipaddress import IPv4Network
from pathlib import Path
import threading
import tomllib
from unittest.mock import Mock

import pytest

from fqdb.easytier.hosts import EasyTierHosts, _Bridge, _target_address
from fqdb.easytier.windows import _core_config
from fqdb.util import FQDBError


@pytest.fixture
def hosted_profile():
    return {
        "network_name": "synthetic-local",
        "network_secret": "synthetic-sample-key",
        "auth_mode": "credential",
        "virtual_ip": "10.54.88.2/24",
        "bootstrap": ["tcp://bootstrap.example.invalid:11010"],
    }


def test_native_seed_config_exposes_only_its_bounded_destination_and_port(hosted_profile):
    subnet = IPv4Network("10.54.88.0/24")
    credential_file = Path("synthetic-credentials.json")
    document = tomllib.loads(_core_config(hosted_profile, subnet, "synthetic-host", None,
                                         seed_port=31234, credential_file=credential_file))
    assert document["network_identity"]["network_secret"] == hosted_profile["network_secret"]
    assert document["credential_file"] == str(credential_file)
    assert document["secure_mode"] == {"enabled": True}
    assert document["flags"]["no_tun"] and not document["flags"]["enable_exit_node"]
    assert document["listeners"] == [] and "socks5_proxy" not in document
    inbound, outbound, forward = document["acl"]["acl_v1"]["chains"]
    assert [chain["default_action"] for chain in (inbound, outbound, forward)] == [2, 2, 2]
    (rule,) = inbound["rules"]
    assert rule["action"] == rule["protocol"] == 1
    assert rule["destination_ips"] == ["10.54.88.2/32"]
    assert rule["source_ips"] == [str(subnet)] and rule["ports"] == ["31234"]
    assert "rules" not in forward

    idle = tomllib.loads(_core_config(hosted_profile, subnet, "synthetic-host", None,
                                     credential_file=credential_file))
    assert all(chain["default_action"] == 2 and "rules" not in chain for chain in idle["acl"]["acl_v1"]["chains"])


def test_seed_bridge_cannot_forward_to_other_interfaces_or_a_changed_target():
    with pytest.raises(FQDBError, match="回环"):
        _target_address(lambda: ("0.0.0.0", 31234))

    async def exercise():
        ref = []

        async def echo(reader, writer):
            try:
                data = await reader.read(50)
                writer.write(data)
                await writer.drain()
            finally:
                writer.close()

        async with await asyncio.start_server(echo, "127.0.0.1", 0) as target:
            target_port = target.sockets[0].getsockname()[1]
            ref.extend((("127.0.0.1", target_port),) * 2)
            stop = threading.Event()
            handler = _Bridge(lambda: ref.pop(0), stop)
            handler.accepting = True
            async with await asyncio.start_server(handler.accept, "127.0.0.1", 0) as relay:
                addr = relay.sockets[0].getsockname()
                handler.port = addr[1]
                reader, writer = await asyncio.open_connection(*addr)
                try:
                    writer.write(b"synthetic")
                    await writer.drain()
                    assert await reader.readexactly(9) == b"synthetic"
                finally:
                    writer.close()

                ref.extend((("127.0.0.1", target_port), None))
                with pytest.raises(OSError, match="changed"):
                    await handler.connect()
                await handler.pause()
                stop.set()
                assert not handler.accepting and not handler.clients

    asyncio.run(asyncio.wait_for(exercise(), 5))


def test_pause_closes_a_connection_cancelled_before_forward_starts():
    async def exercise():
        handler = _Bridge(lambda: None, threading.Event())
        handler.accepting = True
        writer = Mock()
        handler.accept(None, writer)
        await handler.pause()
        assert not handler.clients
        writer.close.assert_called_once_with()

    asyncio.run(exercise())


def test_credential_listing_and_revocation_never_repeat_a_device_secret(monkeypatch):
    hosts = EasyTierHosts(None, lambda: None)
    credential_id = "c132e93e-146d-43e7-b2ef-27974b840e32"
    fields = {"credential_id": credential_id, "expiry_unix": "1900000000", "credential_secret": "synthetic-device-key"}
    expires = EasyTierHosts._credential_summary(fields)["expires_at"]
    issued = {"id": credential_id, "credential": fields["credential_secret"], "expires_at": expires, "reusable": False}

    def command(identity, *args):
        assert identity == "synthetic-host"
        if args == ("list",):
            return {"credentials": [fields | {"reusable": False}]}
        if args == ("generate", "--ttl", "3600", "--reusable", "false"):
            return fields
        assert args == ("revoke", "--", credential_id)
        return {"success": True}

    monkeypatch.setattr(hosts, "_credential_command", command)
    assert hosts.issue_credential("synthetic-host", 3600, False) == issued
    assert hosts.list_credentials("synthetic-host") == [{"id": credential_id, "expires_at": expires, "reusable": False}]
    assert hosts.revoke_credential("synthetic-host", credential_id)
