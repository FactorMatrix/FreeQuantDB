"""Exercise native NAT settings and the on-wire BEP 55 rendezvous on loopback."""

from contextlib import contextmanager
import socket
import struct
from urllib.parse import quote

import libtorrent as lt
import pytest

from fqdb.backend.services.core import Owner
from fqdb.bt.java_engine import JavaEngine
from fqdb.bt.listen import discovery_settings
from fqdb.bt.torrents import create_metadata
from gateway_helpers import loopback_config


@pytest.mark.parametrize(
    ("enabled", "listen", "mapped"),
    [
        (True, "0.0.0.0:46881,[::]:46881", True),
        (True, "192.0.2.1:46881", True),
        (True, "127.0.0.2:0", False),
        (True, "[::1]:0", False),
        (False, "0.0.0.0:46881", False),
    ],
)
def test_router_mappings_follow_discovery_and_bind(enabled, listen, mapped):
    settings = discovery_settings(enabled, listen)
    assert settings["enable_upnp"] is settings["enable_natpmp"] is mapped
    assert settings["enable_dht"] is enabled
    assert not settings["enable_lsd"]


def test_native_dht_config_retains_bootstraps_and_includes_ipv6_bootstrap(data_root):
    config = loopback_config(data_root)
    engine = JavaEngine(data_root, config.read())
    try:
        settings = engine.session.get_settings()
        assert not settings["enable_dht"]
        assert {
            "dht.libtorrent.org:25401",
            "dht.transmissionbt.com:6881",
            "dht.ftorrent.com:51420",
        } <= set(settings["dht_bootstrap_nodes"].split(","))
    finally:
        engine.close()


def _send_extension(conn, extension, payload):
    message = bytes((20, extension)) + payload
    conn.sendall(struct.pack("!I", len(message)) + message)


def _receive_extension(stream, extension):
    while True:
        header = stream.read(4)
        assert len(header) == 4, "peer closed before sending the expected extension"
        payload = stream.read(struct.unpack("!I", header)[0])
        if payload[:2] == bytes((20, extension)):
            return payload[2:]


@contextmanager
def _peer(port, identity, peer_id, extra_extensions=None):
    with socket.create_connection(("127.0.0.1", port), timeout=10) as conn, conn.makefile("rb") as stream:
        protocol = b"\x13BitTorrent protocol"
        reserved = b"\x00\x00\x00\x00\x00\x10\x00\x00"
        conn.sendall(protocol + reserved + bytes.fromhex(identity) + peer_id)
        response = stream.read(68)
        assert response[:20] == protocol and response[28:48] == bytes.fromhex(identity)
        _send_extension(conn, 0, lt.bencode({b"m": {b"ut_holepunch": 1, b"ut_pex": 2}} | (extra_extensions or {})))
        extensions = lt.bdecode(_receive_extension(stream, 0))[b"m"]
        assert extensions[b"ut_pex"] > 0 and extensions[b"ut_metadata"] > 0
        yield conn, stream, extensions


def _ipv4_endpoint(connection):
    ip, port = connection.getsockname()
    return b"\x00" + socket.inet_aton(ip) + struct.pack("!H", port)


def test_native_peer_introduces_both_endpoints_over_bep55(data_root):
    config = loopback_config(data_root)
    options = config.read() | {"discovery": True}
    engine = JavaEngine(data_root, options, bootstrap="")
    try:
        settings = engine.session.get_settings()
        assert settings["enable_incoming_utp"] and settings["enable_outgoing_utp"]
        assert not settings["enable_natpmp"] and not settings["enable_upnp"]
        # Exercise PEX and holepunch without contacting any discovery service.
        engine.session.apply_settings(
            {"enable_dht": False, "enable_lsd": False, "peer_connect_timeout": 2, "utp_connect_timeout": 250}
        )
        source = data_root / "synthetic-peer-data"
        source.write_bytes(b"local payload")
        identity, metadata = create_metadata(source)
        torrent = data_root / "synthetic.btmeta"
        torrent.write_bytes(metadata)
        # An explicit loopback tracker keeps both implementations offline.
        magnet = f"magnet:?xt=urn:btih:{identity}&tr={quote('http://127.0.0.1:1/announce', safe='')}"
        engine.add(identity, torrent, data_root, magnet=magnet)

        port = engine.session.listen_port()
        with (
            _peer(port, identity, b"a" * 20) as (peer_a, stream_a, extensions),
            _peer(port, identity, b"b" * 20) as (peer_b, stream_b, _),
            socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as target,
        ):
            # Standard BEP 55 messages carry a message type and a compact endpoint.
            address_a, address_b = _ipv4_endpoint(peer_a), _ipv4_endpoint(peer_b)
            holepunch = extensions[b"ut_holepunch"]
            _send_extension(peer_a, holepunch, b"\x00" + address_b)  # rendezvous
            assert _receive_extension(stream_a, 1) == b"\x01" + address_b  # connect
            assert _receive_extension(stream_b, 1) == b"\x01" + address_a

            # A PEX peer that refuses regular connections triggers automatic rendezvous.
            target.bind(("127.0.0.1", 0))
            endpoint = _ipv4_endpoint(target)
            _send_extension(
                peer_a, extensions[b"ut_pex"], lt.bencode({b"added": endpoint[1:], b"added.f": b"\x08"})
            )
            assert _receive_extension(stream_a, 1) == b"\x00" + endpoint
            # Discard datagrams from the unsuccessful direct attempt.
            target.setblocking(False)
            try:
                while target.recv(2048):
                    pass
            except BlockingIOError:
                pass
            target.settimeout(10)
            _send_extension(peer_a, holepunch, b"\x01" + endpoint)
            datagram, _ = target.recvfrom(2048)
            assert datagram[0] == 0x41  # BEP 29 uTP SYN, version 1
    finally:
        engine.close()


def test_network_profile_and_session_stats_wire_to_native_session(data_root):
    config = loopback_config(data_root)
    saved = config.read()
    assert saved["network_profile"] == "home"
    assert saved["hot_set_size"] == 64
    assert saved["legacy_rotation"] is False
    assert saved["connections_limit"] == 50

    with pytest.raises(ValueError, match="network_profile"):
        config.update(network_profile="invalid")

    owner = Owner(config)
    try:
        native = owner.engine.session.get_settings()
        assert native["connections_limit"] == 50
        assert native["dht_upload_rate_limit"] == 8000
        assert native["active_seeds"] == 32
        stats = owner.engine._call("stats")
        assert stats["network_profile"] == "home"
        assert stats["hot_set_size"] == 64

        owner.peers.settings({"network_profile": "server", "hot_set_size": 16, "legacy_rotation": True})
        assert owner.config.read()["network_profile"] == "server"
        updated = owner.engine.session.get_settings()
        assert updated["connections_limit"] == 200
        assert updated["dht_upload_rate_limit"] == 32000
        assert updated["active_seeds"] == 128
        assert owner.engine._call("stats")["network_profile"] == "server"
    finally:
        owner.close()
