"""Native BT provider listener configuration and real dual-stack transfers."""

import json
import os
from functools import partial
from pathlib import Path
import socket
import subprocess
import sys

import pytest

from fqdb.bt.listen import discovery_settings, native_listen_interfaces, normalize_listen
from fqdb.config import Config
from fqdb.service.client import Client
from fqdb.backend.services.core import Owner
from fqdb.util import FQDBError, sha256
from gateway_helpers import wait_for
from magnet_helpers import mirror
from test_contracts import setup_store


@pytest.mark.parametrize(
    ("address", "expected"),
    [("127.0.0.1:0", "127.0.0.1:0"), ("[0:0:0:0:0:0:0:1]:46881", "[::1]:46881")],
)
def test_bind_address_accepts_ipv4_and_bracketed_ipv6(address, expected):
    assert normalize_listen(address) == expected


@pytest.mark.parametrize("address", ["localhost:6881", "::1:6881", "[127.0.0.1]:6881", "127.0.0.1:65536"])
def test_bind_address_rejects_unsupported_endpoints(address):
    with pytest.raises(FQDBError, match="BT listen address"):
        normalize_listen(address)


@pytest.mark.parametrize(
    ("address", "discovery", "expected"),
    [
        ("0.0.0.0:0", True, "0.0.0.0:0,[::]:0"),
        ("0.0.0.0:46881", True, "0.0.0.0:46881,[::]:46881"),
        ("0.0.0.0:46881", False, "0.0.0.0:46881"),
        ("192.0.2.11:1234", True, "192.0.2.11:1234"),
        ("127.0.0.1:0", True, "127.0.0.1:0"),
        ("[::]:46881", True, "[::]:46881"),
        ("[::1]:0", True, "[::1]:0"),
    ],
)
def test_native_listeners_preserve_bind_scope(address, discovery, expected):
    assert native_listen_interfaces(address, discovery) == expected


def test_idle_worker_rebinds_wildcard_when_discovery_changes(data_root, monkeypatch):
    monkeypatch.setattr(
        "fqdb.backend.services.peers.discovery_settings", lambda _, listen: discovery_settings(False, listen)
    )
    config = Config(data_root)
    config.update(listen="0.0.0.0:0", discovery=False)
    owner = Owner(config)
    try:
        session = owner.engine.session
        for enabled, expected in ((True, "0.0.0.0:0,[::]:0"), (False, "0.0.0.0:0")):
            owner.dispatch("settings", {"discovery": enabled})
            assert session.get_settings()["listen_interfaces"] == expected
    finally:
        owner.close()


def test_saved_wildcard_seeds_magnet_on_ipv4_and_ipv6(data_root, monkeypatch):
    from test_gateway_autoseed import download_magnet

    # Exercise actual native sockets while keeping synthetic discovery traffic off the Internet.
    monkeypatch.setattr("fqdb.bt.torrents.PUBLIC_TRACKERS", ())
    monkeypatch.setattr("fqdb.bt.torrents.WEBTORRENT_TRACKERS", ())
    monkeypatch.setattr(
        "fqdb.bt.engine.discovery_settings", lambda _, listen: discovery_settings(False, listen)
    )
    try:
        with socket.socket(socket.AF_INET6) as candidate:
            candidate.bind(("::1", 0))
            port = candidate.getsockname()[1]
    except OSError as exc:
        pytest.skip(f"IPv6 loopback unavailable: {exc}")
    store, _, _ = setup_store(data_root)
    entry = store.entries()[0]
    config = Config(data_root)
    config.update(listen=f"0.0.0.0:{port}", discovery=True)
    owner = Owner(config)
    try:
        status = owner.dispatch("provider_start", {})
        assert status["provider"] and status["listen_port"] == port
        wait_for(lambda: owner.engine.handles[entry.info_hash].status().is_seeding)
        expected = (data_root / entry.file).read_bytes()
        for receiver, ip in (("ipv4", "127.0.0.1"), ("ipv6", "::1")):
            received = download_magnet(data_root / receiver, entry.magnet, port, Path(entry.file).name, ip)
            assert received == expected
    finally:
        owner.close()


def test_explicit_cli_listener_binds_and_cannot_change_during_native_session(data_root):
    _, schema, _ = setup_store(data_root)
    with socket.socket() as candidate:
        candidate.bind(("127.0.0.1", 0))
        port = candidate.getsockname()[1]
    listener = f"127.0.0.1:{port}"
    client = Client(data_root)

    def cli(*args):
        return subprocess.run(
            [sys.executable, "-m", "fqdb", "-d", str(data_root), "provider", *args],
            capture_output=True,
            text=True,
            timeout=30,
        )

    try:
        started = cli("start", "--dataset", schema.id + "/1d", "--listen", listener)
        assert started.returncode == 0, started.stderr
        result = json.loads(started.stdout)
        assert result["provider"] is True
        assert result["listen_port"] == port
        assert result["settings"]["listen"] == listener

        rejected = cli("start", "--listen", "127.0.0.1:0")
        assert rejected.returncode != 0
        assert "Stop active BitTorrent work before changing listen or discovery" in rejected.stderr
        current = client.get("/api/status")
        assert current["provider"] is True
        assert current["listen_port"] == port
        assert current["settings"]["listen"] == listener
    finally:
        if client.endpoint():
            client.call("shutdown")


def test_overlay_listener_is_tcp_only_and_assigns_a_fresh_port(data_root):
    config = Config(data_root)
    config.update(discovery=True, listen="0.0.0.0:0")
    first = Owner(config, overlay_ip="127.0.0.1")
    try:
        ip, old_port = first.engine.overlay_endpoint
        assert ip == "127.0.0.1" and old_port > 0
        settings = first.engine.session.get_settings()
        assert settings["listen_interfaces"] == ip + ":0" and settings["outgoing_interfaces"] == ip
        for protocol in ("dht", "lsd", "upnp", "natpmp", "incoming_utp", "outgoing_utp"):
            assert settings["enable_" + protocol] is False
        with pytest.raises(FQDBError, match="overlay worker"):
            first.peers.settings({"discovery": True})
    finally:
        first.close()

    with socket.socket() as previous:
        previous.bind((ip, old_port))
        previous.listen()
        replacement = Owner(config, overlay_ip=ip)
        try:
            bound, new_port = replacement.engine.overlay_endpoint
            assert bound == ip and 0 < new_port != old_port
            with socket.create_connection((bound, new_port), timeout=2):
                pass
        finally:
            replacement.close()


@pytest.mark.parametrize("runtime", ["default", "java"])
def test_overlay_transfer_preserves_the_magnet_and_piece_checks(data_root, monkeypatch, runtime):
    if runtime == "java":
        if os.environ.get("FQDB_TEST_REQUIRE_PATCHED_BT") == "1":
            monkeypatch.delenv("FQDB_BT_RUNTIME", raising=False)
        else:
            from fqdb.bt import java_engine
            from fqdb.backend.services.peers import PeerSettings

            monkeypatch.setenv("FQDB_BT_RUNTIME", "java")
            monkeypatch.setattr(java_engine, "JavaEngine", partial(java_engine.JavaEngine, require_priority=False))
            monkeypatch.setattr(PeerSettings, "apply_priority", lambda self: {})
            monkeypatch.setattr(PeerSettings, "priority_status", lambda self: {})
        # The Java-compatible application flow must not import Python libtorrent,
        # even to validate a producer file or activate a trusted download.
        monkeypatch.setitem(sys.modules, "libtorrent", None)
    store, _, _ = setup_store(data_root / "publisher")
    entry = store.entries()[0]
    source = Owner(Config(store.root), overlay_ip="127.0.0.1")
    receiver = Owner(Config(data_root / "receiver"), overlay_ip="127.0.0.1")
    try:
        source.start()
        source.dispatch("provider_start", {})
        if runtime == "java":
            assert source.engine.listener_pid != os.getpid()
            if os.environ.get("FQDB_TEST_REQUIRE_PATCHED_BT") == "1":
                assert source.peers.priority_status()["high_upload_priority"] == 8
        receiver.peers.add(*source.engine.overlay_endpoint)
        receiver.catalogs.add(str(mirror(store.root)))
        receiver.start()
        result = receiver.catalogs.plan(
            {
                "dataset": entry.dataset,
                "frequency": entry.frequency,
                "start_date": entry.trading_date,
                "end_date": entry.trading_date,
            },
            download=True,
        )
        assert result["task_ids"] == [entry.info_hash]
        wait_for(lambda: receiver.store.task(entry.info_hash)["status"] in ("complete", "failed"))
        task = receiver.store.task(entry.info_hash)
        assert task["status"] == "complete", task["reason"]
        assert task["metrics"]["metadata_validated"] and task["metrics"]["bt_pieces_verified"]
        assert task["metrics"]["downloaded"] > 0 and task["metrics"]["payload_before_validation"] == 0
        assert sha256(receiver.config.root / entry.file) == sha256(store.root / entry.file)
    finally:
        receiver.close()
        source.close()
