"""Native BT provider listener configuration and real dual-stack transfers."""

import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import socket
import subprocess
import sys

import pytest

from fqdb.bt.listen import native_listen_interfaces, normalize_listen
from fqdb.service.client import Client
from fqdb.backend.spring import _command, manage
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


def test_idle_worker_rebinds_when_listener_changes(data_root):
    client = Client(data_root)
    try:
        wait_for(lambda: client.get("/api/status")["provision"]["status"] == "no_data")
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        client.call("settings", {"listen": f"127.0.0.1:{port}"})
        wait_for(lambda: client.get("/api/status")["listen_port"] == port)
        with socket.create_connection(("127.0.0.1", port), timeout=2):
            pass
        with pytest.raises(FQDBError):
            client.call("settings", {"listen": "127.0.0.1:0,0.0.0.0:0"})
        assert client.get("/api/status")["listen_port"] == port
    finally:
        client.call("shutdown")


@pytest.mark.parametrize("ip", ["127.0.0.1", "::1"])
def test_saved_listener_seeds_magnet_on_ipv4_and_ipv6(data_root, ip):
    if ":" in ip:
        try:
            with socket.socket(socket.AF_INET6) as candidate:
                candidate.bind((ip, 0))
        except OSError as exc:
            pytest.skip(f"IPv6 loopback unavailable: {exc}")
    store, _, _ = setup_store(data_root / "provider")
    catalog = mirror(store.root)
    descriptor = json.loads((catalog / "index.json").read_text())["packages"][0]
    provider, consumer = Client(store.root), Client(data_root / "consumer")
    for client in (provider, consumer):
        client.config.ensure().update(listen="[::1]:0" if ":" in ip else "127.0.0.1:0", discovery=False)
    try:
        status = provider.call("provider_start")
        assert status["provider"] and status["listen_port"] > 0
        consumer.call("catalog_refresh", {"source": str(catalog)})
        consumer.call("peers_add", {"ip": ip, "port": status["listen_port"]})
        job = consumer.call("download_package", {"catalog_path": descriptor})
        task, = consumer.wait(job, timeout=40)["tasks"]
        assert task["status"] == "complete", task
        entry = next(e for e in store.entries() if e.info_hash == task["id"])
        assert sha256(consumer.config.root / entry.file) == sha256(store.root / entry.file)
    finally:
        consumer.call("shutdown")
        provider.call("shutdown")


def test_dashboard_seeding_toggle_survives_owner_restart(data_root):
    setup_store(data_root)
    client = Client(data_root)
    try:
        for enabled in (False, True):
            result = client.call("provider_start", {"auto": True}) if enabled else client.call("provider_stop")
            assert result["provider"] is enabled and result["settings"]["auto_seed"] is enabled
            client.call("shutdown")
            wait_for(lambda: client.endpoint() is None)
            client.ensure()
            assert client.get("/api/status")["provider"] is enabled
    finally:
        client.call("shutdown")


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
        started = cli("start", "--scope", schema.id + "/1d", "--listen", listener)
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


@contextmanager
def overlay(directory, **parameters):
    options = {"instance_dir": str(directory), "virtual_ip": "127.0.0.1", **parameters}
    with subprocess.Popen([*_command(), "overlay-worker", json.dumps(options)],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
        with ThreadPoolExecutor(max_workers=1) as reader:
            def receive():
                line = reader.submit(child.stdout.readline).result(timeout=50)
                assert line, child.stderr.read()
                return json.loads(line)

            try:
                ready = receive()
                assert ready["listener_pid"] == child.pid and ready["ip"] == "127.0.0.1"
                assert 0 < ready["port"] < 65536
                yield ready, child.stdin, receive
                child.stdin.close()
                assert child.wait(timeout=25) == 0, child.stderr.read()
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait()


@pytest.mark.skipif(sys.platform != "linux", reason="The namespace worker requires Linux")
def test_overlay_listener_is_tcp_only_and_assigns_a_fresh_port(data_root):
    directory = data_root / "overlay"
    with overlay(directory) as (ready, _, _):
        ip, old_port = ready["ip"], ready["port"]
    with socket.socket() as previous:
        previous.bind((ip, old_port))
        previous.listen()
        with overlay(directory) as (replacement, _, _):
            assert replacement["port"] != old_port
            with socket.create_connection((ip, replacement["port"]), timeout=2):
                pass


@pytest.mark.skipif(sys.platform != "linux", reason="The namespace worker requires Linux")
def test_overlay_workers_transfer_through_supervised_processes(data_root, monkeypatch):
    monkeypatch.setitem(sys.modules, "libtorrent", None)
    publisher, consumer = data_root / "publisher", data_root / "receiver"
    manage("easytier.instance_init", {"directory": str(publisher)})
    store, _, _ = setup_store(publisher / "data-root")
    catalog = mirror(store.root)
    descriptor = json.loads((catalog / "index.json").read_text())["packages"][0]
    with overlay(publisher) as (endpoint, authorize, _):
        print("{}", file=authorize, flush=True)
        with overlay(consumer, catalog=str(catalog), package=descriptor) as (_, connect, receive):
            print(json.dumps({"ip": endpoint["ip"], "port": endpoint["port"]}), file=connect, flush=True)
            task = receive()
            assert task["status"] == "complete", task
            entry = next(e for e in store.entries() if e.info_hash == task["info_hash"])
            assert task["metrics"]["metadata_validated"] and task["metrics"]["bt_pieces_verified"]
            assert task["metrics"]["downloaded"] > 0 and task["metrics"]["payload_before_validation"] == 0
            assert sha256(consumer / "data-root" / entry.file) == sha256(store.root / entry.file)


def test_overlay_transfer_preserves_the_magnet_and_piece_checks(data_root, monkeypatch):
    # Wheel gate on every platform, including Windows where the namespace supervisor is unavailable.
    monkeypatch.setitem(sys.modules, "libtorrent", None)
    from fqdb.bt.java_engine import JavaEngine
    from fqdb.bt.torrents import torrent_cache_path, verify_pieces
    from gateway_helpers import loopback_config

    source = loopback_config(data_root / "producer")
    target = loopback_config(data_root / "receiver")
    store, _, _ = setup_store(source.root)
    entry = store.entries()[0]
    identity = entry.info_hash
    metadata = torrent_cache_path(source.root, entry)
    visible = source.root / entry.file
    dest = target.root / "incoming"
    sender = JavaEngine(source.root, source.read(), overlay_ip="127.0.0.1")
    try:
        receiver = JavaEngine(target.root, target.read(), overlay_ip="127.0.0.1")
        try:
            for engine in (sender, receiver):
                settings = engine.session.get_settings()
                for protocol in ("dht", "lsd", "upnp", "natpmp", "incoming_utp", "outgoing_utp"):
                    assert settings["enable_" + protocol] is False
            assert sender.priority.status()["high_upload_priority"] == 8
            seed = sender.add(identity, metadata, visible.parent, recheck=True, upload_only=True)
            handle = receiver.add_magnet(identity, entry.magnet, dest)

            def progress():
                sender.poll()
                receiver.poll()
                receiver.connect([sender.overlay_endpoint])
                return seed.status().is_seeding and handle.status().has_metadata

            wait_for(progress, timeout=40)
            assert handle.status().total_payload_download == 0
            assert receiver.accept_metadata(identity, entry)
            assert receiver.metadata_audit[identity]["payload_before_validation"] == 0
            wait_for(lambda: progress() and handle.status().is_seeding, timeout=40)
            assert handle.status().total_payload_download > 0
            wait_for(lambda: progress() and receiver.flushed_for_read(identity, handle), timeout=20)
            assert verify_pieces(metadata.read_bytes(), dest / visible.name)
            assert sha256(dest / visible.name) == sha256(visible)
        finally:
            receiver.close()
    finally:
        sender.close()
