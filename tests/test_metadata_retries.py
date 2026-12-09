"""Native discovery can finish while an authorized magnet is waiting to retry."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import socket
import struct
from threading import Event, Thread

import libtorrent as lt
import pytest

from fqdb.bt.engine import Engine
from fqdb.bt.torrents import torrent_cache_path
from fqdb.catalog.models import Entry
from fqdb.backend.services.core import Owner
from fqdb.util import sha256
from gateway_helpers import loopback_config
from test_magnet_metadata import _native_fixture, _until


def tick_until(owner, predicate, timeout=15):
    def tick():
        owner.tick()
        return predicate()

    _until(tick, timeout=timeout)


def test_late_tracker_reply_survives_metadata_retry(data_root, monkeypatch):
    config, entry, source, metadata = _native_fixture(data_root / "seed", "2005.parquet")
    receiver = loopback_config(data_root / "receiver")
    receiver.update(listen="127.0.0.3:0", discovery=True)
    cached = torrent_cache_path(receiver.root, entry)
    announced, release = Event(), Event()

    class Tracker(BaseHTTPRequestHandler):
        def do_GET(self):
            peers = b""
            if not announced.is_set():
                announced.set()
                if release.wait(10):
                    peers = endpoint
            elif cached.exists():
                # Older native bindings reopen a public torrent after validation.
                peers = endpoint
            reply = lt.bencode({b"interval": 60, b"peers": peers})
            self.send_response(200)
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        def log_message(self, *_):
            pass

    with HTTPServer(("127.0.0.1", 0), Tracker) as tracker:
        url = f"http://127.0.0.1:{tracker.server_port}/announce"
        monkeypatch.setattr("fqdb.bt.torrents.PUBLIC_TRACKERS", (url,))
        monkeypatch.setattr("fqdb.bt.torrents.WEBTORRENT_TRACKERS", ())
        monkeypatch.setattr("fqdb.bt.engine.DHT_BOOTSTRAP_NODES", "")
        native = lt.session
        local = {"enable_dht": False, "enable_lsd": False}
        monkeypatch.setattr(lt, "session", lambda settings: native(settings | local))
        server = Thread(target=tracker.serve_forever, daemon=True)
        server.start()
        sender = Engine(config.root, config.read() | {"listen": "127.0.0.2:0"})
        owner = Owner(receiver)
        try:
            endpoint = socket.inet_aton("127.0.0.2") + struct.pack("!H", sender.session.listen_port())
            seed = sender.add(entry.info_hash, metadata, source.parent, recheck=True, upload_only=True)
            _until(lambda: seed.status().is_seeding, sender)
            identity = owner.store.enqueue(entry)
            owner.transfers.activate([identity])
            tick_until(owner, announced.is_set)
            # Expire the configured first window while its actual native announce is in flight.
            owner.transfers.started[identity] -= receiver.read()["peer_timeout"] + 1
            owner.tick()
            assert owner.store.task(identity)["status"] == "retry_wait"
            release.set()

            def metadata_arrived():
                handle = owner.engine.handles.get(identity)
                return handle is not None and handle.status().has_metadata

            tick_until(owner, metadata_arrived, timeout=6)
            assert owner.store.task(identity)["status"] == "retry_wait"
            assert not cached.exists()
            assert owner.engine.handles[identity].status().total_payload_download == 0
            owner.store.set_task(identity, next_retry=0)

            tick_until(owner, lambda: owner.store.task(identity)["status"] == "complete")
            task = owner.store.task(identity)
            assert task["attempts"] == 2 and task["metrics"]["bt_pieces_verified"]
            assert task["metrics"]["payload_before_validation"] == 0
            assert task["body"]["entry"]["magnet"] == entry.magnet
            assert sha256(receiver.root / entry.file) == sha256(source)
        finally:
            release.set()
            owner.close()
            sender.close()
            tracker.shutdown()
            server.join()


def enqueue_offline(owner, mark):
    identity = mark * 40
    entry = Entry.from_magnet("cn/stock/base", "1d", "2005", "magnet:?xt=urn:btih:" + identity)
    owner.store.enqueue(entry)
    owner.transfers.activate([identity])
    return identity


def expire_window(owner, identity):
    owner.transfers.started[identity] -= owner.config.read()["peer_timeout"] + 1
    owner.tick()


def enter_backoff(owner):
    identity = enqueue_offline(owner, "a")
    tick_until(owner, lambda: identity in owner.engine.metadata_pending)
    expire_window(owner, identity)
    assert owner.store.task(identity)["status"] == "retry_wait"
    assert identity in owner.engine.metadata_pending
    return identity


@pytest.mark.parametrize(("action", "state"), [("pause", "paused"), ("cancel", "cancelled")])
def test_stopping_metadata_retry_releases_lookup(data_root, action, state):
    owner = Owner(loopback_config(data_root))
    try:
        identity = enter_backoff(owner)
        owner.transfers.control(identity, action)
        assert owner.store.task(identity)["status"] == state
        assert identity not in owner.engine.handles and identity not in owner.engine.metadata_pending
        assert not owner.transfers.has_work()
    finally:
        owner.close()


def test_pending_retry_yields_slot_and_exhausts_original_budget(data_root):
    config = loopback_config(data_root)
    config.update(max_active=1, max_retries=1)
    owner = Owner(config)
    try:
        first = enter_backoff(owner)
        second = enqueue_offline(owner, "b")
        tick_until(owner, lambda: second in owner.engine.metadata_pending)
        assert first not in owner.engine.handles
        owner.store.set_task(first, next_retry=0)
        owner.tick()
        assert owner.store.task(first)["status"] == "queued"
        assert owner.store.task(first)["attempts"] == 1
        owner.transfers.control(second, "cancel")
        tick_until(owner, lambda: first in owner.engine.metadata_pending)
        assert owner.store.task(first)["attempts"] == 2
        expire_window(owner, first)
        assert owner.store.task(first)["status"] == "failed"
        assert first not in owner.engine.handles and not owner.transfers.has_work()
    finally:
        owner.close()


def test_restart_during_metadata_retry_requires_authorization(data_root):
    config = loopback_config(data_root)
    owner = Owner(config)
    try:
        identity = enter_backoff(owner)
    finally:
        owner.close()
    restarted = Owner(config)
    try:
        assert restarted.transfers.task_state(restarted.store.task(identity))["status"] == "paused"
        restarted.store.set_task(identity, next_retry=0)
        restarted.tick()
        assert restarted._engine is None
        restarted.transfers.activate([identity])
        tick_until(restarted, lambda: identity in restarted.engine.metadata_pending)
        assert restarted.store.task(identity)["attempts"] == 2
    finally:
        restarted.close()
