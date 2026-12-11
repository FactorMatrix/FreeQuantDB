"""Exercise the native metadata handoff with loopback peers and an isolated WSS tracker."""
from dataclasses import replace

import libtorrent as lt
import pytest

from fqdb.bt.java_engine import JavaEngine as Engine
from fqdb.bt.torrents import torrent_cache_path
from fqdb.layout import runtime_path
from fqdb.util import sha256, FQDBError
from gateway_helpers import loopback_config
from test_bt_connectivity import _peer, _receive_extension, _send_extension
from test_magnet_metadata import _connect, _native_fixture, _until

TRACKER = "wss://127.0.0.1:1/announce"


def local_engine(config, **updates):
    engine = Engine(config.root, config.read() | updates, bootstrap="")
    engine.session.apply_settings({"enable_dht": False, "enable_lsd": False})
    return engine


def test_verified_wss_handle_keeps_its_peer_and_resumes_after_restart(data_root):
    source_config, entry, source, metadata = _native_fixture(
        data_root / "source", "2005.parquet", size=2 * 1024 * 1024
    )
    client = loopback_config(data_root / "receiver")
    entry = replace(entry, magnet=entry.magnet + "&tr=" + TRACKER)
    sender = local_engine(source_config, upload_limit=128 * 1024)
    receiver = local_engine(client, discovery=True)
    try:
        ident = entry.info_hash
        staged = runtime_path(client.root, "staging") / ident
        seed = sender.add(ident, metadata, source.parent, recheck=True, upload_only=True)
        _until(lambda: seed.status().is_seeding, sender)
        handle = receiver.add_magnet(ident, entry.magnet, staged)
        assert not receiver.session.get_settings()["close_redundant_connections"]
        _connect(sender, receiver, lambda: handle.status().has_metadata)
        assert handle.status().total_payload_download == 0
        assert receiver.accept_metadata(ident, entry)
        assert receiver.handles[ident] == handle
        assert receiver.metadata_audit[ident]["payload_before_validation"] == 0
        cached = torrent_cache_path(client.root, entry)
        assert lt.torrent_info(cached.read_bytes()).info_section() == lt.torrent_info(metadata.read_bytes()).info_section()
        # No new peer injection after the metadata exchange.
        _until(lambda: handle.status().progress > 0, sender, receiver)
        assert receiver.session.get_settings()["close_redundant_connections"]
        assert not handle.status().is_seeding
        receiver.close()
        assert (runtime_path(client.root, "state") / (ident + ".fastresume")).exists()
        receiver = local_engine(client, discovery=True)
        sender.session.apply_settings({"upload_rate_limit": 0})
        restored = receiver.add(ident, cached, staged, magnet=entry.magnet)
        _connect(sender, receiver, lambda: restored.status().is_seeding, timeout=20)
        assert sha256(staged / source.name) == sha256(source)
    finally:
        if receiver.session is not None:
            receiver.close()
        sender.close()


@pytest.mark.parametrize("original", [True, False])
def test_overlapping_pending_magnets_restore_prior_session_setting(data_root, original):
    c = loopback_config(data_root)
    engine = local_engine(c, discovery=True)
    native = engine.session
    native.apply_settings({"close_redundant_connections": original})
    def add(mark, tracker=f"&tr={TRACKER}"):
        identity = mark * 40
        return engine.add_magnet(identity, f"magnet:?xt=urn:btih:{identity}{tracker}", c.root)
    try:
        first = add("a")
        assert add("a") == first
        add("b", f"&tr={TRACKER}")
        engine.remove("a" * 40)
        assert not native.get_settings()["close_redundant_connections"]
        engine.remove("b" * 40)
        assert native.get_settings()["close_redundant_connections"] == original
        with pytest.raises(FQDBError):
            engine.add_magnet("c" * 40, "magnet:?xt=urn:btih:" + "d" * 40, c.root)
        assert not engine.metadata_pending
        assert native.get_settings()["close_redundant_connections"] == original
        add("d")
    finally:
        engine.close()


def test_private_metadata_discards_undeclared_wss(data_root):
    _, entry, _, metadata = _native_fixture(data_root / "private", "2005.parquet")
    sink = loopback_config(data_root / "sink")
    native = lt.bdecode(metadata.read_bytes())
    native[b"info"][b"private"] = 1
    info = lt.bencode(native[b"info"])
    ident = str(lt.torrent_info(native).info_hashes().v1)
    entry = replace(entry, info_hash=ident, magnet="magnet:?xt=urn:btih:" + ident)
    engine = local_engine(sink, discovery=True)
    try:
        h = engine.add_magnet(ident, entry.magnet + "&tr=" + TRACKER, sink.root)
        handshake = {b"m": {b"ut_metadata": 3}, b"metadata_size": len(info)}
        with _peer(engine.session.listen_port(), ident, b"f" * 20, handshake) as (sock, stream, extensions):
            assert lt.bdecode(_receive_extension(stream, 3)) == {b"msg_type": 0, b"piece": 0}
            response = lt.bencode({b"msg_type": 1, b"piece": 0, b"total_size": len(info)}) + info
            _send_extension(sock, extensions[b"ut_metadata"], response)
            _until(lambda: h.status().has_metadata, engine)
            assert h.status().total_payload_download == 0
            assert engine.accept_metadata(ident, entry)
        cached = torrent_cache_path(sink.root, entry)
        assert not list(lt.torrent_info(cached.read_bytes()).trackers())
    finally:
        engine.close()


def test_failed_wss_metadata_stays_payload_blocked_until_removed(data_root):
    config, entry, source, metadata = _native_fixture(data_root / "wrong-name", "unexpected.parquet")
    sink = loopback_config(data_root / "sink")
    sender = local_engine(config)
    engine = local_engine(sink, discovery=True)
    try:
        seed = sender.add(entry.info_hash, metadata, source.parent, recheck=True, upload_only=True)
        _until(lambda: seed.status().is_seeding, sender)
        h = engine.add_magnet(entry.info_hash, entry.magnet + "&tr=" + TRACKER, sink.root)
        _connect(sender, engine, lambda: h.status().has_metadata)
        with pytest.raises(FQDBError, match="does not match"):
            engine.accept_metadata(entry.info_hash, entry)
        assert h.status().total_payload_download == 0
        assert not torrent_cache_path(sink.root, entry).exists()
        assert engine.session.get_settings()["close_redundant_connections"]
        engine.remove(entry.info_hash)
        assert engine.session.get_settings()["close_redundant_connections"]
    finally:
        engine.close()
        sender.close()
