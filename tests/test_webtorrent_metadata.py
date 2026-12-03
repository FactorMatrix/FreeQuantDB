"""Exercise the native metadata handoff with loopback peers and an isolated WSS tracker."""
from dataclasses import replace
from unittest.mock import patch

import libtorrent as lt
import pytest

from fqdb.bt.engine import Engine
from fqdb.bt.torrents import torrent_cache_path
from fqdb.layout import runtime_path
from fqdb.util import sha256, FQDBError
from gateway_helpers import loopback_config
from test_magnet_metadata import _connect, _native_fixture, _until

TRACKER = "wss://127.0.0.1:1/announce"


@pytest.fixture
def local_discovery(monkeypatch):
    monkeypatch.setattr("fqdb.bt.engine.DHT_BOOTSTRAP_NODES", "")
    monkeypatch.setattr("fqdb.bt.torrents.PUBLIC_TRACKERS", ())
    monkeypatch.setattr("fqdb.bt.torrents.WEBTORRENT_TRACKERS", ())
    native = lt.session

    def create(settings):
        return native(settings | {"enable_dht": False, "enable_lsd": False})

    monkeypatch.setattr(lt, "session", create)


def test_verified_wss_handle_keeps_its_peer_and_resumes_after_restart(data_root, local_discovery):
    source_config, entry, source, metadata = _native_fixture(
        data_root / "source", "2005.parquet", size=2 * 1024 * 1024
    )
    client = loopback_config(data_root / "receiver")
    opts = client.read() | {"discovery": True}
    entry = replace(entry, magnet=entry.magnet + "&tr=" + TRACKER)
    sender = Engine(source_config.root, source_config.read() | {"upload_limit": 128 * 1024})
    receiver = Engine(client.root, opts)
    try:
        if not receiver.has_webtorrent:
            pytest.skip("native libtorrent does not expose WebTorrent")
        ident = entry.info_hash
        staged = runtime_path(client.root, "staging") / ident
        seed = sender.add(ident, metadata, source.parent, recheck=True, upload_only=True)
        _until(lambda: seed.status().is_seeding, sender)
        handle = receiver.add_magnet(ident, entry.magnet, staged)
        assert not receiver.session.get_settings()["close_redundant_connections"]
        _connect(sender, receiver, lambda: handle.status().has_metadata)
        assert handle.status().total_payload_download == 0
        assert handle.flags() & lt.torrent_flags.upload_mode
        assert receiver.accept_metadata(ident, entry)
        assert receiver.handles[ident] == handle
        assert receiver.metadata_audit[ident]["payload_before_validation"] == 0
        cached = torrent_cache_path(client.root, entry)
        assert lt.torrent_info(cached.read_bytes()).info_section() == lt.torrent_info(metadata.read_bytes()).info_section()
        # No new peer injection after the metadata exchange.
        _until(lambda: handle.status().num_pieces > 0, sender, receiver)
        assert receiver.session.get_settings()["close_redundant_connections"]
        assert not handle.status().is_seeding
        receiver.close()
        assert (runtime_path(client.root, "state") / (ident + ".fastresume")).exists()
        receiver = Engine(client.root, opts)
        sender.session.apply_settings({"upload_rate_limit": 0})
        restored = receiver.add(ident, cached, staged, magnet=entry.magnet)
        _connect(sender, receiver, lambda: restored.status().is_seeding, timeout=20)
        assert sha256(staged / source.name) == sha256(source)
    finally:
        if receiver.session is not None:
            receiver.close()
        sender.close()


@pytest.mark.parametrize("original", [True, False])
def test_overlapping_pending_wss_jobs_restore_prior_session_setting(data_root, local_discovery, original):
    c = loopback_config(data_root)
    engine = Engine(c.root, c.read() | {"discovery": True})
    native = engine.session
    native.apply_settings({"close_redundant_connections": original})
    def add(mark):
        identity = mark * 40
        return engine.add_magnet(identity, f"magnet:?xt=urn:btih:{identity}&tr={TRACKER}", c.root)
    try:
        if not engine.has_webtorrent:
            pytest.skip("native libtorrent does not expose WebTorrent")
        first = add("a")
        assert add("a") == first
        add("b")
        engine.remove("a" * 40)
        assert not native.get_settings()["close_redundant_connections"]
        engine.remove("b" * 40)
        assert native.get_settings()["close_redundant_connections"] == original
        with patch.object(type(native), "add_torrent", side_effect=RuntimeError("synthetic add failure")):
            with pytest.raises(RuntimeError, match="synthetic add failure"):
                add("c")
        assert not engine.rtc_metadata and native.get_settings()["close_redundant_connections"] == original
        add("d")
    finally:
        engine.close()
    assert native.get_settings()["close_redundant_connections"] == original


def test_private_metadata_discards_undeclared_wss_and_older_bindings_keep_normal_path(data_root, local_discovery):
    config, entry, _, metadata = _native_fixture(data_root / "private", "2005.parquet")
    native = lt.bdecode(metadata.read_bytes())
    native[b"info"][b"private"] = 1
    ident = str(lt.torrent_info(native).info_hashes().v1)
    entry = replace(entry, info_hash=ident, magnet="magnet:?xt=urn:btih:" + ident)
    engine = Engine(config.root, config.read() | {"discovery": True})
    try:
        with patch("fqdb.bt.torrents.WEBTORRENT_TRACKERS", (TRACKER,)):
            h = engine.add_magnet(ident, entry.magnet, config.root)
            assert h.set_metadata(lt.bencode(native[b"info"])) is not False
            _until(lambda: h.status().has_metadata, engine)
            assert engine.accept_metadata(ident, entry)
            assert engine.handles[ident] != h
            assert not list(lt.torrent_info(torrent_cache_path(config.root, entry).read_bytes()).trackers())
            assert not engine.handles[ident].trackers()
        engine.has_webtorrent = False
        old = "f" * 40
        engine.add_magnet(old, "magnet:?xt=urn:btih:" + old + "&tr=" + TRACKER, config.root)
        assert engine.session.get_settings()["close_redundant_connections"]
        assert old not in engine.rtc_metadata
    finally:
        engine.close()


def test_failed_wss_metadata_stays_payload_blocked_until_removed(data_root, local_discovery):
    config, entry, _, metadata = _native_fixture(data_root / "wrong-name", "unexpected.parquet")
    engine = Engine(config.root, config.read() | {"discovery": True})
    try:
        h = engine.add_magnet(entry.info_hash, entry.magnet + "&tr=" + TRACKER, config.root)
        h.set_metadata(bytes(lt.torrent_info(metadata.read_bytes()).info_section()))
        _until(lambda: h.status().has_metadata, engine)
        with pytest.raises(FQDBError, match="does not match"):
            engine.accept_metadata(entry.info_hash, entry)
        assert h.flags() & lt.torrent_flags.upload_mode
        assert h.status().total_payload_download == 0
        assert not torrent_cache_path(config.root, entry).exists()
        assert engine.session.get_settings()["close_redundant_connections"]
        engine.remove(entry.info_hash)
        assert engine.session.get_settings()["close_redundant_connections"]
    finally:
        engine.close()
