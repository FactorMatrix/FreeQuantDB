from types import SimpleNamespace

import libtorrent as lt
import pytest

from fqdb.bt.engine import Engine
from fqdb.bt import torrents


BARE = "magnet:?xt=urn:btih:" + "a" * 40 + "&dn=2025.parquet"
WSS = ("wss://tracker.openwebtorrent.com", "wss://tracker.webtorrent.dev")


def test_webtorrent_discovery_keeps_original_magnet_and_infohash(monkeypatch):
    monkeypatch.setattr(torrents, "WEBTORRENT_TRACKERS", WSS)
    params = torrents.parse_magnet(BARE)
    identity = str(params.info_hashes.v1)
    assert not params.trackers
    Engine.prepare(SimpleNamespace(discovery=True), params)
    assert str(params.info_hashes.v1) == identity
    assert params.trackers == list(torrents.PUBLIC_TRACKERS + WSS)
    assert params.tracker_tiers == list(range(len(params.trackers)))
    # Restarting with these tracker hints is idempotent. The catalog still has the bare magnet.
    original = list(params.trackers)
    Engine.prepare(SimpleNamespace(discovery=True), params)
    assert params.trackers == original
    assert not torrents.parse_magnet(BARE).trackers
    Engine.prepare(SimpleNamespace(discovery=False), params)
    assert not params.trackers and not params.tracker_tiers


@pytest.mark.parametrize("embedded", [False, True])
def test_cached_default_trackers_gain_separate_signaling_tiers(monkeypatch, embedded):
    monkeypatch.setattr(torrents, "WEBTORRENT_TRACKERS", WSS)
    params = lt.add_torrent_params()
    if embedded:
        info = {b"name": b"2025.parquet", b"length": 1, b"piece length": 16384, b"pieces": b"x" * 20}
        params.ti = lt.torrent_info({b"info": info, b"announce-list": [[u.encode()] for u in torrents.PUBLIC_TRACKERS]})
    else:
        params.trackers = list(torrents.PUBLIC_TRACKERS)
        params.tracker_tiers = [2, 4]
    Engine.prepare(SimpleNamespace(discovery=True), params)
    assert params.trackers == list(torrents.PUBLIC_TRACKERS + WSS)
    assert params.tracker_tiers == ([0, 1, 2, 3] if embedded else [2, 4, 5, 6])


def test_webtorrent_discovery_respects_custom_or_private_trackers(monkeypatch):
    monkeypatch.setattr(torrents, "WEBTORRENT_TRACKERS", WSS)
    params = lt.add_torrent_params()
    params.trackers = ["wss://private.example/tracker"]
    Engine.prepare(SimpleNamespace(discovery=True), params)
    assert params.trackers == ["wss://private.example/tracker"]
    params.trackers = []
    info = {b"name": b"2025.parquet", b"length": 1, b"piece length": 16384, b"pieces": b"x" * 20, b"private": 1}
    params.ti = lt.torrent_info({b"info": info})
    Engine.prepare(SimpleNamespace(discovery=True), params)
    assert not params.trackers


@pytest.mark.parametrize("explicit", [torrents.PUBLIC_TRACKERS[0], WSS[0]])
def test_single_explicit_default_is_retained(monkeypatch, explicit):
    monkeypatch.setattr(torrents, "WEBTORRENT_TRACKERS", WSS)
    params = lt.add_torrent_params()
    params.trackers = [explicit]
    Engine.prepare(SimpleNamespace(discovery=True), params)
    assert params.trackers == [explicit]


def test_bare_link_falls_back_to_regular_trackers_on_older_libtorrent(monkeypatch):
    monkeypatch.setattr(torrents, "WEBTORRENT_TRACKERS", ())
    params = torrents.parse_magnet(BARE)
    Engine.prepare(SimpleNamespace(discovery=True), params)
    assert params.trackers == list(torrents.PUBLIC_TRACKERS)
