"""Native DHT discovery when an existing peer also lacks the torrent metadata."""
import time

import libtorrent as lt

from fqdb.bt.engine import Engine
from fqdb.util import sha256
from gateway_helpers import loopback_config
from test_magnet_metadata import _native_fixture, _until


def test_magnet_finds_late_seed_while_connected_to_another_magnet(data_root, monkeypatch):
    src, entry, file, torrent = _native_fixture(data_root / "seed", "2005.parquet")
    client = loopback_config(data_root / "receive")
    idle = loopback_config(data_root / "idle")
    common = {
        "dht_bootstrap_nodes": "", "enable_lsd": False, "enable_upnp": False, "enable_natpmp": False,
        "dht_restrict_routing_ips": False, "dht_restrict_search_ips": False, "dht_block_ratelimit": 1000,
    }
    native = lt.session
    router = native(common | {"listen_interfaces": "127.0.0.1:0", "enable_dht": True,
                              "alert_mask": int(lt.alert.category_t.dht_notification)})
    bootstrap = ("127.0.0.1", router.listen_port())

    def isolated(settings):
        session = native(settings | common)
        if settings["enable_dht"]:
            session.add_dht_node(bootstrap)
        return session

    monkeypatch.setattr(lt, "session", isolated)
    monkeypatch.setattr("fqdb.bt.torrents.PUBLIC_TRACKERS", ())
    monkeypatch.setattr("fqdb.bt.torrents.WEBTORRENT_TRACKERS", ())
    monkeypatch.setattr("fqdb.bt.engine.DHT_LOOKUP_RETRY_SECONDS", 1)
    receiver = Engine(client.root, client.read() | {"listen": "127.0.0.2:0", "discovery": True})
    other = Engine(idle.root, idle.read() | {"listen": "127.0.0.3:0", "discovery": False})
    source = Engine(src.root, src.read() | {"listen": "127.0.0.4:0", "discovery": True})
    try:
        source.session.apply_settings({"enable_outgoing_tcp": False, "enable_outgoing_utp": False})
        identity = entry.info_hash
        dest = client.root / "incoming"
        handle = receiver.add_magnet(identity, entry.magnet, dest)
        other.add_magnet(identity, entry.magnet, idle.root)
        # Only this peer's address is supplied. The later seed can only be found via DHT.
        handle.connect_peer(("127.0.0.3", other.session.listen_port()))
        announced = set()

        def announced_ports():
            for alert in router.pop_alerts():
                if isinstance(alert, lt.dht_announce_alert) and str(alert.info_hash) == identity:
                    announced.add(alert.port)
            return announced

        _until(lambda: receiver.session.listen_port() in announced_ports() and handle.status().num_peers,
               receiver, other, source)
        # Allow libtorrent's one-off startup DHT lookup to finish with the seed still offline.
        start = time.monotonic()
        _until(lambda: time.monotonic() - start >= 6, receiver, other, source)
        assert not handle.status().has_metadata
        seed = source.add(identity, torrent, file.parent, upload_only=True, recheck=True)
        _until(lambda: seed.status().is_seeding and source.session.listen_port() in announced_ports(),
               receiver, other, source)
        assert handle.status().num_peers > 0
        assert not handle.status().has_metadata

        refreshed = []
        announce = lt.torrent_handle.force_dht_announce

        def record_refresh(self):
            if self == handle:
                refreshed.append(time.monotonic())
            return announce(self)

        monkeypatch.setattr(lt.torrent_handle, "force_dht_announce", record_refresh)

        def tick():
            receiver.connect([])
            return bool(refreshed) and handle.status().has_metadata

        _until(tick, receiver, other, source)
        assert handle.status().total_payload_download == 0
        assert receiver.accept_metadata(identity, entry)

        def complete():
            receiver.connect([])
            return receiver.handles[identity].status().is_seeding

        _until(complete, receiver, other, source)
        assert sha256(dest / file.name) == sha256(file)
        assert seed.status().total_payload_upload == file.stat().st_size
    finally:
        receiver.close()
        other.close()
        source.close()
        router.pause()


def test_dht_refresh_bounds_concurrent_magnets_and_leaves_connected_downloads_alone(data_root, monkeypatch):
    from unittest.mock import Mock

    monkeypatch.setattr(lt, "session", Mock())
    now = 0
    monkeypatch.setattr("fqdb.bt.engine.time.monotonic", lambda: now)
    config = loopback_config(data_root)
    engine = Engine(config.root, config.read() | {"discovery": True})

    def add(has_metadata):
        handle = Mock()
        handle.status.return_value = Mock(is_seeding=False, has_metadata=has_metadata, num_peers=1)
        identity = str(len(engine.handles))
        engine.handles[identity] = handle
        return identity

    pending = [add(False) for _ in range(40)]
    engine.metadata_pending.update(pending)
    verified = add(True)
    just_arrived = add(True)
    engine.metadata_pending.add(just_arrived)
    seed = add(False)
    engine.uploads.add(seed)
    engine.connect([])
    for now in range(15, 95):
        engine.connect([])
        # Repeated service ticks cannot cause a burst of native DHT traversals.
        engine.connect([])
        assert sum(h.force_dht_announce.call_count for h in engine.handles.values()) == (now - 15) // 2 + 1
    assert all(engine.handles[i].force_dht_announce.call_count == 1 for i in pending)
    assert all(not engine.handles[i].force_dht_announce.called for i in (verified, just_arrived, seed))
    engine.discovery = False
    now += 120
    engine.connect([])
    assert sum(h.force_dht_announce.call_count for h in engine.handles.values()) == 40
