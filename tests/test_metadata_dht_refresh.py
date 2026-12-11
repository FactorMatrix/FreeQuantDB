"""Native DHT discovery when an existing peer also lacks the torrent metadata."""
import time
from dataclasses import replace

import libtorrent as lt

from bt_peer_fixtures import LOCAL_DHT_OPTIONS, LOCAL_TRACKER, isolated_dht_engine
from fqdb.backend.spring import manage
from fqdb.util import sha256
from gateway_helpers import loopback_config
from test_magnet_metadata import _native_fixture, _until


def test_magnet_finds_late_seed_while_connected_to_another_magnet(data_root):
    src, entry, file, torrent = _native_fixture(data_root / "seed", "2005.parquet")
    client = loopback_config(data_root / "receive")
    idle = loopback_config(data_root / "idle")
    entry = replace(entry, magnet=entry.magnet + "&tr=" + LOCAL_TRACKER)
    router = lt.session(LOCAL_DHT_OPTIONS | {
        "dht_bootstrap_nodes": "", "listen_interfaces": "127.0.0.1:0", "enable_dht": True,
        "alert_mask": int(lt.alert.category_t.dht_notification),
    })
    receiver = isolated_dht_engine(client, router, "127.0.0.2:0")
    other = isolated_dht_engine(idle, router, "127.0.0.3:0", discovery=False)
    source = isolated_dht_engine(src, router, "127.0.0.4:0")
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
        seed = source.add(identity, torrent, file.parent, upload_only=True, recheck=True, magnet=entry.magnet)
        _until(lambda: seed.status().is_seeding and source.session.listen_port() in announced_ports(),
               receiver, other, source)
        assert handle.status().num_peers > 0
        assert not handle.status().has_metadata

        def tick():
            receiver.connect([])
            return handle.status().has_metadata

        _until(tick, receiver, other, source, timeout=45)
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


def test_dht_refresh_bounds_concurrent_magnets_and_leaves_connected_downloads_alone():
    rows = [{"id": f"waiting-{index:02}", "metadata_pending": True, "has_metadata": False,
             "peers": 1, "seeding": False, "retry_at": 15} for index in range(40)]
    rows += [
        {"id": "just-validated", "metadata_pending": True, "has_metadata": True, "peers": 1, "seeding": False},
        {"id": "verified", "metadata_pending": False, "has_metadata": True, "peers": 1, "seeding": False},
        {"id": "seed", "metadata_pending": False, "has_metadata": True, "peers": 0, "seeding": True},
    ]
    allowed_at = 0
    selected = []
    for now in range(15, 95):
        result = manage("bt.download_lookup", {
            "rows": rows, "now": now, "next": allowed_at, "retry": 15, "discovery": True,
        })
        assert result["retries"] == {}
        if result["announce"] is not None:
            selected.append(result["announce"])
            row = next(row for row in rows if row["id"] == result["announce"])
            row["retry_at"] = now + 15
            allowed_at = now + 2
        assert len(selected) == (now - 15) // 2 + 1
    assert len(set(selected)) == 40
    assert manage("bt.download_lookup", {
        "rows": rows, "now": 200, "next": allowed_at, "retry": 15, "discovery": False,
    })["announce"] is None
