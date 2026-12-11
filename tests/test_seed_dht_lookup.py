"""Find a late downloader which can receive connections but cannot initiate one."""
import time

import libtorrent as lt

from bt_peer_fixtures import LOCAL_DHT_OPTIONS, LOCAL_TRACKER, isolated_dht_engine
from fqdb.backend.spring import manage
from fqdb.bt.torrents import create_metadata
from gateway_helpers import loopback_config


def test_idle_seed_dials_late_magnet_downloader_via_dht(data_root):
    isolation = LOCAL_DHT_OPTIONS | {"enable_dht": True, "dht_bootstrap_nodes": ""}
    native_session = lt.session
    router = native_session(isolation | {
        "listen_interfaces": "127.0.0.1:0", "alert_mask": int(lt.alert.category_t.dht_notification),
    })
    bootstrap = ("127.0.0.1", router.listen_port())

    def local_session(settings):
        session = native_session(settings | isolation)
        session.add_dht_node(bootstrap)
        return session

    config = loopback_config(data_root / "source")
    sender = isolated_dht_engine(config, router, "127.0.0.2:0")
    data = config.root / "test.parquet"
    data.write_bytes(b"synthetic file for reverse DHT discovery" * 500)
    identity, metadata = create_metadata(data)
    torrent = config.root / "test.btmeta"
    torrent.write_bytes(metadata)
    magnet = "magnet:?xt=urn:btih:" + identity + "&tr=" + LOCAL_TRACKER
    receiver = None
    try:
        seed = sender.add(identity, torrent, config.root, recheck=True, upload_only=True, magnet=magnet)

        def wait_for(predicate):
            deadline = time.monotonic() + 58
            while time.monotonic() < deadline:
                sender.poll()
                sender.connect([])
                if predicate():
                    return
                time.sleep(0.05)
            raise AssertionError("Expected loopback DHT transition did not occur")

        def router_saw_announce(port):
            return any(isinstance(a, lt.dht_announce_alert) and a.port == port and str(a.info_hash) == identity
                       for a in router.pop_alerts())

        wait_for(lambda: seed.status().is_seeding and router_saw_announce(sender.session.listen_port()))
        receiver = local_session({
            "listen_interfaces": "127.0.0.3:0",
            "enable_outgoing_tcp": False, "enable_outgoing_utp": False,
        })
        folder = data_root / "receiver"
        folder.mkdir()
        params = lt.parse_magnet_uri(magnet)
        params.save_path = str(folder)
        params.flags &= ~(lt.torrent_flags.paused | lt.torrent_flags.auto_managed)
        download = receiver.add_torrent(params)
        wait_for(lambda: router_saw_announce(receiver.listen_port()))
        wait_for(lambda: download.status().is_seeding)
        assert (folder / data.name).read_bytes() == data.read_bytes()
        assert download.status().total_payload_download == data.stat().st_size
        assert seed.status().total_payload_upload == data.stat().st_size
    finally:
        sender.close()
        if receiver is not None:
            receiver.pause()
        router.pause()


def test_seed_refresh_prioritizes_demand_and_does_not_starve_idle_hashes():
    rows = [{"id": f"{index:040x}", "last": 0, "demand": False} for index in range(105)]
    requested = rows[-1]
    requested["demand"] = True

    def select(now):
        return manage("bt.seed_lookup", {"rows": rows, "now": now, "idle": 45, "retry": 15})

    assert select(14) == {"check_at": 15.0, "selected": None}
    assert select(15)["selected"] == requested["id"]
    requested.update(last=15, demand=False)
    selected = set()
    for timestamp in range(45, 150):
        next_hash = select(timestamp)["selected"]
        selected.add(next_hash)
        next(row for row in rows if row["id"] == next_hash)["last"] = timestamp
    assert selected == {row["id"] for row in rows}
