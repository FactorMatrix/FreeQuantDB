"""Find a late downloader which can receive connections but cannot initiate one."""
import time
from unittest.mock import Mock

import libtorrent as lt
import pytest

from fqdb.bt.engine import Engine
from fqdb.bt.torrents import create_metadata
from gateway_helpers import loopback_config


def test_idle_seed_dials_late_magnet_downloader_via_dht(data_root, monkeypatch):
    monkeypatch.setattr("fqdb.bt.torrents.PUBLIC_TRACKERS", ())
    monkeypatch.setattr("fqdb.bt.torrents.WEBTORRENT_TRACKERS", ())
    monkeypatch.setattr("fqdb.bt.engine.DHT_BOOTSTRAP_NODES", "")
    # Accelerate the product clock without changing libtorrent's own DHT timer.
    monkeypatch.setattr("fqdb.bt.engine.DHT_IDLE_SEED_LOOKUP_SECONDS", 2)
    monkeypatch.setattr("fqdb.bt.engine.DHT_LOOKUP_RETRY_SECONDS", 1)
    isolation = {
        "enable_lsd": False, "enable_upnp": False, "enable_natpmp": False,
        "enable_dht": True, "dht_bootstrap_nodes": "",
        "dht_restrict_routing_ips": False, "dht_restrict_search_ips": False,
        "dht_block_ratelimit": 1000,
    }
    native_session = lt.session
    router = native_session(isolation | {
        "listen_interfaces": "127.0.0.1:0", "alert_mask": int(lt.alert.category_t.dht_notification),
    })
    bootstrap = ("127.0.0.1", router.listen_port())

    def local_session(settings):
        session = native_session(settings | isolation)
        session.add_dht_node(bootstrap)
        return session

    monkeypatch.setattr(lt, "session", local_session)
    config = loopback_config(data_root / "source")
    sender = Engine(config.root, config.read() | {"listen": "127.0.0.2:0", "discovery": True})
    data = config.root / "test.parquet"
    data.write_bytes(b"synthetic file for reverse DHT discovery" * 500)
    identity, metadata = create_metadata(data)
    torrent = config.root / "test.btmeta"
    torrent.write_bytes(metadata)
    magnet = "magnet:?xt=urn:btih:" + identity
    receiver = None
    try:
        seed = sender.add(identity, torrent, config.root, recheck=True, upload_only=True)

        def wait_for(predicate):
            deadline = time.monotonic() + 30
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


def test_seed_refresh_is_budgeted_and_fair():
    engine = Engine.__new__(Engine)
    ids = [f"{i:040x}" for i in range(105)]
    engine.dht_seed_last_lookup = dict.fromkeys(ids, 0)
    engine.dht_seed_demand = {ids[-1]}
    engine.dht_next_seed_lookup = 0
    engine.handles = {identity: Mock() for identity in ids}
    for h in engine.handles.values():
        h.status.return_value.is_seeding = True
        h.status.return_value.num_peers = 0
    # A connected seed can refresh early when a downloader requests its hash.
    engine.handles[ids[-1]].status.return_value.num_peers = 1
    engine._refresh_seed_lookup(15)
    engine.handles[ids[-1]].force_dht_announce.assert_called_once()
    for second in range(45, 150):
        engine.dht_seed_demand.add(ids[-1])
        engine._refresh_seed_lookup(second)
        engine._refresh_seed_lookup(second + 0.1)
    counts = [h.force_dht_announce.call_count for h in engine.handles.values()]
    assert all(counts)
    assert sum(counts) == 106


@pytest.mark.parametrize(("discovery", "private"), [(False, False), (True, False), (True, True)])
def test_only_public_discoverable_seeds_renew_and_remove_clears_demand(data_root, monkeypatch, discovery, private):
    native = Mock()
    monkeypatch.setattr(lt, "session", lambda settings: native)
    config = loopback_config(data_root)
    engine = Engine(config.root, config.read() | {"discovery": discovery})
    source = config.root / "test.parquet"
    source.write_bytes(b"synthetic local seed")
    _, metadata = create_metadata(source)
    fields = lt.bdecode(metadata)
    if private:
        fields[b"info"][b"private"] = 1
    metadata = lt.bencode(fields)
    identity = str(lt.torrent_info(metadata).info_hashes().v1)
    torrent = config.root / "test.btmeta"
    torrent.write_bytes(metadata)
    engine.add(identity, torrent, config.root, upload_only=True, recheck=True)
    assert (identity in engine.dht_seed_last_lookup) == (discovery and not private)
    if identity in engine.dht_seed_last_lookup:
        handle = engine.handles[identity]
        handle.status.return_value.is_seeding = True
        handle.status.return_value.num_peers = 1
        engine._refresh_seed_lookup(engine.dht_seed_last_lookup[identity] + 60)
        handle.force_dht_announce.assert_not_called()
        engine.dht_seed_demand.add(identity)
    engine.remove(identity)
    assert identity not in engine.dht_seed_demand
    assert identity not in engine.dht_seed_last_lookup
    engine.add(identity, torrent, config.root, upload_only=True, recheck=True)
    assert (identity in engine.dht_seed_last_lookup) == (discovery and not private)
    assert not engine.dht_seed_demand
