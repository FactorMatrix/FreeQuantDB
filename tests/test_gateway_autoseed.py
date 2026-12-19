"""Synthetic loopback swarms, including a client with no FQDB metadata cache."""

from pathlib import Path

import libtorrent as lt

from fqdb.bt.torrents import torrent_cache_path
from fqdb.layout import runtime_path
from fqdb.publish.paths import immutable_file
from fqdb.service.client import Client
from fqdb.backend.repositories.metadata import Store
from gateway_helpers import gateway_session, loopback_config, wait_for
from magnet_helpers import mirror
from test_contracts import setup_store


def download_magnet(root, magnet, port, filename, ip="127.0.0.1"):
    """Download the advertised magnet using an explicit loopback peer."""
    session = lt.session(
        {
            "listen_interfaces": f"[{ip}]:0" if ":" in ip else f"{ip}:0",
            "enable_dht": False,
            "enable_lsd": False,
            "enable_upnp": False,
            "enable_natpmp": False,
            "allow_multiple_connections_per_ip": True,
            "alert_mask": int(lt.alert.category_t.storage_notification),
        }
    )
    params = lt.parse_magnet_uri(magnet)
    params.trackers = []
    params.tracker_tiers = []
    params.flags |= lt.torrent_flags.override_trackers
    params.save_path = str(root)
    params.flags &= ~(lt.torrent_flags.paused | lt.torrent_flags.auto_managed)
    handle = session.add_torrent(params)
    try:
        handle.connect_peer((ip, port))
        wait_for(lambda: handle.status().is_seeding)
        assert handle.status().total_payload_download > 0
        # Native seeding can precede the disk thread writing the final file.
        session.pop_alerts()
        handle.flush_cache()
        wait_for(lambda: any(
            isinstance(alert, lt.cache_flushed_alert) and alert.handle == handle
            for alert in session.pop_alerts()
        ))
        return (root / filename).read_bytes()
    finally:
        session.remove_torrent(handle)
        session.pause()


def test_gateway_download_seeds_original_magnet_after_exit_and_restart(data_root):
    publisher = loopback_config(data_root / "SYNTHETIC-publisher")
    store, _, _ = setup_store(publisher.root)
    entry = store.entries()[0]
    filename = Path(entry.file).name
    original = (publisher.root / entry.file).read_bytes()
    receiver = loopback_config(data_root / "SYNTHETIC-receiver")
    a, b = Client(publisher.root), Client(receiver.root)
    try:
        origin = a.call("provider_start")
        b.call("source", {"source": str(mirror(publisher.root))})
        b.call("peers_add", {"ip": "127.0.0.1", "port": origin["listen_port"]})
        with gateway_session(b):
            running = b.endpoint()
            wait_for(lambda: b.get("/api/status")["provision"]["status"] == "no_data")
            result = b.wait(
                b.call(
                    "sync",
                    {
                        "dataset": entry.dataset,
                        "frequency": entry.frequency,
                        "start_date": entry.trading_date,
                        "end_date": entry.trading_date,
                    },
                ),
                30,
            )
            assert result["status"] == "complete", result
            assert result["tasks"][0]["id"] == entry.info_hash

        a.call("shutdown")
        wait_for(lambda: a.endpoint() is None)
        final = immutable_file(receiver.root, entry)
        resume = runtime_path(receiver.root, "state") / f"{entry.info_hash}.fastresume"
        staging = runtime_path(receiver.root, "staging") / entry.info_hash / filename
        wait_for(lambda: resume.is_file() and not staging.exists())
        assert final.samefile(receiver.root / entry.file)
        assert Path(lt.read_resume_data(resume.read_bytes()).save_path) == final.parent
        cached = lt.torrent_info(torrent_cache_path(receiver.root, entry).read_bytes())
        assert str(cached.info_hashes().v1) == entry.info_hash
        assert bytes(cached.info_section()) == bytes(
            lt.torrent_info(torrent_cache_path(publisher.root, entry).read_bytes()).info_section()
        )

        assert b.endpoint()["pid"] == running["pid"]
        with gateway_session(b):
            assert b.endpoint()["pid"] == running["pid"]
            assert b.get("/api/status")["provision"]["eligible"] == 1
        assert download_magnet(
            data_root / "SYNTHETIC-third-node", entry.magnet, b.get("/api/status")["listen_port"], filename
        ) == original

        b.call("shutdown")
        wait_for(lambda: b.endpoint() is None)
        with gateway_session(b):
            assert b.endpoint()["pid"] != running["pid"]
            status = wait_for(
                lambda: next(
                    (s for s in b.get("/api/status")["transfers"] if s["id"] == entry.info_hash and s["seeding"]),
                    None,
                )
            )
            assert status["progress"] == 1
            assert b.get("/api/status")["provider"]
        assert download_magnet(
            data_root / "SYNTHETIC-third-after-restart",
            entry.magnet,
            b.get("/api/status")["listen_port"],
            filename,
        ) == original
        recorded, _ = Store(receiver.root).active()[0]
        assert recorded.info_hash == entry.info_hash
    finally:
        for client in (a, b):
            if client.endpoint():
                client.call("shutdown")
            wait_for(lambda: client.endpoint() is None)
