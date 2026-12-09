"""Synthetic loopback swarms, including a client with no FQDB metadata cache."""

from contextlib import ExitStack
import os
from pathlib import Path
import time

import libtorrent as lt
import pytest

from fqdb.bt.torrents import torrent_cache_path
from fqdb.layout import runtime_path
from fqdb.publish.paths import immutable_file
from fqdb.service.client import Client
from fqdb.backend.services.core import Owner
from fqdb.backend.repositories.metadata import Store
from gateway_helpers import gateway_session, loopback_config
from magnet_helpers import mirror
from test_contracts import setup_store


def wait_for(predicate, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.1)
    raise AssertionError("Synthetic BT transition did not finish")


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


def test_download_and_reseed_by_dht_without_peer_addresses(data_root, monkeypatch):
    monkeypatch.setattr("fqdb.bt.torrents.PUBLIC_TRACKERS", ())
    monkeypatch.setattr("fqdb.bt.torrents.WEBTORRENT_TRACKERS", ())
    publisher_root = data_root / "SYNTHETIC-publisher"
    store, _, _ = setup_store(publisher_root)
    entry = store.entries()[0]
    original = (publisher_root / entry.file).read_bytes()
    source = mirror(publisher_root)

    # Keep DHT on loopback while disabling the other discovery paths.
    native_session = lt.session
    local_dht = {
        "enable_lsd": False,
        "dht_restrict_routing_ips": False,
        "dht_restrict_search_ips": False,
        "dht_block_ratelimit": 1000,
    }
    router = native_session(
        local_dht
        | {
            "listen_interfaces": "127.0.0.1:0",
            "enable_dht": True,
            "enable_upnp": False,
            "enable_natpmp": False,
            "dht_bootstrap_nodes": "",
            "alert_mask": int(lt.alert.category_t.dht_notification),
        }
    )
    bootstrap = ("127.0.0.1", router.listen_port())
    restarted_listen = "127.0.0.4:0"

    def isolated_session(settings):
        if not settings.get("enable_dht"):
            return native_session(settings)
        settings = settings | local_dht | {"dht_bootstrap_nodes": ""}
        if settings["listen_interfaces"] == restarted_listen:
            # Require the new downloader to find and dial the restarted relay.
            settings.update(enable_outgoing_tcp=False, enable_outgoing_utp=False, enable_dht=False)
        session = native_session(settings)
        session.add_dht_node(bootstrap)
        return session

    monkeypatch.setattr(lt, "session", isolated_session)

    def start_node(stack, root, listen):
        config = loopback_config(root)
        config.update(listen=listen, discovery=True, max_retries=0)
        owner = Owner(config)
        stack.callback(owner.close)
        owner.start()
        owner.activate_background(explicit=True)
        return owner

    def seeding(owner):
        return any(row["id"] == entry.info_hash and row["seeding"] for row in owner.transfer_status())

    def enqueue(owner):
        owner.catalogs.add(str(source))
        package = owner.catalogs.plan(
            {
                "dataset": entry.dataset,
                "frequency": entry.frequency,
                "start_date": entry.trading_date,
                "end_date": entry.trading_date,
            },
            download=True,
        )
        assert package["task_ids"] == [entry.info_hash]

    def verify_download(owner):
        def finished():
            task = owner.store.task(entry.info_hash)
            return task if task["status"] in ("complete", "failed") else None

        task = wait_for(finished, timeout=35)
        assert task["status"] == "complete", task
        assert task["body"]["entry"]["magnet"] == entry.magnet
        assert task["metrics"]["metadata_validated"] and task["metrics"]["bt_pieces_verified"]
        assert (owner.config.root / entry.file).read_bytes() == original
        wait_for(lambda: seeding(owner))

    relay_root = data_root / "SYNTHETIC-relay"
    with ExitStack() as swarm:
        publisher = start_node(swarm, publisher_root, "127.0.0.2:0")
        relay = start_node(swarm, relay_root, "127.0.0.3:0")
        wait_for(lambda: seeding(publisher))
        enqueue(relay)
        verify_download(relay)

    # Let a fresh downloader look up the magnet before the relay comes back.
    router.pop_alerts()
    with ExitStack() as swarm:
        next_receiver = start_node(swarm, data_root / "SYNTHETIC-next", "127.0.0.5:0")
        enqueue(next_receiver)
        wait_for(
            lambda: any(
                isinstance(alert, lt.dht_announce_alert) and str(alert.info_hash) == entry.info_hash
                for alert in router.pop_alerts()
            )
        )
        relay = start_node(swarm, relay_root, restarted_listen)
        wait_for(lambda: seeding(relay))
        # The relay's local files can be ready before it joins the DHT.
        relay.engine.session.apply_settings({"enable_dht": True})
        verify_download(next_receiver)


def test_gateway_seeds_verified_files_without_resuming_an_interrupted_task(data_root):
    store, _, _ = setup_store(data_root)
    entry = store.entries()[0]
    identity = store.enqueue(entry)
    store.set_task(identity, status="checking")
    owner = Owner(loopback_config(data_root))
    owner.start()
    try:
        owner.activate_gateway()
        wait_for(lambda: identity in {row["id"] for row in owner.transfer_status()})
        runtime = owner.status()
        assert identity in {row["id"] for row in runtime["transfers"]}
        assert runtime["tasks"][0]["status"] == "paused"
        assert store.task(identity)["status"] == "checking"
        paused = owner.dispatch("provider_stop", {})
        assert paused["transfers"] == []
        assert paused["provision"]["eligible"] == len(store.active())
    finally:
        owner.close()


@pytest.mark.parametrize("damage", ["missing", "changed", "missing_metadata", "invalid_metadata"])
def test_gateway_reports_unusable_seed_and_never_overwrites_local_data(data_root, damage):
    store, _, _ = setup_store(data_root)
    entry = store.entries()[0]
    config = loopback_config(data_root)
    metadata = torrent_cache_path(data_root, entry)
    visible = data_root / entry.file
    if damage == "missing":
        visible.unlink()
        expected = "published_but_local_missing"
    elif damage == "changed":
        stat = visible.stat()
        visible.unlink()
        visible.write_bytes(b"S" * stat.st_size)
        os.utime(visible, ns=(stat.st_atime_ns, stat.st_mtime_ns))
        expected = "local_file_changed_or_unverified"
    elif damage == "missing_metadata":
        metadata.unlink()
        expected = "missing_torrent_metadata"
    else:
        metadata.write_bytes(b"SYNTHETIC damaged metadata")
        expected = "data_invalid"
    original = visible.read_bytes() if visible.exists() else None
    owner = Owner(config)
    owner.start()
    try:
        owner.activate_gateway()
        wait_for(
            lambda: any(
                issue["entry"]["info_hash"] == entry.info_hash and issue["reason"] == expected
                for issue in owner.status()["provision"]["issues"]
            )
        )
        status = owner.status()
        assert all(row["id"] != entry.info_hash for row in status["transfers"])
        assert (visible.read_bytes() if visible.exists() else None) == original
    finally:
        owner.close()
