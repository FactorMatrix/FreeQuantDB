"""Verify default P2P sharing, unlimited upload, unified settings, and multi-node relay."""

from __future__ import annotations

import json
import random
import subprocess
import sys
from pathlib import Path

import libtorrent as lt

import fqdb
from fqdb.backend.repositories.metadata import Store
from fqdb.backend.spring import _command
from fqdb.bt.torrents import create_metadata, torrent_cache_path
from fqdb.catalog.magnet import MagnetCatalog, package_path
from fqdb.config import DEFAULT_UPLOAD_LIMIT, Config
from fqdb.publish.catalog import export_public_catalog
from fqdb.service.client import Client
from fqdb.util import sha256
from gateway_helpers import gateway_session, loopback_config
from test_contracts import setup_store
from test_gateway_autosync import share_ready
from test_gateway_lifecycle import shutdown, stopped, wait_for
from test_priority_e2e import add, native_session

SCOPE = "cn/stock/base/1d"


def _cli(root, *args):
    result = subprocess.run(
        [sys.executable, "-m", "fqdb", "-d", str(root), *map(str, args)],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return json.loads(result.stdout)


def _java_cli(root, *args):
    result = subprocess.run(
        [*_command(), "-d", str(root), *map(str, args)],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return json.loads(result.stdout)


def test_fresh_defaults_unlimited_and_existing_preferences_preserved(data_root):
    assert DEFAULT_UPLOAD_LIMIT == 0

    fresh = Client(loopback_config(data_root / "SYNTHETIC-fresh").root)
    try:
        defaults = fresh.config.read()
        assert defaults["auto_seed"] is True
        assert defaults["upload_limit"] == 0
        assert defaults["download_limit"] == 0

        _, lease = fresh.open_gateway()
        assert lease["auto_seed"] is True

        status = fresh.get("/api/status")
        assert status["provider"] is True
        assert status["settings"]["upload_limit"] == 0
        assert status["effective_upload_limit"] == 0
        assert status["management"]["priority"]["global_upload_limit"] == 0
    finally:
        shutdown(fresh)

    # Simulate an existing user root with an explicit 500 KB/s limit and paused sharing.
    existing_root = loopback_config(data_root / "SYNTHETIC-existing").root
    config_file = existing_root / ".state/config.json"
    saved = json.loads(config_file.read_text(encoding="utf-8"))
    saved["upload_limit"] = 500_000
    saved["auto_seed"] = False
    config_file.write_text(json.dumps(saved), encoding="utf-8")

    existing = Client(existing_root)
    try:
        loaded = Config(existing_root).ensure().read()
        assert loaded["upload_limit"] == 500_000
        assert loaded["auto_seed"] is False

        _, lease = existing.open_gateway()
        assert lease["auto_seed"] is False

        status = existing.get("/api/status")
        assert status["provider"] is False
        assert status["settings"]["upload_limit"] == 500_000
        assert status["effective_upload_limit"] == 500_000
        assert status["management"]["priority"]["global_upload_limit"] == 500_000
    finally:
        shutdown(existing)


def test_web_cli_java_cli_and_python_sdk_share_unified_rate_limit_and_sharing_state(data_root):
    store, _, _ = setup_store(data_root / "SYNTHETIC-unified")
    loopback_config(store.root)
    fqdb.init(store.root)
    client = Client(store.root)
    seeded_id = store.entries()[0].info_hash
    try:
        wait_for(lambda: share_ready(client, seeded_id))

        def assert_consistent(expected_upload, expected_download=0, expected_sharing=True):
            cfg = client.config.read()
            status = client.get("/api/status")
            runtime = client.get("/api/console/runtime")
            sdk_status = fqdb.provider.status()
            assert cfg["upload_limit"] == expected_upload
            assert cfg["download_limit"] == expected_download
            assert cfg["auto_seed"] is expected_sharing
            assert status["provider"] is expected_sharing
            assert status["effective_upload_limit"] == expected_upload
            assert status["management"]["priority"]["global_upload_limit"] == expected_upload
            assert runtime["provider"] is expected_sharing
            assert runtime["effective_upload_limit"] == expected_upload
            assert sdk_status["provider"] is expected_sharing
            assert sdk_status["settings"]["upload_limit"] == expected_upload
            assert sdk_status["priority"]["global_upload_limit"] == expected_upload

        # 1. Default state: unlimited upload, background sharing active.
        assert_consistent(0, 0, True)

        # 2. Python SDK configures an official-seeder style 8 MB/s limit via the same API.
        updated = fqdb.settings(upload_limit=8_000_000)
        assert updated["upload_limit"] == 8_000_000
        assert_consistent(8_000_000, 0, True)

        # 3. Python CLI updates both upload and download limits in B/s.
        cli_updated = _cli(store.root, "settings", "--upload-limit", "6000000", "--download-limit", "12000000")
        assert cli_updated["upload_limit"] == 6_000_000
        assert cli_updated["download_limit"] == 12_000_000
        assert_consistent(6_000_000, 12_000_000, True)

        # 4. Standalone Java CLI updates upload limit through the same backend path.
        java_updated = _java_cli(store.root, "settings", "--upload-limit", "7000000")
        assert java_updated["upload_limit"] == 7_000_000
        assert_consistent(7_000_000, 12_000_000, True)

        # 5. Web HTTP action resets back to unlimited (0).
        client.call("settings", {"upload_limit": 0, "download_limit": 0})
        assert_consistent(0, 0, True)

        # 6. User pauses sharing -> stops live uploads and survives service restart.
        fqdb.provider.stop()
        wait_for(lambda: client.get("/api/status")["transfers"] == [])
        assert_consistent(0, 0, False)

        shutdown(client)
        wait_for(lambda: stopped(client))
        offline = _cli(store.root, "status")
        assert offline["service_running"] is False
        assert offline["provider"] is False
        assert offline["provider_configured"] is False

        client.ensure()
        assert_consistent(0, 0, False)
        assert client.get("/api/status")["transfers"] == []

        # 7. Re-enable sharing -> resumes seeding and persists across restart.
        client.call("provider_start", {"auto": True})
        wait_for(lambda: share_ready(client, seeded_id))
        assert_consistent(0, 0, True)
    finally:
        shutdown(client)


def test_post_download_continuous_seeding_restart_recovery_and_relay_after_origin_stops(data_root):
    # Official origin uses the exact same upload_limit mechanism (e.g. 8 MB/s).
    origin_store, _, _ = setup_store(data_root / "SYNTHETIC-origin")
    loopback_config(origin_store.root).update(upload_limit=8_000_000)
    entry = origin_store.entries()[0]
    expected_bytes = (origin_store.root / entry.file).read_bytes()
    catalog_dir = data_root / "SYNTHETIC-public-catalog"
    export_public_catalog(origin_store, catalog_dir, period=entry.period)

    origin = Client(origin_store.root)
    node_a = Client(loopback_config(data_root / "SYNTHETIC-node-a").root)
    node_b = Client(loopback_config(data_root / "SYNTHETIC-node-b").root)
    try:
        origin_status = origin.call("provider_start")
        assert origin_status["settings"]["upload_limit"] == 8_000_000
        wait_for(lambda: share_ready(origin, entry.info_hash))

        # Node A uses fresh default settings (auto_seed=True, upload_limit=0).
        node_a.call("source", {"source": str(catalog_dir)})
        node_a.call("peers_add", {"ip": "127.0.0.1", "port": origin_status["listen_port"]})
        with gateway_session(node_a):
            job = node_a.call(
                "sync",
                {"scope": entry.scope, "start_date": entry.trading_date, "end_date": entry.trading_date},
            )
            assert node_a.wait(job, timeout=35)["status"] == "complete"
            wait_for(lambda: share_ready(node_a, entry.info_hash))

        # Closing the gateway session must not interrupt Node A's continuous seeding.
        assert share_ready(node_a, entry.info_hash)
        btmeta_path = torrent_cache_path(node_a.config.root, entry)
        resume_path = node_a.config.root / ".state/state" / f"{entry.info_hash}.fastresume"
        wait_for(lambda: btmeta_path.is_file() and resume_path.is_file())
        btmeta_bytes = btmeta_path.read_bytes()
        btmeta_mtime = btmeta_path.stat().st_mtime_ns
        attempts_before = Store(node_a.config.root).tasks()[0]["attempts"]

        # Restart Node A: automatically recovers seeding without re-download or regenerating .btmeta.
        old_pid = node_a.endpoint()["pid"]
        shutdown(node_a)
        assert node_a.ensure()["pid"] != old_pid
        wait_for(lambda: share_ready(node_a, entry.info_hash))
        assert btmeta_path.read_bytes() == btmeta_bytes
        assert btmeta_path.stat().st_mtime_ns == btmeta_mtime
        assert Store(node_a.config.root).tasks()[0]["attempts"] == attempts_before
        assert node_a.get("/api/status")["effective_upload_limit"] == 0

        # Official origin goes offline completely; Node B still completes download from Node A.
        shutdown(origin)
        wait_for(lambda: stopped(origin))

        node_b.call("source", {"source": str(catalog_dir)})
        node_b.call("peers_add", {"ip": "127.0.0.1", "port": node_a.get("/api/status")["listen_port"]})
        job_b = node_b.call(
            "sync",
            {"scope": entry.scope, "start_date": entry.trading_date, "end_date": entry.trading_date},
        )
        assert node_b.wait(job_b, timeout=35)["status"] == "complete"
        assert (node_b.config.root / entry.file).read_bytes() == expected_bytes
        assert sha256(node_b.config.root / entry.file) == entry.sha256
        wait_for(lambda: share_ready(node_b, entry.info_hash))
    finally:
        for client in (node_b, node_a, origin):
            if client.endpoint() is not None:
                shutdown(client)


def test_complementary_piece_peers_complete_p2p_distribution_after_origin_disconnects(data_root):
    """Two peers hold complementary halves; after origin exits, peers and a third FQDB node complete 100%."""
    origin_dir = data_root / "SYNTHETIC-complementary-origin"
    origin_dir.mkdir()
    payload_size = 16 * 64 * 1024  # 1 MiB -> 16 pieces at 64 KiB each
    payload = origin_dir / "2026.parquet"
    expected = random.Random(20261229).randbytes(payload_size)
    payload.write_bytes(expected)
    identity, metadata = create_metadata(payload, piece_size=64 * 1024)
    info = lt.torrent_info(metadata)
    num_pieces = info.num_pieces()
    assert num_pieces == 16
    half = num_pieces // 2

    origin_session = native_session("127.0.0.1")
    peer_left_session = native_session("127.0.0.2")
    peer_right_session = native_session("127.0.0.3")
    node_c = Client(loopback_config(data_root / "SYNTHETIC-node-c").root)

    left_dir = data_root / "SYNTHETIC-peer-left"
    right_dir = data_root / "SYNTHETIC-peer-right"
    try:
        origin_handle = add(origin_session, info, origin_dir)
        wait_for(lambda: origin_handle.status().is_seeding)

        left_handle = add(peer_left_session, info, left_dir)
        right_handle = add(peer_right_session, info, right_dir)
        # Assign strictly disjoint halves: left gets [0..half-1], right gets [half..num_pieces-1].
        left_handle.prioritize_pieces([4] * half + [0] * (num_pieces - half))
        right_handle.prioritize_pieces([0] * half + [4] * (num_pieces - half))
        left_handle.connect_peer(("127.0.0.1", origin_session.listen_port()))
        right_handle.connect_peer(("127.0.0.1", origin_session.listen_port()))

        wait_for(lambda: all(left_handle.have_piece(i) for i in range(half)), timeout=25)
        wait_for(lambda: all(right_handle.have_piece(i) for i in range(half, num_pieces)), timeout=25)
        assert not left_handle.status().is_seeding
        assert not right_handle.status().is_seeding

        # Disconnect and tear down the official origin completely.
        origin_session.remove_torrent(origin_handle)
        origin_session.pause()
        origin_session = None

        # Publish the magnet descriptor to Node C's catalog.
        MagnetCatalog(node_c.config.root).write_publication(
            SCOPE,
            {
                "schema_version": 6,
                "name": "Synthetic complementary P2P fixture",
                "fields": ["instrument", "trading_date"],
                "instrument_column": "instrument",
                "time_column": "trading_date",
            },
            "2026",
            {
                "start_date": "2026-01-01",
                "end_date": "2026-12-31",
                "rows": 1,
                "instruments": 1,
                "data_days": 1,
                "size_bytes": payload_size,
                "daily_rows": {"2026-01-05": 1},
                "magnet": "magnet:?xt=urn:btih:" + identity,
            },
        )
        node_c.call("peers_add", {"ip": "127.0.0.2", "port": peer_left_session.listen_port()})
        node_c.call("peers_add", {"ip": "127.0.0.3", "port": peer_right_session.listen_port()})

        # Allow the two complementary peers to exchange missing halves with each other and serve Node C.
        left_handle.prioritize_pieces([4] * num_pieces)
        right_handle.prioritize_pieces([4] * num_pieces)
        left_handle.connect_peer(("127.0.0.3", peer_right_session.listen_port()))
        right_handle.connect_peer(("127.0.0.2", peer_left_session.listen_port()))

        job = node_c.call("download_package", {"catalog_path": package_path(SCOPE, "2026")})
        assert job["task_ids"] == [identity]
        assert node_c.wait(job, timeout=35)["status"] == "complete"

        # Both peers and Node C all completed 100% purely from complementary P2P pieces without origin.
        wait_for(lambda: left_handle.status().is_seeding and right_handle.status().is_seeding, timeout=25)
        recorded, _ = Store(node_c.config.root).active()[0]
        assert recorded.info_hash == identity
        assert (node_c.config.root / recorded.file).read_bytes() == expected
        wait_for(lambda: share_ready(node_c, identity), timeout=25)
    finally:
        if node_c.endpoint() is not None:
            shutdown(node_c)
        if origin_session is not None:
            origin_session.pause()
        peer_left_session.pause()
        peer_right_session.pause()
