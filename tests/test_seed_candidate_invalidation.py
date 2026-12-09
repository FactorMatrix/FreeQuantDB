"""Keep the native download handle alive until a fresh seed scan sees its new file."""

import os
import time

from fqdb.bt.torrents import torrent_cache_path
from fqdb.layout import runtime_path
from fqdb.publish.paths import immutable_file
from fqdb.backend.services.core import Owner
from gateway_helpers import loopback_config
from test_contracts import setup_store


def test_reconcile_keeps_promoted_download_while_seed_snapshot_is_stale(data_root):
    owner = Owner(loopback_config(data_root))
    try:
        owner.seeding.start_auto()
        owner.seeding.refresh_candidates()
        assert owner.seeding.status()["eligible"] == 0

        store, _, _ = setup_store(data_root)
        entry = store.entries()[0]
        identity = entry.info_hash
        final = immutable_file(data_root, entry)
        staging = runtime_path(data_root, "staging") / identity / final.name
        staging.parent.mkdir()
        os.link(final, staging)
        engine = owner.engine
        handle = engine.add(identity, torrent_cache_path(data_root, entry), staging.parent)
        deadline = time.monotonic() + 10
        while not handle.status().is_seeding:
            assert time.monotonic() < deadline, "Local synthetic file did not finish checking"
            time.sleep(0.02)

        # finish_file() invalidates the scan and promotes the live handle. tick()
        # immediately reconciles, before refresh_candidates() can run again.
        owner.seeding.storage_changed(identity)
        engine.promote(identity, staging, final)
        owner.seeding.reconcile()
        assert engine.handles.get(identity) == handle
        owner.seeding.refresh_candidates()
        owner.seeding.reconcile()
        assert engine.handles.get(identity) == handle
    finally:
        owner.close()
