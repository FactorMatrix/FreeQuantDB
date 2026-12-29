"""Local lossless archive aggregation, BT fallback on mismatch, seeding handoff, and automatic child cleanup."""

import json
from pathlib import Path
import time

import pytest

from fqdb.bt.torrents import torrent_cache_path, verify_pieces
from bt_peer_fixtures import validate_daily
from fqdb.catalog.magnet_manifest import (
    ROLLUP_FORMAT,
    ROLLUP_PIECE_SIZE,
    ROLLUP_PYARROW,
    dataset_path,
    package_path,
)
from fqdb.catalog.models import Entry
from fqdb.demo import market_frame, market_schema
from fqdb.layout import runtime_path
from fqdb.publish.catalog import export_public_catalog
from fqdb.publish.paths import immutable_file
from fqdb.publish.publisher import Publisher
from workbench_http import Resident, accept_fixture
from fqdb.backend.spring import wait_native_job
from fqdb.util import sha256
from gateway_helpers import loopback_config, wait_for
from test_contracts import DAYS, sample_frame, sample_schema
from test_magnet_catalog import install_mirror


@pytest.fixture
def rollup_pair(data_root):
    source = Resident(loopback_config(data_root / "SYNTHETIC-seed"))
    receiver = Resident(loopback_config(data_root / "SYNTHETIC-downloader"))
    try:
        schema = sample_schema()
        scope = f"{schema.id}/1d"
        source.store.register(schema)
        receiver.store.register(schema)
        publish = Publisher(source.store)
        children = [Entry(**e) for e in publish.publish(f"{schema.id}/1d", sample_frame())["entries"]]
        parent = Entry(**publish.aggregate(f"{schema.id}/1d", "month", "202611")["entries"][0])
        relative = package_path(scope, parent.period)
        catalog = source.store.root / "catalog"
        document = json.loads((catalog / relative).read_bytes())
        document.update(
            sha256=parent.sha256,
            rollup={
                "format": ROLLUP_FORMAT,
                "pyarrow": ROLLUP_PYARROW,
                "piece_size": ROLLUP_PIECE_SIZE,
                "inputs": [
                    {"period": e.period, "info_hash": e.info_hash, "sha256": e.sha256} for e in children
                ],
            },
        )
        descriptor = json.loads((catalog / dataset_path(scope)).read_bytes())
        descriptor["provided_range"] = {"start_date": "2026-01-01", "end_date": "2026-11-20"}
        document["daily_rows"]["2026-11-16"] = 0
        mirror = install_mirror(data_root / "SYNTHETIC-mirror", {relative: document}, descriptor)
        refreshed = receiver.client.call("source", {"source": str(mirror)})
        assert [row["info_hash"] for row in refreshed["packages"]] == [parent.info_hash]
        yield source, receiver, children, parent, relative, refreshed
    finally:
        receiver.close()
        source.close()


def candidates(receiver, options, refreshed):
    body = dict(options)
    if "scope" not in body and body.get("dataset"):
        body["scope"] = f"{body['dataset']}/{body['frequency']}" if body.get("frequency") else body["dataset"]
    return wait_native_job("subscriptions.packages", {
        "root": str(receiver.store.root), "body": body, "snapshot": refreshed,
    })["entries"]


def install_children(source, receiver, entries):
    for entry in entries:
        metadata = torrent_cache_path(receiver.store.root, entry)
        metadata.parent.mkdir(parents=True, exist_ok=True)
        metadata.write_bytes(torrent_cache_path(source.store.root, entry).read_bytes())
        sparse = Entry.from_magnet(entry.scope, entry.period, entry.magnet)
        accept_fixture(receiver.store, sparse, immutable_file(source.store.root, entry))


def wait_task(receiver, identity):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        task = receiver.store._storage("storage.task_get", id=identity)
        if task["status"] == "complete":
            return task
        assert task["status"] != "failed", task
        time.sleep(0.1)
    pytest.fail(str(receiver.store._storage("storage.task_get", id=identity)))


def connect_source(source, receiver):
    seed = source.client.call("provider_start", {})
    receiver.client.call("peers_add", {"ip": "127.0.0.1", "port": seed["listen_port"]})


@pytest.mark.parametrize("operation", ["package", "sync", "subscribe"])
def test_rollup_aggregates_locally_with_zero_download_and_cleans_children(rollup_pair, operation):
    source, receiver, children, parent, relative, refreshed = rollup_pair
    install_children(source, receiver, children)
    scope = {"scope": parent.scope}
    # Do NOT connect source: aggregation must succeed completely offline with 0 bytes downloaded.
    if operation == "package":
        result = receiver.client.call("download_package", {"catalog_path": relative})
        assert result["task_ids"] == []
        assert result["status"] == "complete"
        assert result["aggregated_count"] == 1
    elif operation == "sync":
        result = receiver.client.call("sync", scope)
        assert result["task_ids"] == []
        assert result["status"] == "complete"
        assert result["aggregated_count"] == 1
    else:
        options = scope | {"start_date": DAYS[0], "end_date": DAYS[1]}
        assert [entry["info_hash"] for entry in candidates(receiver, options, refreshed)] == [parent.info_hash]
        receiver.client.call("subscribe", options | {"download": True, "source": refreshed["source"]})
        wait_for(lambda: any(e.info_hash == parent.info_hash for e, _ in receiver.store.active()), timeout=15)
        assert receiver.store.tasks() == []
    file = immutable_file(receiver.store.root, parent)
    assert sha256(file) == parent.sha256
    metadata = torrent_cache_path(receiver.store.root, parent).read_bytes()
    validate_daily(metadata, parent, receiver.store.root)
    assert verify_pieces(metadata, file)
    assert receiver.client.call("catalog_verify_hash", {"catalog_path": relative}) == {
        "method": "sha256",
        "expected": parent.sha256,
        "actual": parent.sha256,
        "status": "verified",
        "execution_location": "local",
    }
    assert receiver.client.call("download_package", {"catalog_path": relative})["status"] == "complete"
    assert candidates(receiver, scope, refreshed) == []
    assert [p["info_hash"] for p in receiver.catalog.scan()["packages"]] == [parent.info_hash]
    # Redundant covered children must be automatically cleaned up after parent activation.
    active_ids = {e.info_hash for e, _ in receiver.store.active()}
    assert active_ids == {parent.info_hash}
    for child in children:
        assert not (receiver.store.root / child.file).exists()
        assert not immutable_file(receiver.store.root, child).exists()


@pytest.mark.parametrize("failure", ["missing_child", "mismatched_parent_hash"])
def test_unusable_inputs_fall_back_to_original_loopback_swarm(rollup_pair, failure):
    source, receiver, children, parent, relative, refreshed = rollup_pair
    if failure == "missing_child":
        install_children(source, receiver, children[:1])
    else:
        # Publish a divergent version of day 0 on a separate temp store so local children cover
        # every trading day with valid Parquets, but concatenating them produces a different sha256
        # than the official parent archive.
        alt = Resident(loopback_config(receiver.store.root.parent / "SYNTHETIC-alt"))
        try:
            schema = sample_schema()
            alt.store.register(schema)
            alt_frame = sample_frame()
            for col in ("open", "high", "low", "close"):
                alt_frame[col] = alt_frame[col] + 1.0
            alt_children = [Entry(**e) for e in Publisher(alt.store).publish(f"{schema.id}/1d", alt_frame)["entries"]]
            install_children(alt, receiver, [alt_children[0]])
            install_children(source, receiver, children[1:])
        finally:
            alt.close()
    connect_source(source, receiver)
    result = receiver.client.call("download_package", {"catalog_path": relative})
    assert result["task_ids"] == [parent.info_hash]
    task = wait_task(receiver, parent.info_hash)
    assert not task["metrics"].get("reconstructed")
    assert task["metrics"]["downloaded"] > 0
    assert sha256(immutable_file(receiver.store.root, parent)) == parent.sha256
    # Once the official parent completes and activates, strictly covered children are auto-cleaned.
    active_ids = {e.info_hash for e, _ in receiver.store.active()}
    assert active_ids == {parent.info_hash}
    for child in children:
        assert not (receiver.store.root / child.file).exists()


def test_aggregated_parent_can_seed_its_original_swarm(rollup_pair):
    source, receiver, children, parent, relative, refreshed = rollup_pair
    install_children(source, receiver, children)
    # Aggregate locally with 0 bytes downloaded from source.
    result = receiver.client.call("download_package", {"catalog_path": relative})
    assert result["task_ids"] == []
    assert result["status"] == "complete"
    assert sha256(immutable_file(receiver.store.root, parent)) == parent.sha256
    seed = receiver.client.call("provider_start", {})
    following = Resident(loopback_config(receiver.store.root.parent / "SYNTHETIC-following"))
    try:
        following.client.call("source", {"source": refreshed["source"]})
        following.client.call("peers_add", {"ip": "127.0.0.1", "port": seed["listen_port"]})
        following.client.call("download_package", {"catalog_path": relative})
        assert wait_task(following, parent.info_hash)["metrics"]["downloaded"] > 0
        assert sha256(immutable_file(following.store.root, parent)) == parent.sha256
    finally:
        following.close()


def test_exported_year_aggregates_from_local_months_and_cleans_children(data_root):
    source = Resident(loopback_config(data_root / "SYNTHETIC-author"))
    receiver = Resident(loopback_config(data_root / "SYNTHETIC-downloader"))
    try:
        dates = ["2010-01-04", "2010-02-08"]
        schema = market_schema(days=dates)
        schema.calendars["1d"] = ["2009-12-31", *dates, "2011-01-03"]
        source.store.register(schema)
        publisher = Publisher(source.store)
        publisher.publish(f"{schema.id}/1d", market_frame(days=dates))
        months = [
            Entry(**publisher.aggregate(f"{schema.id}/1d", "month", period, complete=True)["entries"][0])
            for period in ("201001", "201002")
        ]
        install_children(source, receiver, months)
        annual = Entry(**publisher.aggregate(f"{schema.id}/1d", "year", "2010", complete=True)["entries"][0])
        mirror = data_root / "SYNTHETIC-year-mirror"
        export_public_catalog(source.store, mirror)
        relative = package_path(f"{schema.id}/1d", annual.period)
        assert json.loads((mirror / "index.json").read_bytes())["packages"] == [relative]
        refreshed = receiver.client.call("source", {"source": str(mirror)})
        assert [p["info_hash"] for p in refreshed["packages"]] == [annual.info_hash]
        # Aggregate year locally from local months without connecting source (0 bytes downloaded).
        result = receiver.client.call("download_package", {"catalog_path": relative})
        assert result["task_ids"] == []
        assert result["status"] == "complete"
        assert sha256(immutable_file(receiver.store.root, annual)) == annual.sha256
        assert all(not (receiver.store.root / child.file).exists() for child in months)
        assert {e.info_hash for e, _ in receiver.store.active()} == {annual.info_hash}
    finally:
        receiver.close()
        source.close()


def test_cancel_archive_preserves_partial_and_prevents_activation(rollup_pair):
    source, receiver, children, parent, relative, _ = rollup_pair
    # Install only one child so local aggregation cannot satisfy the full parent and a BT task is queued.
    install_children(source, receiver, children[:1])
    partial = runtime_path(receiver.store.root, "staging") / parent.info_hash / Path(parent.file).name
    partial.parent.mkdir(parents=True)
    partial.write_bytes(b"synthetic partial")
    receiver.client.call("download_package", {"catalog_path": relative})
    receiver.client.call("task", {"id": parent.info_hash, "operation": "cancel"})
    receiver.client.call("shutdown")
    assert receiver.store._storage("storage.task_get", id=parent.info_hash)["status"] == "cancelled"
    assert all(e.info_hash != parent.info_hash for e, _ in receiver.store.active())
    assert partial.read_bytes() == b"synthetic partial"
    # Existing child must never be deleted when parent failed/cancelled.
    assert (receiver.store.root / children[0].file).is_file()


def test_plan_reports_only_explicit_period_states(rollup_pair):
    _, receiver, _, parent, _, _ = rollup_pair
    scope = {"scope": parent.scope}
    plan = receiver.client.call("plan", scope | {"start_date": "2026-11-16", "end_date": "2026-11-18"})
    assert plan["provided_range"] == {"start_date": "2026-01-01", "end_date": "2026-11-20"}
    assert plan["period_states"] == {"2026-11-16": "empty"}
    for day, expected in [
        ("2026-11-16", "empty"),
        ("2026-11-17", "no_data"),
        ("2026-11-19", "no_data"),
        ("2026-12-01", "no_data"),
    ]:
        assert (
            receiver.client.call("sync", scope | {"start_date": day, "end_date": day})["status"]
            == expected
        )


def test_declared_empty_day_within_an_archive_creates_no_transfer(data_root):
    from test_magnet_catalog import DATASET_BODY, SCOPE, description

    receiver = Resident(loopback_config(data_root / "SYNTHETIC-receiver"))
    scope = {"scope": "cn/stock/base/1d"}
    path = package_path(SCOPE, "202611")
    package = description("2026-11-12", "a", period="202611", data_days=2,
                          daily_rows={"2026-11-12": 1, "2026-11-14": 0, "2026-11-16": 1})
    package["daily_rows"]["2026-11-13"] = 0
    descriptor = DATASET_BODY
    try:
        mirror = install_mirror(data_root / "SYNTHETIC-mirror", {path: package}, descriptor)
        refreshed = receiver.client.call("source", {"source": str(mirror)})
        bounded = scope | {"start_date": "2026-11-13", "end_date": "2026-11-13"}
        plan = receiver.client.call("sync", bounded)
        assert plan["status"] == "empty" and plan["task_ids"] == []
        assert candidates(receiver, bounded, refreshed) == []
        for day, expected in [("2026-11-14", "empty"), ("2026-11-15", "no_data")]:
            result = receiver.client.call("sync", scope | {"start_date": day, "end_date": day})
            assert result["status"] == expected and result["task_ids"] == []
        mixed = receiver.client.call("plan", bounded | {"end_date": "2026-11-16"})
        assert [item["package"]["path"] for item in mixed["items"]] == [path]
    finally:
        receiver.close()
