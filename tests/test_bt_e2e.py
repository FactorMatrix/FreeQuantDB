"""Real loopback transfers of the current market format; no public peers."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
import time

import numpy as np
import pytest

from fqdb.bt.torrents import create, make_magnet, torrent_cache_path
from fqdb.catalog.models import Entry
from fqdb.publish.catalog import write_publication
from fqdb.schema.digest import logical_digest
from fqdb.service.client import Client
from fqdb.backend.repositories.metadata import Store
from fqdb.util import atomic_bytes, sha256
from gateway_helpers import loopback_config
from magnet_helpers import mirror
from test_contracts import DAYS, sample_frame, sample_schema


def until(fn, timeout=40):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = fn()
        if value:
            return value
        time.sleep(0.2)
    raise AssertionError("Timed out waiting for real service/BT state")


@pytest.fixture
def nodes(data_root):
    clients = [Client(data_root / name) for name in ("A", "B")]
    try:
        for c in clients:
            loopback_config(c.config.root)
            c.config.update(peer_timeout=8, max_retries=0)

        yield clients
    finally:
        for c in clients:
            if c.endpoint():
                c.call("shutdown")
        for c in clients:
            until(lambda: c.endpoint() is None, 20)


def prepare_publisher(client, data=None):
    from fqdb.publish.publisher import Publisher
    store = Store(client.config.root)
    store.register(sample_schema())
    path = client.config.root / ".state/imports/SYNTHETIC.csv"
    (sample_frame() if data is None else data).to_csv(path, index=False)
    result = Publisher(store).publish("cn/stock/base", "1d", path)
    client.call("provider_start", {"datasets": ["cn/stock/base/1d"]})
    until(lambda: len(client.get("/api/status")["transfers"]) == len(result["entries"]))
    return result


def connect(client, peer):
    port = peer.get("/api/status")["listen_port"]
    return client.call("peers_add", {"ip": "127.0.0.1", "port": port})


def large_daily_frame():
    rng = np.random.default_rng(731)
    row = sample_frame(days=[DAYS[0]]).iloc[:1]
    # The compact Parquet layout still needs several BT pieces for resume tests.
    data = row.loc[row.index.repeat(16_000)].reset_index(drop=True)
    data["instrument"] = [f"{100000 + i:06d}.SZ" for i in range(len(data))]
    data["open"] = rng.uniform(10, 100, len(data))
    data["high"] = data.open + 1
    data["low"] = data.open - 1
    data["close"] = data.open + 0.5
    data["amount"] = rng.uniform(1, 100000, len(data))
    return data


def test_resume_after_process_shutdown_and_pause_cancel(nodes):
    a, b = nodes
    prepare_publisher(a, large_daily_frame())
    a.call("settings", {"upload_limit": 128 * 1024})
    b.call("source", {"source": str(mirror(a.config.root))})
    connect(b, a)
    scope = {"dataset": "cn/stock/base", "frequency": "1d", "start_date": DAYS[0], "end_date": DAYS[0]}
    result = b.call("sync", scope)
    identity = result["task_ids"][0]
    until(
        lambda: any(t["id"] == identity and 0 < t["progress"] < 1 for t in b.get("/api/status")["tasks"]), 40
    )
    b.call("task", {"id": identity, "operation": "pause"})
    assert b.get("/api/status")["tasks"][0]["status"] == "paused"
    b.call("task", {"id": identity, "operation": "resume"})
    until(lambda: (b.config.root / f".state/state/{identity}.fastresume").exists(), 15)
    import os
    import signal

    os.kill(b.endpoint()["pid"], signal.SIGKILL)
    until(lambda: b.endpoint() is None)
    assert list((b.config.root / ".state/staging" / identity).glob("*.parquet"))
    a.call("settings", {"upload_limit": 0})
    b.call("task", {"id": identity, "operation": "resume"})
    assert b.wait({"task_ids": [identity]}, 50)["status"] == "complete"
    assert len(b.get("/api/status")["tasks"]) == 1 and len(Store(b.config.root).active()) == 1
    b.call("task", {"id": identity, "operation": "cancel"})
    assert Store(b.config.root).active()[0][0].info_hash == identity


def test_trusted_bytes_can_still_contain_invalid_market_records(nodes):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from fqdb.schema.market import arrow_schema

    a, b = nodes
    good = Entry(**prepare_publisher(a)["entries"][0])
    data = sample_frame(days=[DAYS[0]])
    data.loc[0, "high"] = -1
    directory = a.config.root / ".state/staging/SYNTHETIC-invalid-release"
    directory.mkdir()
    path = directory / Path(good.file).name
    pq.write_table(
        pa.Table.from_pandas(data, schema=arrow_schema(sample_schema(), "1d"), preserve_index=False),
        path,
        compression="zstd",
    )
    torrent = directory / path.with_suffix(".torrent").name
    identity = create(path, torrent)
    entry = replace(
        good,
        version=2,
        size=path.stat().st_size,
        sha256=sha256(path),
        info_hash=identity,
        magnet="",
        day_groups={DAYS[0]: [0]},
        daily_sources={DAYS[0]: logical_digest(data, sample_schema().for_frequency("1d"))},
    )
    entry = replace(entry, magnet=make_magnet(entry))
    store = Store(a.config.root)
    from workbench_http import accept_fixture
    atomic_bytes(torrent_cache_path(a.config.root, entry), torrent.read_bytes(), immutable=True)
    accept_fixture(store, entry, path)
    write_publication(store, entry, day_counts={DAYS[0]: len(data)})
    a.call("provider_start")
    until(lambda: any(t["id"] == identity and t["seeding"] for t in a.get("/api/status")["transfers"]))
    # Serve the synthetic invalid revision as a raw descriptor, without invoking
    # the publisher's quality gate on the intentionally malformed test input.
    from fqdb.catalog.magnet_manifest import package_path
    from fqdb.util import atomic_json
    import json
    catalog = mirror(a.config.root)
    relative = package_path("cn/stock/base/1d", entry.period)
    descriptor = json.loads((a.config.root / "catalog" / relative).read_text())
    assert descriptor["magnet"] == entry.magnet
    atomic_json(catalog / relative, descriptor)
    index = json.loads((catalog / "index.json").read_text())
    index["packages"] = [relative]
    atomic_json(catalog / "index.json", index)
    b.call("source", {"source": str(catalog)})
    connect(b, a)
    result = b.wait(
        b.call(
            "sync",
            {"dataset": "cn/stock/base", "frequency": "1d", "start_date": DAYS[0], "end_date": DAYS[0]},
        ),
        30,
    )
    assert result["status"] == "complete"
    assert result["tasks"][0]["metrics"]["bt_pieces_verified"]
    assert Store(b.config.root).active()[0][0].info_hash == identity
    report = b.call(
        "check",
        {
            "dataset": "cn/stock/base",
            "frequency": "1d",
            "start_date": DAYS[0],
            "end_date": DAYS[0],
            "deep": True,
        },
    )
    assert report["files"][0]["bt_pieces"] == "verified"
    assert report["files"][0]["quality"] == "invalid"
    assert any("OHLC" in reason for reason in report["files"][0]["reason"])
    repair = b.call("repair", {"report": report, "dry_run": True})
    assert repair["items"] == [] and repair["unrepairable_source_content"]


def test_public_catalog_download_activates_verified_bytes(nodes, data_root):
    from fqdb.publish.catalog import export_public_catalog

    producer, consumer = nodes
    entry = Entry(**prepare_publisher(producer)["entries"][0])
    source = data_root / "SYNTHETIC-PUBLIC"
    export_public_catalog(Store(producer.config.root), source, period=entry.period)
    consumer.call("source", {"source": str(source)})
    connect(consumer, producer)
    scope = {"dataset": entry.dataset, "frequency": entry.frequency,
             "start_date": entry.trading_date, "end_date": entry.trading_date}
    planned = consumer.call("sync", scope)
    assert planned["task_ids"] == [entry.info_hash]
    result = consumer.wait(planned, timeout=35)
    assert result["status"] == "complete", result
    task, = result["tasks"]
    assert task["metrics"]["bt_pieces_verified"] and task["metrics"]["metadata_validated"]
    assert task["metrics"]["payload_before_validation"] == 0 and task["metrics"]["downloaded"] > 0
    active, evidence = Store(consumer.config.root).active()[0]
    assert active.info_hash == entry.info_hash and active.size == entry.size
    assert evidence["verification"] == "bt" and sha256(consumer.config.root / active.file) == entry.sha256
    checked = consumer.call("check", scope | {"deep": True})
    report, = checked["files"]
    assert report["bt_pieces"] == "verified" and checked["summary"]["anomalies"] == 0
    consumer.call("provider_start", {"datasets": [f"{entry.dataset}/{entry.frequency}"]})
    until(lambda: any(t["seeding"] for t in consumer.get("/api/status")["transfers"]))
    assert consumer.get("/api/status")["provider"]
    assert not consumer.call("provider_stop")["provider"]
