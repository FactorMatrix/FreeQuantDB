"""On-demand hashes of the visible package and its current catalog identity."""

import json

import pytest

from fqdb.bt.torrents import torrent_cache_path
from fqdb.catalog.magnet import package_path
from fqdb.backend.repositories.metadata import Store
from fqdb.service.client import Client
from gateway_helpers import loopback_config
from fqdb.util import sha256
from test_contracts import setup_store


@pytest.fixture
def publication(data_root):
    store, _, _ = setup_store(data_root)
    entry = store.entries()[0]
    owner = Client(data_root)
    owner.config.update(auto_seed=False)
    owner.ensure()
    descriptor = package_path(entry.dataset + "/" + entry.frequency, entry.period)
    try:
        yield owner, entry, descriptor
    finally:
        owner.call("shutdown")


def check(owner, descriptor):
    return owner.call("catalog_verify_hash", {"catalog_path": descriptor})


def durable_snapshot(root):
    # SQLite uses this transient shared-memory index even for read-only WAL transactions.
    return {p: p.stat().st_mtime_ns for p in root.rglob("*") if p.is_file() and p.name != "index.sqlite3-shm"}


def test_current_manifest_hashes_visible_bytes_without_writing_evidence(publication):
    owner, entry, descriptor = publication
    path = owner.config.root / entry.file

    store = Store(owner.config.root)
    evidence = store._storage("inventory.verified")
    before = durable_snapshot(owner.config.root)
    assert check(owner, descriptor) == {
        "status": "verified", "method": "sha256", "actual": entry.sha256, "expected": entry.sha256,
        "execution_location": "local",
    }
    assert store._storage("inventory.verified") == evidence
    assert durable_snapshot(owner.config.root) == before
    # Replace the visible file without modifying the original immutable snapshot.
    path.unlink()
    path.write_bytes(b"changed visible bytes")
    assert check(owner, descriptor) == {
        "status": "mismatch", "method": "sha256", "actual": sha256(path), "expected": entry.sha256,
        "execution_location": "local",
    }
    path.unlink()
    assert check(owner, descriptor) == {"status": "missing", "method": None}
    assert "listen_port" not in owner.get("/api/status")


def test_missing_manifest_uses_only_the_current_original_metadata(publication):
    producer, entry, descriptor = publication
    root = producer.config.root
    package = root / "catalog" / descriptor
    description = json.loads(package.read_text())
    description.pop("sha256")
    package.write_text(json.dumps(description))
    receiver = Client(loopback_config(root / "synthetic-receiver"))
    receiver.config.update(auto_seed=False)
    try:
        local = receiver.config.root
        receiver.call("catalog_import", {"source": str(root / "catalog")})
        store = Store(local)
        path = local / entry.file
        path.parent.mkdir(parents=True, exist_ok=True)
        source = (root / entry.file).read_bytes()
        path.write_bytes(source)
        assert check(receiver, descriptor) == {"status": "unavailable", "method": None}
        metadata = torrent_cache_path(local, entry)
        metadata.parent.mkdir(parents=True, exist_ok=True)
        metadata.write_bytes(b"invalid torrent")
        assert check(receiver, descriptor) == {"status": "unavailable", "method": None}
        metadata.write_bytes(torrent_cache_path(root, entry).read_bytes())
        evidence = store._storage("inventory.verified")
        before = durable_snapshot(local)
        assert check(receiver, descriptor) == {"status": "verified", "method": "bt_pieces", "execution_location": "local"}
        assert store._storage("inventory.verified") == evidence
        assert durable_snapshot(local) == before
        path.write_bytes(source[:-1] + bytes([source[-1] ^ 1]))
        assert check(receiver, descriptor) == {"status": "mismatch", "method": "bt_pieces", "execution_location": "local"}
        assert path.read_bytes() == source[:-1] + bytes([source[-1] ^ 1])
        assert store.tasks() == [] and store.active() == [] and "listen_port" not in receiver.get("/api/status")
    finally:
        receiver.call("shutdown")
    # A catalog revision cannot inherit the installed version's rich SHA-256.
    data = json.loads(package.read_text())
    data["magnet"] = "magnet:?xt=urn:btih:" + "0" * 39 + "a"
    package.write_text(json.dumps(data))
    assert check(producer, descriptor) == {"status": "unavailable", "method": None}
