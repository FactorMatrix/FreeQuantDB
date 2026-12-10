"""On-demand hashes of the visible package and its current catalog identity."""

import json

import pytest

from fqdb.bt.torrents import torrent_cache_path
from fqdb.catalog.magnet import package_path
from fqdb.config import Config
from fqdb.backend.services.core import Owner
from fqdb.util import FQDBError, sha256
from test_contracts import setup_store


@pytest.fixture
def publication(data_root):
    store, _, _ = setup_store(data_root)
    entry = store.entries()[0]
    owner = Owner(Config(data_root))
    descriptor = package_path(entry.dataset + "/" + entry.frequency, entry.period)
    try:
        yield owner, entry, descriptor
    finally:
        owner.close()


def check(owner, descriptor):
    return owner.dispatch("catalog_verify_hash", {"catalog_path": descriptor})


def durable_snapshot(root):
    # SQLite uses this transient shared-memory index even for read-only WAL transactions.
    return {p: p.stat().st_mtime_ns for p in root.rglob("*") if p.is_file() and p.name != "index.sqlite3-shm"}


def test_current_manifest_hashes_visible_bytes_without_writing_evidence(publication):
    owner, entry, descriptor = publication
    path = owner.store.root / entry.file

    evidence = owner.store.verified_versions()
    before = durable_snapshot(owner.store.root)
    assert check(owner, descriptor) == {
        "status": "verified", "method": "sha256", "actual": entry.sha256, "expected": entry.sha256,
    }
    assert owner.store.verified_versions() == evidence
    assert durable_snapshot(owner.store.root) == before
    # Replace the visible file without modifying the original immutable snapshot.
    path.unlink()
    path.write_bytes(b"changed visible bytes")
    assert check(owner, descriptor) == {
        "status": "mismatch", "method": "sha256", "actual": sha256(path), "expected": entry.sha256,
    }
    path.unlink()
    assert check(owner, descriptor) == {"status": "missing", "method": None}
    assert owner._engine is None


def test_missing_manifest_uses_only_the_current_original_metadata(publication):
    producer, entry, descriptor = publication
    root = producer.store.root
    package = root / "catalog" / descriptor
    description = json.loads(package.read_text())
    description.pop("sha256")
    package.write_text(json.dumps(description))
    receiver = Owner(Config(root / "synthetic-receiver"))
    try:
        local = receiver.store.root
        receiver.catalogs.import_local(root / "catalog")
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
        evidence = receiver.store.verified_versions()
        before = durable_snapshot(local)
        assert check(receiver, descriptor) == {"status": "verified", "method": "bt_pieces"}
        assert receiver.store.verified_versions() == evidence
        assert durable_snapshot(local) == before
        path.write_bytes(source[:-1] + bytes([source[-1] ^ 1]))
        assert check(receiver, descriptor) == {"status": "mismatch", "method": "bt_pieces"}
        assert path.read_bytes() == source[:-1] + bytes([source[-1] ^ 1])
        assert receiver.store.tasks() == [] and receiver.store.active() == [] and receiver._engine is None
    finally:
        receiver.close()
    # A catalog revision cannot inherit the installed version's rich SHA-256.
    data = json.loads(package.read_text())
    data["magnet"] = "magnet:?xt=urn:btih:" + "0" * 39 + "a"
    package.write_text(json.dumps(data))
    assert check(producer, descriptor) == {"status": "unavailable", "method": None}


@pytest.mark.parametrize("change", ["bytes", "catalog"])
def test_concurrent_replacement_requires_recheck(publication, monkeypatch, change):
    owner, _, descriptor = publication

    def replace_after_hash(path):
        digest = sha256(path)
        if change == "bytes":
            alternate = path.with_name("synthetic-replacement.parquet")
            alternate.write_bytes(path.read_bytes())
            alternate.replace(path)
        else:
            package = owner.store.root / "catalog" / descriptor
            data = json.loads(package.read_text())
            data["magnet"] = "magnet:?xt=urn:btih:" + "b" * 40
            package.write_text(json.dumps(data))
        return digest

    monkeypatch.setattr("fqdb.backend.services.catalogs.sha256", replace_after_hash)
    with pytest.raises(FQDBError, match="重新校验"):
        check(owner, descriptor)
