from database_helpers import database_connection, register_entry, revisions
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
from types import SimpleNamespace

import pytest

from fqdb.backend.repositories.metadata import Store
from fqdb.catalog.models import Entry
from fqdb.config import Config
from fqdb.util import FQDBError
from test_contracts import setup_store


def magnet(source, identity):
    return Entry.from_magnet(
        source.dataset, source.frequency, source.period, f"magnet:?xt=urn:btih:{identity}"
    )


def test_sparse_identity_is_enriched_without_losing_its_local_slot(data_root):
    source, _, _ = setup_store(data_root / "producer")
    rich = source.entries()[0]
    target = Store(Config(data_root / "peer").ensure().root)
    older = register_entry(target, magnet(rich, "a" * 40))
    advertised = register_entry(target, magnet(rich, rich.info_hash))
    assert (older.version, advertised.version) == (1, 2)

    trusted = register_entry(target, rich)
    assert trusted.version == 2 and trusted.published_version == rich.version
    assert trusted.magnet == advertised.magnet
    assert register_entry(target, rich).to_dict() == trusted.to_dict()
    assert register_entry(target, advertised).to_dict() == trusted.to_dict()
    assert [e.info_hash for e in revisions(target, rich.key)] == [older.info_hash, rich.info_hash]
    assert [e.info_hash for e in target.entries()] == [rich.info_hash]
    assert target.entries(start_date="2099-01-03") == []

    alternate = magnet(rich, "f" * 40)
    with pytest.raises(FQDBError, match="immutable catalog version has conflicting hashes"):
        register_entry(target, replace(rich, info_hash=alternate.info_hash, magnet=alternate.magnet))
    with pytest.raises(FQDBError, match="Conflicting metadata"):
        register_entry(target, replace(rich, rows=rich.rows + 1))
    with pytest.raises(FQDBError, match="Conflicting metadata"):
        register_entry(target, replace(advertised, size=rich.size + 1))
    assert target._storage("inventory.by_hash", ids=[rich.info_hash])[rich.info_hash] == trusted.to_dict()


def test_concurrent_magnet_inserts_allocate_one_slot_per_distinct_hash(data_root):
    producer, _, _ = setup_store(data_root / "producer")
    reference = producer.entries()[0]
    target = Store(Config(data_root / "peer").ensure().root)
    values = [magnet(reference, digit * 40) for digit in "abcaabbc"]
    with ThreadPoolExecutor(max_workers=4) as pool:
        saved = list(pool.map(lambda entry: register_entry(target, entry), values))
    assert len({(e.info_hash, e.version) for e in saved}) == 3
    saved_entries = revisions(target, reference.key)
    assert [e.version for e in saved_entries] == [1, 2, 3]
    assert target.entries()[0].info_hash == saved_entries[-1].info_hash


def test_inventory_queries_handle_large_revision_sets(data_root):
    producer, _, _ = setup_store(data_root / "producer")
    reference = producer.entries()[0]
    target = Store(Config(data_root / "peer").ensure().root)
    records = []
    for number in range(1, 1201):
        identity = f"{number:040x}"
        body = replace(reference, info_hash=identity, version=number).to_dict()
        records.append((identity, *reference.key, number, json.dumps(body), f"{reference.key[0]}/{reference.key[1]}"))
    with database_connection(target) as connection:
        connection.executemany("INSERT INTO entries(hash,dataset,frequency,day,version,body,scope) VALUES(?,?,?,?,?,?,?)", records)
    identities = [row[0] for row in records]
    found = target._storage("inventory.by_hash", ids=identities + identities[:1] + ["f" * 40])
    assert set(found) == set(identities)
    assert [entry.info_hash for entry in revisions(target, reference.key)] == identities
    assert [entry.info_hash for entry in target.entries()] == [identities[-1]]
    assert not target.entries(end_date="1900-01-01")


def test_concurrent_verification_never_activates_an_older_revision(data_root):
    producer, _, _ = setup_store(data_root / "producer")
    reference = producer.entries()[0]
    target = Store(Config(data_root / "peer").ensure().root)
    entries = [register_entry(target, magnet(reference, digit * 40)) for digit in "abc"]
    stat = SimpleNamespace(st_mtime_ns=1234567890123456789, st_size=1234)

    def verify(entry, mode="bt", activate=True):
        return target._storage("inventory.record_verification", id=entry.info_hash, key=entry.key,
                               version=entry.version, sparse=entry.sparse, published_version=entry.published_version,
                               size=stat.st_size, mtime_ns=stat.st_mtime_ns, verification=mode, activate=activate)

    with ThreadPoolExecutor(max_workers=3) as pool:
        list(pool.map(verify, reversed(entries)))
    assert target.active()[0][0].info_hash == entries[-1].info_hash
    evidence = target._storage("inventory.verified")
    assert set(evidence) == {entry.info_hash for entry in entries}
    assert all(row["verification"] == "bt" and row["mtime_ns"] == stat.st_mtime_ns for row in evidence.values())
    verify(entries[0], "full", False)
    assert target._storage("inventory.verified")[entries[0].info_hash]["verification"] == "full"
