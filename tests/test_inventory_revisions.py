from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json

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
    older = target.add_magnet(magnet(rich, "a" * 40))
    advertised = target.add_magnet(magnet(rich, rich.info_hash))
    assert (older.version, advertised.version) == (1, 2)

    trusted = target.add_entry(rich)
    assert trusted.version == 2 and trusted.published_version == rich.version
    assert trusted.magnet == advertised.magnet
    assert target.add_entry(rich).to_dict() == trusted.to_dict()
    assert target.add_magnet(advertised).to_dict() == trusted.to_dict()
    assert [e.info_hash for e in target.revisions(rich.key)] == [older.info_hash, rich.info_hash]
    assert [e.info_hash for e in target.entries()] == [rich.info_hash]
    assert target.entries(start_date="2099-01-03") == []

    alternate = magnet(rich, "f" * 40)
    with pytest.raises(FQDBError, match="immutable catalog version has conflicting hashes"):
        target.add_entry(replace(rich, info_hash=alternate.info_hash, magnet=alternate.magnet))
    with pytest.raises(FQDBError, match="Conflicting metadata"):
        target.add_entry(replace(rich, rows=rich.rows + 1))
    with pytest.raises(FQDBError, match="Conflicting metadata"):
        target.add_magnet(replace(advertised, size=rich.size + 1))
    assert target.entries_by_hash([rich.info_hash])[rich.info_hash].to_dict() == trusted.to_dict()


def test_concurrent_magnet_inserts_allocate_one_slot_per_distinct_hash(data_root):
    producer, _, _ = setup_store(data_root / "producer")
    reference = producer.entries()[0]
    target = Store(Config(data_root / "peer").ensure().root)
    values = [magnet(reference, digit * 40) for digit in "abcaabbc"]
    with ThreadPoolExecutor(max_workers=4) as pool:
        saved = list(pool.map(target.add_magnet, values))
    assert len({(e.info_hash, e.version) for e in saved}) == 3
    revisions = target.revisions(reference.key)
    assert [e.version for e in revisions] == [1, 2, 3]
    assert target.entries()[0].info_hash == revisions[-1].info_hash


def test_inventory_queries_handle_large_revision_sets(data_root):
    producer, _, _ = setup_store(data_root / "producer")
    reference = producer.entries()[0]
    target = Store(Config(data_root / "peer").ensure().root)
    records = []
    for number in range(1, 1201):
        identity = f"{number:040x}"
        body = replace(reference, info_hash=identity, version=number).to_dict()
        records.append((identity, *reference.key, number, json.dumps(body)))
    with target.db() as connection:
        connection.executemany("INSERT INTO entries VALUES(?,?,?,?,?,?)", records)
    identities = [row[0] for row in records]
    found = target.entries_by_hash(identities + identities[:1] + ["f" * 40])
    assert set(found) == set(identities)
    assert [entry.info_hash for entry in target.revisions(reference.key)] == identities
    assert [entry.info_hash for entry in target.entries()] == [identities[-1]]
    assert not target.entries(end_date="1900-01-01")
