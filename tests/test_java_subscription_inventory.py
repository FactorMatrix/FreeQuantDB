"""Exercise Java subscription registration against the inventory contract."""
from database_helpers import database_connection, register_entry

from dataclasses import replace
import json

import pytest

from fqdb.backend.repositories.metadata import Store
from fqdb.catalog.models import Entry
from fqdb.util import FQDBError


def entry(identity="a", day="20250102", *, sparse=True):
    item = Entry.from_magnet("cn/stock/base", "1d", day, "magnet:?xt=urn:btih:" + identity * 40)
    return item if sparse else replace(item, schema_version=1, size=100, sha256="b" * 64, rows=5)


def enqueue(store, entries):
    return store._storage("storage.task_subscribe", entries=[item.to_dict() for item in entries],
                          subscription_id="synthetic", observed={})


def recorded(store, identity):
    with database_connection(store) as connection:
        row = connection.execute("SELECT version, body FROM entries WHERE hash=?", (identity,)).fetchone()
    return None if row is None else (row["version"], json.loads(row["body"]))


@pytest.mark.parametrize("old_sparse,new_sparse", [(True, True), (True, False), (False, True), (False, False)])
def test_subscription_inventory_preserves_identity_and_revision(data_root, old_sparse, new_sparse):
    old, incoming = entry(sparse=old_sparse), entry(sparse=new_sparse)
    migrated = Store(data_root / "java")
    register_entry(migrated, old)
    expected = replace(incoming, version=old.version, published_version=incoming.version, magnet=old.magnet) \
        if old_sparse and not new_sparse else old
    slot = -1 if expected.sparse or expected.published_version is not None else 1
    assert enqueue(migrated, [incoming]) == [incoming.info_hash]
    assert recorded(migrated, incoming.info_hash) == (slot, json.loads(json.dumps(expected.to_dict())))
    assert migrated._storage("storage.task_get", id=incoming.info_hash)["body"]["entry"] == json.loads(json.dumps(expected.to_dict()))
    assert enqueue(migrated, [incoming]) == []


def test_subscription_version_conflict_rolls_back_entire_batch(data_root):
    store = Store(data_root / "java")
    old = entry(sparse=False)
    register_entry(store, old)
    earlier = entry("c", "20250101")
    conflict = entry("d", "20250102", sparse=False)
    with pytest.raises(FQDBError, match="immutable catalog version has conflicting hashes"):
        enqueue(store, [earlier, conflict])
    assert store._storage("storage.task_get", id=earlier.info_hash) is None
    assert recorded(store, earlier.info_hash) is None
    assert store._storage("storage.task_get", id=conflict.info_hash) is None


def test_subscription_rejects_changed_rich_metadata_for_same_identity(data_root):
    store = Store(data_root / "java")
    old = entry(sparse=False)
    register_entry(store, old)
    with pytest.raises(FQDBError, match="Conflicting metadata"):
        enqueue(store, [replace(old, rows=6)])
    assert store._storage("storage.task_get", id=old.info_hash) is None
