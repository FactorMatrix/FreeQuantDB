from database_helpers import database_connection

import pytest

from fqdb.util import FQDBError
from test_contracts import setup_store


SCOPE = {"dataset": "cn/stock/base", "frequency": "1d"}
AUTH = {"Authorization": "Bearer deletion-test"}


def preview(client):
    response = client.post("/api/action/local_delete_preview", json=SCOPE)
    response.raise_for_status()
    return {item["period"]: item for item in response.json()["items"]}


def delete(client, identity, scope=SCOPE):
    return client.post("/api/action/local_delete", json=scope | {"ids": [identity]})


def test_removal_database_failure_rolls_back_all_changes(data_root):
    store, _, _ = setup_store(data_root)
    entry = store.active(**SCOPE)[0][0]
    operation = "a" * 32
    before = store._storage("inventory.verified")[entry.info_hash]
    with database_connection(store) as connection:
        connection.execute("INSERT INTO local_removals VALUES(?)", (operation,))
    with pytest.raises(FQDBError):
        store._storage("removal.commit", id=operation, keys=[entry.key], identities=[entry.info_hash])
    assert store.active(**SCOPE)[0][0].info_hash == entry.info_hash
    assert store._storage("inventory.verified")[entry.info_hash] == before
    assert store._storage("removal.committed", id=operation)
