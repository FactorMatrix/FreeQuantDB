"""Direct SQLite access for setting up and inspecting isolated synthetic tests."""

from contextlib import contextmanager
import sqlite3


@contextmanager
def database_connection(store):
    connection = sqlite3.connect(store.path, timeout=30)
    connection.row_factory = sqlite3.Row
    try:
        yield connection
        connection.commit()
    finally:
        connection.close()


def register_entry(store, entry):
    from fqdb.catalog.models import Entry
    return Entry(**store._storage("storage.inventory_write", entry=entry.to_dict()))


def revisions(store, key):
    from fqdb.catalog.models import Entry
    rows = store._storage("inventory.entries", dataset=key[0], frequency=key[1], day=key[2], latest=False)
    return [Entry(**row) for row in rows]
