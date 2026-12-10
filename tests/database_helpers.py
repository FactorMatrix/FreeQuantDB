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
