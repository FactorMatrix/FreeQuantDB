"""SQLite connection, schema and transaction lifetime for one data root."""

from contextlib import contextmanager
import sqlite3

from fqdb.layout import runtime_path
from fqdb.backend.spring import manage


class Database:
    def __init__(self, root, *, check_available=None):
        self.root = root
        self._check_available = check_available
        self.path = runtime_path(root, "state") / "index.sqlite3"
        if self._check_available is not None:
            self._check_available()
        self._storage("registry.initialize")

    @contextmanager
    def db(self):
        if self._check_available is not None:
            self._check_available()
        c = sqlite3.connect(self.path, timeout=30)
        c.row_factory = sqlite3.Row
        try:
            yield c
            c.commit()
        finally:
            c.close()

    def _storage(self, operation, **args):
        if self._check_available is not None:
            self._check_available()
        return manage(operation if "." in operation else "storage." + operation, {"path": str(self.path), **args})
