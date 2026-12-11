"""Bridge data-root storage requests to Java."""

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

    def _storage(self, operation, /, **args):
        if self._check_available is not None:
            self._check_available()
        return manage(operation if "." in operation else "storage." + operation, {"path": str(self.path), **args})
