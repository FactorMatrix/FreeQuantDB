"""Thin Python adapter for the Java dataset registry."""

from pathlib import Path

from fqdb.backend.spring import manage, wait_native_job
from fqdb.schema.base import Dataset
from fqdb.util import FQDBError


class Store:
    def __init__(self, root, *, check_available=None):
        self.root = Path(root)
        self._check_available = check_available

    def _storage(self, operation, **args):
        if self._check_available:
            self._check_available()
        return manage(operation, {"path": str(self.root / ".state/state/index.sqlite3"), **args})

    def datasets(self):
        return self._storage("registry.datasets")

    def dataset(self, id, required=True):
        row = self._storage("registry.dataset", id=id)
        if row:
            return Dataset(**row)
        if required:
            raise FQDBError(f"Unregistered dataset: {id}")

    def schema(self, dataset):
        identity = manage("sdk.schema_id", {"root": str(self.root), "dataset": dataset})
        return wait_native_job("sdk.schema", {"root": str(self.root), "dataset": identity})["value"]

    def register(self, dataset):
        return self._storage("registry.register", id=dataset.id, body=dataset.to_dict())

    def register_default(self, dataset):
        return self._storage("registry.register_default", id=dataset.id, body=dataset.to_dict())
