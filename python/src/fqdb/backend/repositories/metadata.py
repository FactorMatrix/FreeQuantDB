"""Thin Python adapter for the Java dataset registry."""

from pathlib import Path

from fqdb.backend.spring import manage, wait_native_job
from fqdb.schema.base import Dataset
from fqdb.util import FQDBError


class Store:
    def __init__(self, root, *, check_available=None):
        self.root = Path(root)
        self._check_available = check_available
        self.path = self.root / ".state/state/index.sqlite3"
        self._storage("registry.initialize")

    def _storage(self, operation, **args):
        if self._check_available:
            self._check_available()
        return manage(operation, {"path": str(self.path), **args})

    def datasets(self):
        return self._storage("registry.datasets")

    def dataset(self, scope, required=True):
        row = self._storage("registry.dataset", id=scope)
        if row:
            if row.get("market_contract") or row.get("frequencies"):
                return Dataset.from_registry(row)
            return row
        if required:
            raise FQDBError(f"Unregistered dataset scope: {scope}")

    def schema(self, scope):
        identity = manage("sdk.schema_id", {"root": str(self.root), "scope": scope})
        return wait_native_job("sdk.schema", {"root": str(self.root), "scope": identity})["value"]

    def register(self, dataset):
        if isinstance(dataset, dict):
            scope = dataset.get("scope") or dataset.get("id")
            if not scope:
                raise FQDBError("Dataset registration requires a canonical scope")
            body = dict(dataset)
            body.setdefault("scope", scope)
            body.setdefault("id", scope)
            return self._storage("registry.register", id=scope, body=body, patterns=dataset.get("patterns"))
        from fqdb.schema.assets import symbol_overrides

        rules = symbol_overrides().get(dataset.id.rsplit("/", 1)[0])
        result = None
        for scope, body in dataset.to_scope_dicts().items():
            result = self._storage("registry.register", id=scope, body=body, patterns=rules)
        return result

    def register_default(self, dataset):
        if isinstance(dataset, dict):
            scope = dataset.get("scope") or dataset.get("id")
            return self._storage("registry.register_default", id=scope, body=dataset)
        result = None
        for scope, body in dataset.to_scope_dicts().items():
            result = self._storage("registry.register_default", id=scope, body=body)
        return result

    def entries(self, scope=None, start_date=None, end_date=None, latest=True):
        from fqdb.catalog.models import Entry
        rows = self._storage("inventory.entries", scope=scope,
                             first=start_date, last=end_date, latest=latest)
        return [Entry.from_dict(row) for row in rows]

    def tasks(self):
        return self._storage("storage.task_list")

    def active(self, scope=None, start_date=None, end_date=None):
        import json
        from fqdb.catalog.models import Entry
        rows = self._storage("inventory.active", scope=scope,
                             first=start_date, last=end_date)
        return [(Entry.from_dict(json.loads(row["body"])), row) for row in rows]
