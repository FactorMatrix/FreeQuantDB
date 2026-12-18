"""Metadata repository - compatibility shim."""

from pathlib import Path
from fqdb.backend.spring import manage
from fqdb.util import FQDBError
from fqdb.root_safety import DataRootUnavailable


class Store:
    """Store - compatibility shim for Java backend integration.

    Delegates store operations to Java backend via spring.manage.
    """

    def __init__(self, root, *, check_available=None):
        self.root = root if isinstance(root, Path) else Path(root)
        self._check_available = check_available

    def _call(self, operation, args, *, wait=False):
        try:
            return (wait_native_job if wait else manage)("storage." + operation, {"path": str(self.path), **args})
        except FQDBError as exc:
            message = str(exc)
            marker = "Data directory unavailable: "
            if marker in message:
                raise DataRootUnavailable(message[message.index(marker):]) from None
            raise

    def datasets(self):
        return manage("sdk.datasetList", {"root": str(self.root)}).get("datasets", [])

    def schema(self, dataset):
        return manage("sdk.schema", {"root": str(self.root), "dataset": dataset}).get("value")

    def read(self):
        return self._call("read", {"state": self._state})
