"""Data-root identity error exposed by the Python SDK."""

from .util import FQDBError


class DataRootUnavailable(FQDBError):
    def __init__(self, root, detail=None):
        super().__init__(root if detail is None else
                         f"Data directory unavailable: {root}. {detail}. Restore its storage or select another data directory.")
