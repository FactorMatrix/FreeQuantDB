"""Root-scoped facade for package snapshots, registry and transfer persistence."""

from .registry import RegistryRepository
from .snapshots import SnapshotRepository
from .tasks import TaskRepository

__all__ = ["Store"]


class Store(SnapshotRepository, RegistryRepository, TaskRepository):
    def __init__(self, root, *, check_available=None):
        super().__init__(root, check_available=check_available)
        self._recover_market_switches()
