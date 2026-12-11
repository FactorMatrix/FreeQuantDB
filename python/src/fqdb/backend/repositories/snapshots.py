"""Verified package installation, atomic activation, rollback and journal recovery."""

from pathlib import Path

from filelock import FileLock

from fqdb.backend.spring import wait_native_job
from fqdb.catalog.models import Entry
from fqdb.layout import runtime_path
from fqdb.publish.paths import install_snapshot, journal_path
from .entries import EntryRepository


class SnapshotRepository(EntryRepository):
    def _snapshot(self, operation, **args):
        if self._check_available is not None:
            self._check_available()
        return wait_native_job(f"snapshot.{operation}", {"root": str(self.root), **args})

    def _recover_market_switches(self):
        commits = self.root / ".state/commits"
        if not commits.exists():
            return
        with FileLock(runtime_path(self.root, "state") / "market-publish.lock", timeout=30):
            self._snapshot("recover")

    def stage_entry(self, entry, source):
        """Retain verified bytes under their immutable torrent identity before activation."""
        entry.validate(self.root)
        if self._check_available is not None:
            self._check_available()
        return install_snapshot(self.root, entry, source)

    def activate(self, entry):
        with FileLock(runtime_path(self.root, "state") / "market-publish.lock", timeout=30):
            self._snapshot("activate", entry=entry.to_dict(), journal=journal_path(self.root, entry).name,
                           verification="full")

    def activate_bt(self, entry, source, native_size):
        """Commit a native-complete single file and its already verified metadata."""
        with FileLock(runtime_path(self.root, "state") / "market-publish.lock", timeout=30):
            entry.validate(self.root)
            result = self._snapshot("accept_bt", entry=entry.to_dict(), journal=journal_path(self.root, entry).name,
                                    source=str(Path(source).absolute()), size=native_size)
        return Entry(**result["entry"])

    def rollback_market_entry(self, entry, previous=None, *, keep_entry=False):
        """Restore the former active market snapshot after publication failure."""
        with FileLock(runtime_path(self.root, "state") / "market-publish.lock", timeout=30):
            self._snapshot("rollback", entry=entry.to_dict(), previous=previous.to_dict() if previous else None,
                           keep_entry=keep_entry)
