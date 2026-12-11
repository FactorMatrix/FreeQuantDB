"""Verified package installation, atomic activation, rollback and journal recovery."""

from dataclasses import replace
from pathlib import Path

from filelock import FileLock

from fqdb.backend.spring import wait_native_job
from fqdb.layout import runtime_path
from fqdb.publish.paths import immutable_file, install_bt_snapshot, install_snapshot, journal_path
from fqdb.util import FQDBError
from .entries import EntryRepository


class SnapshotRepository(EntryRepository):
    def _recover_market_switches(self):
        commits = self.root / ".state/commits"
        if not commits.exists():
            return
        with FileLock(runtime_path(self.root, "state") / "market-publish.lock", timeout=30):
            wait_native_job("snapshot.recover", {"root": str(self.root)})

    def stage_entry(self, entry, source):
        """Retain verified bytes under their immutable torrent identity before activation."""
        entry.validate(self.root)
        return install_snapshot(self.root, entry, source)

    def activate(self, entry):
        from fqdb.bt.torrents import torrent_cache_path, validate_daily
        with FileLock(runtime_path(self.root, "state") / "market-publish.lock", timeout=30):
            torrent = torrent_cache_path(self.root, entry)
            validate_daily(torrent.read_bytes(), entry, self.root)
            self._switch_active(entry)

    def activate_bt(self, entry, source, native_size):
        """Commit a native-complete single file and its already verified metadata."""
        from fqdb.bt.torrents import torrent_cache_path, validate_daily

        source = Path(source)
        if source.name != Path(entry.file).name or source.is_symlink() or not source.is_file():
            raise FQDBError("Native torrent has not completed the expected local file")
        before = source.stat()
        if type(native_size) is not int or native_size <= 0 or before.st_size != native_size:
            raise FQDBError("Native torrent file size does not match the completed file")
        with FileLock(runtime_path(self.root, "state") / "market-publish.lock", timeout=30):
            entry = self.validate_entry(entry)
            torrent = torrent_cache_path(self.root, entry)
            info = validate_daily(torrent.read_bytes(), entry, self.root)
            if info.files().file_size(0) != native_size:
                raise FQDBError("Native torrent length disagrees with verified metadata")
            path = immutable_file(self.root, entry)
            evidence = self._verified_version(entry.info_hash)
            snapshot = path.stat() if path.is_file() else None
            unchanged = bool(
                snapshot is not None
                and evidence
                and snapshot.st_size == native_size == evidence["size"]
                and snapshot.st_mtime_ns == evidence["mtime_ns"]
            )
            if not unchanged:
                path = install_bt_snapshot(self.root, entry, source)
            after = source.stat()
            if (after.st_ino, after.st_dev, after.st_size, after.st_mtime_ns) != (
                before.st_ino,
                before.st_dev,
                before.st_size,
                before.st_mtime_ns,
            ) or path.stat().st_size != native_size:
                raise FQDBError("Native torrent payload changed while activating")
            entry = self.add_entry(replace(entry, size=native_size))
            verification = evidence["verification"] if unchanged else "bt"
            self._switch_active(entry, bt_source=source, verification=verification)
        return entry

    def _switch_active(self, entry, *, bt_source=None, verification="full"):
        wait_native_job("snapshot.activate", {
            "root": str(self.root), "entry": entry.to_dict(), "journal": journal_path(self.root, entry).name,
            "bt_source": str(bt_source.absolute()) if bt_source is not None else None,
            "verification": verification,
        })

    def rollback_market_entry(self, entry, previous=None, *, keep_entry=False):
        """Restore the former active market snapshot after publication failure."""
        with FileLock(runtime_path(self.root, "state") / "market-publish.lock", timeout=30):
            wait_native_job("snapshot.rollback", {
                "root": str(self.root), "entry": entry.to_dict(),
                "previous": previous.to_dict() if previous else None, "keep_entry": keep_entry,
            })
