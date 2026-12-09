"""Verified package installation, atomic activation, rollback and journal recovery."""

from dataclasses import replace
import json
from pathlib import Path

from filelock import FileLock

from fqdb.catalog.models import Entry
from fqdb.layout import runtime_path
from fqdb.publish.paths import atomic_link, immutable_file, install_bt_snapshot, install_snapshot, journal_path
from fqdb.util import FQDBError, atomic_json, now, safe_path
from .entries import EntryRepository


class SnapshotRepository(EntryRepository):
    def _recover_market_switches(self):
        commits = self.root / ".state/commits"
        if not commits.exists():
            return
        with FileLock(runtime_path(self.root, "state") / "market-publish.lock", timeout=30):
            for path in commits.glob("*.json"):
                body = json.loads(path.read_text())
                if body.get("kind") == "local_delete":
                    from .local_delete import recover_local_deletion

                    recover_local_deletion(self, path, body)
                    continue
                candidate = Entry(**body["new"]).validate(self.root)
                with self.db() as c:
                    active = c.execute(
                        "SELECT hash FROM active WHERE dataset=? AND frequency=? AND day=?", candidate.key
                    ).fetchone()
                current = (
                    candidate
                    if active and active[0] == candidate.info_hash
                    else Entry(**body["old"])
                    if body.get("old")
                    else None
                )
                if current:
                    evidence = self._verified_version(current.info_hash)
                    verify_copy = not (
                        body.get("bt_transfer") or (evidence and evidence["verification"] == "bt")
                    )
                    atomic_link(
                        immutable_file(self.root, current),
                        safe_path(self.root, current.file),
                        verify_copy=verify_copy,
                    )
                elif not active:
                    safe_path(self.root, candidate.file).unlink(missing_ok=True)
                path.unlink()

    def stage_entry(self, entry, source):
        """Retain verified bytes under their immutable torrent identity before activation."""
        entry.validate(self.root)
        source = Path(source)
        return install_snapshot(self.root, entry, source)

    def activate(self, entry):
        from fqdb.bt.torrents import torrent_cache_path, validate_daily
        from fqdb.util import sha256

        with FileLock(runtime_path(self.root, "state") / "market-publish.lock", timeout=30):
            path = immutable_file(self.root, entry)
            if not path.is_file() or path.stat().st_size != entry.size or sha256(path) != entry.sha256:
                raise FQDBError("Validated immutable market snapshot is missing or changed")
            torrent = torrent_cache_path(self.root, entry)
            validate_daily(torrent.read_bytes(), entry, self.root)
            self._switch_active(entry, path)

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
            self._switch_active(entry, path, bt_source=source, verification=verification)
        return entry

    def _switch_active(self, entry, path, *, bt_source=None, verification="full"):
        from fqdb.util import sha256

        previous = self.active_revision(entry.key)
        old = previous[0] if previous else None
        if old and old.revision_order > entry.revision_order:
            self._record_verification(entry, path.stat(), verification)
            return
        visible = safe_path(self.root, entry.file)
        if old is None and visible.exists():
            if bt_source is None:
                trusted = sha256(visible) == entry.sha256
            else:
                trusted = visible.samefile(path) or visible.samefile(bt_source)
            if not trusted:
                if bt_source is not None:
                    raise FQDBError(
                        "unregistered_local_file: move the existing local file or verify it before downloading"
                    )
                raise FQDBError("Unregistered canonical file exists; clear obsolete data before publishing")
        journal = journal_path(self.root, entry)
        atomic_json(
            journal,
            {
                "old": old.to_dict() if old else None,
                "new": entry.to_dict(),
                "bt_transfer": bt_source is not None,
            },
        )
        try:
            atomic_link(path, visible, verify_copy=bt_source is None)
            self._activate_record(entry, visible.stat(), verification)
        except BaseException:
            if old:
                atomic_link(immutable_file(self.root, old), visible, verify_copy=bt_source is None)
            else:
                visible.unlink(missing_ok=True)
            journal.unlink(missing_ok=True)
            raise
        journal.unlink(missing_ok=True)

    def rollback_market_entry(self, entry, previous=None, *, keep_entry=False):
        """Restore the former active market snapshot after publication failure."""
        with FileLock(runtime_path(self.root, "state") / "market-publish.lock", timeout=30):
            with self.db() as c:
                row = c.execute(
                    "SELECT hash FROM active WHERE dataset=? AND frequency=? AND day=?", entry.key
                ).fetchone()
            if row and row[0] not in (entry.info_hash, previous.info_hash if previous else None):
                raise FQDBError("Publication advanced concurrently; cannot roll it back")
            if row and row[0] == entry.info_hash:
                visible = safe_path(self.root, entry.file)
                if previous:
                    atomic_link(immutable_file(self.root, previous), visible)
                else:
                    visible.unlink(missing_ok=True)
                with self.db() as c:
                    c.execute("DELETE FROM active WHERE dataset=? AND frequency=? AND day=?", entry.key)
                    if previous:
                        stat = visible.stat()
                        c.execute(
                            "INSERT INTO active VALUES(?,?,?,?,?,?,?)",
                            (*previous.key, previous.info_hash, now(), stat.st_mtime_ns, stat.st_size),
                        )
            with self.db() as c:
                c.execute("DELETE FROM verified_versions WHERE hash=?", (entry.info_hash,))
                c.execute("DELETE FROM bt_verified_versions WHERE hash=?", (entry.info_hash,))
                if not keep_entry:
                    c.execute(
                        "DELETE FROM entries WHERE hash=? AND NOT EXISTS(SELECT 1 FROM active WHERE hash=?)",
                        (entry.info_hash, entry.info_hash),
                    )
