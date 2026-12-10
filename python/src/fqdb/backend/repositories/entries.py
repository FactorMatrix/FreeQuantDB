"""Immutable package identities, revisions and local verification records."""

from functools import lru_cache
import json

from fqdb.backend.spring import manage
from fqdb.catalog.models import Entry, period_bounds
from .database import Database

@lru_cache(maxsize=6)
def _checks_children(kind, sparse):
    return manage("inventory.stale", {"kind": kind, "sparse": sparse, "needs_children": True})


class EntryRepository(Database):
    def validate_entry(self, entry):
        """Check the immutable identity and resolve its local revision without writing."""
        entry.validate(self.root)
        return Entry(**self._storage("inventory_validate", entry=entry.to_dict()))

    def add_entry(self, entry):
        entry.validate(self.root)
        return Entry(**self._storage("inventory_write", entry=entry.to_dict()))

    def add_magnet(self, entry):
        manage("inventory.magnet", {"sparse": entry.sparse})
        return self.add_entry(entry)

    def entries(self, dataset=None, frequency=None, start_date=None, end_date=None, latest=True):
        rows = self._storage("inventory.entries", dataset=dataset, frequency=frequency,
                             first=start_date, last=end_date, latest=latest)
        return [Entry(**row) for row in rows]

    def entries_by_hash(self, identities):
        rows = self._storage("inventory.by_hash", ids=list(identities))
        return {identity: Entry(**body) for identity, body in rows.items()}

    def _record_verification(self, entry, stat, verification):
        self._storage("inventory.record_verification", id=entry.info_hash, mtime_ns=stat.st_mtime_ns,
                      size=stat.st_size, verification=verification)

    def _activate_record(self, entry, stat, verification):
        self._storage("inventory.record_verification", id=entry.info_hash, mtime_ns=stat.st_mtime_ns,
                      size=stat.st_size, verification=verification, activate=True, key=entry.key,
                      version=entry.version, sparse=entry.sparse, published_version=entry.published_version)

    def day_revision_facts(self, dataset, frequency, spans):
        """Read day partitions and their source digest for all requested archive spans in one query."""
        return self._storage("inventory.day_facts", dataset=dataset, frequency=frequency, spans=spans)

    def aggregate_stale(self, entry):
        if not _checks_children(entry.period_kind, entry.sparse):
            return False
        first, last = period_bounds(entry.period_kind, entry.period)
        children = self.entries(entry.dataset, entry.frequency, first, last)
        return manage("inventory.stale", {
            "kind": entry.period_kind, "sparse": entry.sparse, "sources": entry.daily_sources,
            "children": [{"kind": e.period_kind, "sparse": e.sparse, "day": e.trading_date,
                          "digest": e.daily_sources.get(e.trading_date)} for e in children],
        })

    def verified_versions(self):
        return self._storage("inventory.verified")

    def _verified_version(self, identity):
        return self._storage("inventory.verified", id=identity)

    def active(self, dataset=None, frequency=None, start_date=None, end_date=None):
        rows = self._storage("inventory.active", dataset=dataset, frequency=frequency,
                             first=start_date, last=end_date)
        return [(Entry(**json.loads(row["body"])), row) for row in rows]

    def active_file_evidence(self, scope=None):
        """Read current file identities and stat evidence without expanding entries."""
        return {path: tuple(evidence) for path, evidence in
                self._storage("inventory.active_files", scope=scope).items()}

    def revisions(self, key):
        rows = self._storage("inventory.entries", dataset=key[0], frequency=key[1], day=key[2], latest=False)
        return [Entry(**row) for row in rows]

    def active_revision(self, key):
        rows = self._storage("inventory.active", dataset=key[0], frequency=key[1], day=key[2])
        return (Entry(**json.loads(rows[0]["body"])), rows[0]) if rows else None
