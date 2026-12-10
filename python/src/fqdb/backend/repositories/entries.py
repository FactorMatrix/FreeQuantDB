"""Immutable package identities, revisions and local verification records."""

from functools import lru_cache
import json

from fqdb.backend.spring import manage
from fqdb.catalog.models import Entry, period_bounds
from fqdb.util import now
from .database import Database

_VERIFICATION_COLUMN = "CASE WHEN b.hash IS NULL THEN 'full' ELSE 'bt' END AS verification"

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

    @staticmethod
    def _write_verification(connection, entry, stat, verification):
        connection.execute(
            "INSERT INTO verified_versions VALUES(?,?,?,?) ON CONFLICT(hash) DO UPDATE SET "
            "verified_at=excluded.verified_at,mtime_ns=excluded.mtime_ns,size=excluded.size",
            (entry.info_hash, now(), stat.st_mtime_ns, stat.st_size),
        )
        if verification == "bt":
            connection.execute("INSERT OR IGNORE INTO bt_verified_versions VALUES(?)", (entry.info_hash,))
        else:
            connection.execute("DELETE FROM bt_verified_versions WHERE hash=?", (entry.info_hash,))

    def _record_verification(self, entry, stat, verification):
        with self.db() as c:
            self._write_verification(c, entry, stat, verification)

    def _activate_record(self, entry, stat, verification):
        with self.db() as c:
            self._write_verification(c, entry, stat, verification)
            current = c.execute(
                "SELECT e.body FROM active a JOIN entries e ON e.hash=a.hash "
                "WHERE a.dataset=? AND a.frequency=? AND a.day=?",
                entry.key,
            ).fetchone()
            if current and Entry(**json.loads(current[0])).compare_revision(entry) > 0:
                return
            c.execute(
                "INSERT INTO active VALUES(?,?,?,?,?,?,?) ON CONFLICT(dataset,frequency,day) "
                "DO UPDATE SET hash=excluded.hash,verified_at=excluded.verified_at,"
                "mtime_ns=excluded.mtime_ns,size=excluded.size",
                (*entry.key, entry.info_hash, now(), stat.st_mtime_ns, stat.st_size),
            )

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
        sql = (
            f"SELECT e.body,a.verified_at,a.mtime_ns,a.size,{_VERIFICATION_COLUMN} "
            "FROM active a JOIN entries e ON e.hash=a.hash "
            "LEFT JOIN bt_verified_versions b ON b.hash=a.hash"
        )
        predicates, parameters = [], []
        if dataset:
            predicates.append("a.dataset=?")
            parameters.append(dataset)
        if frequency:
            predicates.append("a.frequency=?")
            parameters.append(frequency)
        if predicates:
            sql += " WHERE " + " AND ".join(predicates)
        with self.db() as c:
            rows = c.execute(sql + " ORDER BY a.day", parameters).fetchall()
        result = []
        for r in rows:
            e = Entry(**json.loads(r[0]))
            if (not start_date or e.end >= start_date) and (not end_date or e.start <= end_date):
                result.append((e, dict(r)))
        return result

    def active_file_evidence(self, scope=None):
        """Read current file identities and stat evidence without expanding entries."""
        sql = (
            "SELECT json_extract(e.body, '$.file') AS file,a.hash,a.size,a.mtime_ns "
            "FROM active a JOIN entries e ON e.hash=a.hash"
        )
        if scope is not None:
            sql += " WHERE a.dataset=? AND a.frequency=?"
        with self.db() as c:
            return {
                row["file"]: (row["hash"], row["size"], row["mtime_ns"])
                for row in c.execute(sql, scope or ())
            }

    def revisions(self, key):
        rows = self._storage("inventory.entries", dataset=key[0], frequency=key[1], day=key[2], latest=False)
        return [Entry(**row) for row in rows]

    def active_revision(self, key):
        with self.db() as c:
            row = c.execute(
                f"SELECT e.body,a.verified_at,a.mtime_ns,a.size,{_VERIFICATION_COLUMN} FROM active a "
                "JOIN entries e ON e.hash=a.hash LEFT JOIN bt_verified_versions b ON b.hash=a.hash "
                "WHERE a.dataset=? AND a.frequency=? AND a.day=?",
                key,
            ).fetchone()
        return (Entry(**json.loads(row[0])), dict(row)) if row is not None else None
