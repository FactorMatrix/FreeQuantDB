"""Immutable package identities, revisions and local verification records."""

from dataclasses import replace
import json

from fqdb.catalog.models import Entry, period_bounds
from fqdb.util import FQDBError, now
from .database import Database

_VERIFICATION_COLUMN = "CASE WHEN b.hash IS NULL THEN 'full' ELSE 'bt' END AS verification"
_REVISION_ORDER = "ABS(version),version DESC"


def _merge_identity(previous, incoming):
    if previous.key != incoming.key or previous.file != incoming.file:
        raise FQDBError("Conflicting metadata for immutable torrent")
    if previous.size is not None and incoming.size is not None and previous.size != incoming.size:
        raise FQDBError("Conflicting metadata for immutable torrent")
    magnet = previous.magnet or incoming.magnet
    if previous.sparse and incoming.sparse:
        return replace(previous, size=previous.size or incoming.size, magnet=magnet)
    if previous.sparse:
        return replace(
            incoming,
            version=previous.version,
            published_version=incoming.published_version or incoming.version,
            magnet=magnet,
        )
    if incoming.sparse:
        return replace(previous, magnet=magnet)
    # A richer catalog can previously have supplied this hash under a
    # local revision allocated when its magnet was first seen.
    fields = {"magnet", "torrent", "version", "published_version"}
    old = {key: value for key, value in previous.to_dict().items() if key not in fields}
    new = {key: value for key, value in incoming.to_dict().items() if key not in fields}
    if json.dumps(old, sort_keys=True) != json.dumps(new, sort_keys=True):
        raise FQDBError("Conflicting metadata for immutable torrent")
    return replace(previous, magnet=magnet)


def _resolve_entry(connection, entry):
    if not entry.sparse:
        published_version = entry.published_version or entry.version
        rows = connection.execute(
            "SELECT body FROM entries WHERE dataset=? AND frequency=? AND day=? "
            "AND (version=? OR version<0) AND hash<>?",
            (*entry.key, published_version, entry.info_hash),
        )
        for row in rows:
            other = Entry(**json.loads(row[0]))
            if not other.sparse and (other.published_version or other.version) == published_version:
                raise FQDBError("An immutable catalog version has conflicting hashes")
    existing = connection.execute("SELECT body FROM entries WHERE hash=?", (entry.info_hash,)).fetchone()
    if existing:
        return _merge_identity(Entry(**json.loads(existing[0])), entry)
    if entry.sparse:
        latest = connection.execute(
            "SELECT MAX(ABS(version)) FROM entries WHERE dataset=? AND frequency=? AND day=?", entry.key
        ).fetchone()[0]
        return replace(entry, version=(latest or 0) + 1)
    return entry


def write_entry(connection, entry):
    entry = _resolve_entry(connection, entry)
    # Negative storage revisions reserve slots for catalog magnets.
    # Versioned local publications keep their original positive slot.
    version, magnet_ranked = entry.revision_order
    stored_version = -version if magnet_ranked else version
    connection.execute(
        "INSERT INTO entries VALUES(?,?,?,?,?,?) ON CONFLICT(hash) DO UPDATE SET "
        "version=excluded.version, body=excluded.body",
        (entry.info_hash, *entry.key, stored_version, json.dumps(entry.to_dict())),
    )
    return entry


class EntryRepository(Database):
    def validate_entry(self, entry):
        """Check the immutable identity and resolve its local revision without writing."""
        entry.validate(self.root)
        with self.db() as connection:
            return _resolve_entry(connection, entry)

    def add_entry(self, entry):
        entry.validate(self.root)
        with self.db() as connection:
            connection.execute("BEGIN IMMEDIATE")
            return write_entry(connection, entry)

    def add_magnet(self, entry):
        if not entry.sparse:
            raise FQDBError("Expected a magnet-only package")
        return self.add_entry(entry)

    def entries(self, dataset=None, frequency=None, start_date=None, end_date=None, latest=True):
        sql, params = "SELECT body FROM entries WHERE 1=1", []
        for col, value in (("dataset", dataset), ("frequency", frequency)):
            if value:
                sql += f" AND {col}=?"
                params.append(value)
        sql += f" ORDER BY day,{_REVISION_ORDER}"
        with self.db() as c:
            entries = [Entry(**json.loads(r[0])) for r in c.execute(sql, params)]
        entries = [
            e
            for e in entries
            if (not start_date or e.end >= start_date) and (not end_date or e.start <= end_date)
        ]
        if latest:
            return sorted({e.key: e for e in entries}.values(), key=lambda e: (e.start, e.key))
        return entries

    def entries_by_hash(self, identities):
        hashes = list(dict.fromkeys(identities))
        entries = {}
        with self.db() as db:
            for start in range(0, len(hashes), 500):
                batch = hashes[start : start + 500]
                placeholders = ",".join("?" for _ in batch)
                for row in db.execute(f"SELECT hash,body FROM entries WHERE hash IN ({placeholders})", batch):
                    entries[row["hash"]] = Entry(**json.loads(row["body"]))
        return entries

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
            if current and Entry(**json.loads(current[0])).revision_order > entry.revision_order:
                return
            c.execute(
                "INSERT INTO active VALUES(?,?,?,?,?,?,?) ON CONFLICT(dataset,frequency,day) "
                "DO UPDATE SET hash=excluded.hash,verified_at=excluded.verified_at,"
                "mtime_ns=excluded.mtime_ns,size=excluded.size",
                (*entry.key, entry.info_hash, now(), stat.st_mtime_ns, stat.st_size),
            )

    def aggregate_stale(self, entry):
        if entry.sparse or entry.period_kind == "day":
            return False
        first, last = period_bounds(entry.period_kind, entry.period)
        for day_entry in self.entries(entry.dataset, entry.frequency, first, last):
            if day_entry.period_kind == "day" and not day_entry.sparse:
                d = day_entry.trading_date
                if d not in entry.daily_sources or day_entry.daily_sources.get(d) != entry.daily_sources[d]:
                    return True
        return False

    def verified_versions(self):
        with self.db() as c:
            return {
                r["hash"]: dict(r)
                for r in c.execute(
                    f"SELECT v.*,{_VERIFICATION_COLUMN} FROM verified_versions v "
                    "LEFT JOIN bt_verified_versions b ON b.hash=v.hash"
                )
            }

    def _verified_version(self, identity):
        with self.db() as c:
            row = c.execute(
                f"SELECT v.*,{_VERIFICATION_COLUMN} FROM verified_versions v "
                "LEFT JOIN bt_verified_versions b ON b.hash=v.hash WHERE v.hash=?",
                (identity,),
            ).fetchone()
        return dict(row) if row else None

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
        with self.db() as c:
            rows = c.execute(
                f"SELECT body FROM entries WHERE dataset=? AND frequency=? AND day=? "
                f"ORDER BY {_REVISION_ORDER}",
                key,
            )
            return [Entry(**json.loads(row[0])) for row in rows]

    def active_revision(self, key):
        with self.db() as c:
            row = c.execute(
                f"SELECT e.body,a.verified_at,a.mtime_ns,a.size,{_VERIFICATION_COLUMN} FROM active a "
                "JOIN entries e ON e.hash=a.hash LEFT JOIN bt_verified_versions b ON b.hash=a.hash "
                "WHERE a.dataset=? AND a.frequency=? AND a.day=?",
                key,
            ).fetchone()
        return (Entry(**json.loads(row[0])), dict(row)) if row is not None else None
