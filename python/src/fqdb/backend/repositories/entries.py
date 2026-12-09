"""Immutable package identities, revisions and local verification records."""

from dataclasses import replace
from functools import lru_cache
from hashlib import sha256
import json

from fqdb.backend.spring import manage
from fqdb.catalog.models import MAGNET_ENTRY_VERSION, Entry, period_bounds
from fqdb.util import now
from .database import Database

_VERIFICATION_COLUMN = "CASE WHEN b.hash IS NULL THEN 'full' ELSE 'bt' END AS verification"

def _identity_evidence(entry):
    return {
        "id": entry.info_hash, "key": entry.key, "file": entry.file, "size": entry.size, "sparse": entry.sparse,
        "version": entry.version, "published_version": entry.published_version, "magnet": entry.magnet,
    }


def _field_digests(entry):
    # Keep an annual package's Arrow group map and producer metadata off the worker pipe.
    return {
        key: sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        for key, value in entry.to_dict().items()
    }


def _resolve_entry(connection, entry):
    rows = connection.execute(
        "SELECT hash AS id,version AS slot,json_extract(body,'$.schema_version') AS schema_version,"
        "json_extract(body,'$.version') AS version,json_extract(body,'$.published_version') AS published_version "
        "FROM entries WHERE dataset=? AND frequency=? AND day=?", entry.key,
    )
    partition = [{k: row[k] for k in ("id", "slot", "version", "published_version")}
                 | {"sparse": row["schema_version"] == MAGNET_ENTRY_VERSION} for row in rows]
    previous = connection.execute("SELECT body FROM entries WHERE hash=?", (entry.info_hash,)).fetchone()
    prior = Entry(**json.loads(previous[0])) if previous else None
    facts = {"incoming": _identity_evidence(entry), "prior": _identity_evidence(prior) if prior else None,
             "partition": partition}
    if prior and not prior.sparse and not entry.sparse:
        facts.update(old_rich=_field_digests(prior), new_rich=_field_digests(entry))
    plan = manage("inventory.resolve", facts)
    original = prior if plan["base"] == "prior" else entry
    return replace(original, **plan["changes"]) if plan["changes"] else original, plan["slot"]


def write_entry(connection, entry):
    entry, slot = _resolve_entry(connection, entry)
    connection.execute(
        "INSERT INTO entries VALUES(?,?,?,?,?,?) ON CONFLICT(hash) DO UPDATE SET "
        "version=excluded.version, body=excluded.body",
        (entry.info_hash, *entry.key, slot, json.dumps(entry.to_dict())),
    )
    return entry


def _selected_entries(connection, where, parameters, start=None, end=None, *, latest=False):
    rows = connection.execute(
        "SELECT hash,dataset,frequency,day,version AS slot,COALESCE(json_extract(body,'$.start_date'),'') AS start,"
        "COALESCE(json_extract(body,'$.end_date'),'') AS end FROM entries WHERE " + where, parameters,
    ).fetchall()
    if not rows:
        return []
    positions = manage("inventory.select", {
        "entries": [{k: row[k] for k in ("dataset", "frequency", "day", "slot", "start", "end")} for row in rows],
        "first": start, "last": end, "latest": latest,
    })
    selected = [rows[i]["hash"] for i in positions]
    bodies = _entries_by_hash(connection, selected)
    return [bodies[identity] for identity in selected]


def _entries_by_hash(connection, identities):
    entries = {}
    hashes = list(dict.fromkeys(identities))
    for start in range(0, len(hashes), 500):
        batch = hashes[start : start + 500]
        placeholders = ",".join("?" for _ in batch)
        for row in connection.execute(f"SELECT hash,body FROM entries WHERE hash IN ({placeholders})", batch):
            entries[row["hash"]] = Entry(**json.loads(row["body"]))
    return entries


@lru_cache(maxsize=6)
def _checks_children(kind, sparse):
    return manage("inventory.stale", {"kind": kind, "sparse": sparse, "needs_children": True})


class EntryRepository(Database):
    def validate_entry(self, entry):
        """Check the immutable identity and resolve its local revision without writing."""
        entry.validate(self.root)
        with self.db() as connection:
            connection.execute("BEGIN")
            return _resolve_entry(connection, entry)[0]

    def add_entry(self, entry):
        entry.validate(self.root)
        with self.db() as connection:
            connection.execute("BEGIN IMMEDIATE")
            return write_entry(connection, entry)

    def add_magnet(self, entry):
        manage("inventory.magnet", {"sparse": entry.sparse})
        return self.add_entry(entry)

    def entries(self, dataset=None, frequency=None, start_date=None, end_date=None, latest=True):
        predicates = {k: v for k, v in (("dataset", dataset), ("frequency", frequency)) if v}
        where = " AND ".join(f"{name}=?" for name in predicates) or "1=1"
        with self.db() as c:
            c.execute("BEGIN")
            return _selected_entries(c, where, list(predicates.values()), start_date, end_date, latest=latest)

    def entries_by_hash(self, identities):
        with self.db() as db:
            return _entries_by_hash(db, identities)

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
        with self.db() as db:
            rows = db.execute(
                """SELECT e.day, e.version AS slot,
                          json_extract(e.body, '$.schema_version') AS schema_version,
                          json_extract(e.body, '$.daily_sources."' || e.day || '"') AS digest
                   FROM json_each(?) AS span CROSS JOIN entries AS e
                   WHERE e.dataset=? AND e.frequency=?
                     AND e.day BETWEEN json_extract(span.value,'$[0]') AND json_extract(span.value,'$[1]')""",
                (json.dumps(spans), dataset, frequency),
            )
            return [{"day": row["day"], "slot": row["slot"], "sparse": row["schema_version"] == MAGNET_ENTRY_VERSION,
                     "digest": row["digest"]} for row in rows]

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
            c.execute("BEGIN")
            return _selected_entries(c, "dataset=? AND frequency=? AND day=?", key)

    def active_revision(self, key):
        with self.db() as c:
            row = c.execute(
                f"SELECT e.body,a.verified_at,a.mtime_ns,a.size,{_VERIFICATION_COLUMN} FROM active a "
                "JOIN entries e ON e.hash=a.hash LEFT JOIN bt_verified_versions b ON b.hash=a.hash "
                "WHERE a.dataset=? AND a.frequency=? AND a.day=?",
                key,
            ).fetchone()
        return (Entry(**json.loads(row[0])), dict(row)) if row is not None else None
