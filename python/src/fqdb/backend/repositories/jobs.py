"""SQLite records and atomic state transitions for bounded service jobs."""

import json
from functools import lru_cache

from fqdb.backend.spring import manage
from fqdb.util import FQDBError, now


@lru_cache(maxsize=1)
def _transition_sources():
    return manage("jobs.transitions", {})


class JobRepository:
    def __init__(self, database):
        self.database = database
        with database.db() as connection:
            connection.execute("""CREATE TABLE IF NOT EXISTS service_jobs(
                id TEXT PRIMARY KEY,kind TEXT,args TEXT,status TEXT,progress REAL,
                detail TEXT,result TEXT,error TEXT,created_at TEXT,updated_at TEXT)""")

    def has_unfinished(self, identities, excluded_kinds):
        with self.database.db() as connection:
            rows = connection.execute("SELECT id,kind FROM service_jobs WHERE status IN ('queued','running')")
            return any(row["id"] in identities and row["kind"] not in excluded_kinds for row in rows)

    def queued(self, authorized, active):
        with self.database.db() as connection:
            return connection.execute(
                "SELECT id,kind FROM service_jobs WHERE status='queued' "
                "AND id IN (SELECT value FROM json_each(?)) "
                "AND id NOT IN (SELECT value FROM json_each(?)) ORDER BY created_at",
                (json.dumps(sorted(authorized)), json.dumps(sorted(active))),
            ).fetchall()

    def create(self, identity, kind, args):
        with self.database.db() as connection:
            connection.execute(
                "INSERT INTO service_jobs VALUES(?,?,?,'queued',0,NULL,NULL,NULL,?,?)",
                (identity, kind, json.dumps(args), now(), now()),
            )

    @staticmethod
    def _record(row):
        return dict(row) | {
            "args": json.loads(row["args"]),
            "result": json.loads(row["result"]) if row["result"] else None,
        }

    def get(self, identity):
        with self.database.db() as connection:
            row = connection.execute("SELECT * FROM service_jobs WHERE id=?", (identity,)).fetchone()
        if row is None:
            raise FQDBError("Unknown service job")
        return self._record(row)

    def recent(self):
        with self.database.db() as connection:
            rows = connection.execute("SELECT * FROM service_jobs ORDER BY created_at DESC LIMIT 50").fetchall()
        return [self._record(row) for row in rows]

    def update(self, identity, values):
        if not values.keys() <= {"status", "progress", "detail", "result", "error"}:
            raise FQDBError("Invalid job update")
        permitted = _transition_sources().get(values.get("status", ""))
        if not permitted:
            raise FQDBError("Invalid job state transition")
        updates = values | {"updated_at": now()}
        with self.database.db() as connection:
            changed = connection.execute(
                "UPDATE service_jobs SET "
                + ",".join(k + "=?" for k in updates)
                + " WHERE id=? AND status IN ("
                + ",".join("?" for _ in permitted)
                + ")",
                (*updates.values(), identity, *permitted),
            )
            return bool(changed.rowcount)
