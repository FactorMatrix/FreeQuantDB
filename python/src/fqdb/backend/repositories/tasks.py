"""Transfer queue, visible task history and audit reports."""

import json

from fqdb.backend.spring import manage
from fqdb.catalog.models import Entry
from fqdb.util import now
from .database import Database
from .entries import write_entry

class TaskRepository(Database):
    def enqueue(self, entry, force=False, kind="day"):
        identity = entry.info_hash if isinstance(entry, Entry) else entry["info_hash"]
        return self._task_storage("task_enqueue", id=identity,
                                  entry=entry.to_dict() if isinstance(entry, Entry) else entry,
                                  force=force, kind=kind)

    def enqueue_subscription(self, entries, subscription_id):
        """Create only unseen tasks, preserving every existing task decision."""
        if not entries:
            return []
        inserted = []
        with self.db() as c:
            c.execute("BEGIN IMMEDIATE")
            for entry in entries:
                identity = entry.info_hash
                if c.execute("SELECT 1 FROM tasks WHERE id=?", (identity,)).fetchone():
                    continue
                entry = write_entry(c, entry)
                body = {
                    "kind": "day",
                    "entry": entry.to_dict(),
                    "origin": "subscription",
                    "subscription_id": subscription_id,
                }
                c.execute(
                    "INSERT INTO tasks(id,body,status,updated_at) VALUES(?,?,'queued',?)",
                    (identity, json.dumps(body), now()),
                )
                inserted.append(identity)
        return inserted

    def subscription_tasks(self, subscription_id, statuses):
        placeholders = ",".join("?" for _ in statuses)
        with self.db() as c:
            return [
                self._task_record(row)
                for row in c.execute(
                    f"SELECT * FROM tasks WHERE status IN ({placeholders}) "
                    "AND json_extract(body,'$.subscription_id')=?",
                    (*statuses, subscription_id),
                )
            ]

    @staticmethod
    def _task_record(row):
        return dict(row) | {"body": json.loads(row["body"]), "metrics": json.loads(row["metrics"])}

    def tasks(self, *, newest_first=False, visible_only=False, status=None):
        direction = "DESC" if newest_first else "ASC"
        conditions = []
        if status is not None:
            conditions.append("status=?")
        if visible_only:
            conditions.append("NOT EXISTS (SELECT 1 FROM hidden_task_history WHERE id=tasks.id)")
        where = " WHERE " + " AND ".join(conditions) if conditions else ""
        args = () if status is None else (status,)
        with self.db() as c:
            rows = c.execute(f"SELECT * FROM tasks{where} ORDER BY updated_at {direction},id", args).fetchall()
        return [self._task_record(row) for row in rows]

    def tasks_by_ids(self, identities):
        records = {}
        with self.db() as connection:
            for start in range(0, len(identities), 500):
                batch = identities[start:start + 500]
                placeholders = ",".join("?" for _ in batch)
                rows = connection.execute(f"SELECT * FROM tasks WHERE id IN ({placeholders})", batch)
                records.update((row["id"], self._task_record(row)) for row in rows)
        return records

    def resume_tasks(self, identities, transition):
        """Apply an explicit restart to eligible task rows and their history in one transaction."""
        self._task_storage("task_resume", ids=list(identities), transition=transition)

    def scheduled_tasks(self, authorized_ids, states, *, first_only=False):
        if not authorized_ids:
            return []
        placeholders = ",".join("?" for _ in states)
        order = "LIMIT 1" if first_only else "ORDER BY t.updated_at,t.id"
        # Drive the lookup from the current authorization set, even with large histories.
        with self.db() as connection:
            return connection.execute(
                "SELECT t.id,t.status,t.next_retry FROM json_each(?) AS a "
                "CROSS JOIN tasks AS t ON t.id=a.value "
                f"WHERE t.status IN ({placeholders}) {order}",
                (json.dumps(list(authorized_ids)), *states),
            ).fetchall()

    def overview_tasks(self, catalog_ids):
        """Read visible history and the tasks needed for package statuses in one snapshot."""
        with self.db() as connection:
            rows = connection.execute(
                "SELECT t.*, h.id IS NULL AS history_visible FROM tasks t "
                "LEFT JOIN hidden_task_history h ON h.id=t.id "
                "WHERE h.id IS NULL OR t.id IN (SELECT value FROM json_each(?)) "
                "ORDER BY t.updated_at DESC,t.id",
                (json.dumps(list(catalog_ids)),),
            ).fetchall()
        for row in rows:
            task = self._task_record(row)
            visible = bool(task.pop("history_visible"))
            yield task, visible

    def task(self, id):
        return self._task_storage("task_get", id=id)

    def _task_storage(self, operation, **args):
        if self._check_available is not None:
            self._check_available()
        return manage("storage." + operation, {"path": str(self.path), **args})

    def download_activity(self, *, include_failed):
        """Read the live dashboard indicators without loading task bodies or metrics."""
        return self._task_storage("task_activity", include_failed=include_failed)

    def set_task(self, id, **values):
        self._task_storage("task_set", id=id, values=values)

    def remove_task_history(self, id):
        return self._task_storage("remove_task_history", id=id)

    def clear_task_history(self):
        """Hide finished rows while retaining task decisions for scheduled downloads."""
        return self._task_storage("clear_task_history")

    def report(self, body):
        with self.db() as c:
            cur = c.execute("INSERT INTO reports(created_at,body) VALUES(?,?)", (now(), json.dumps(body)))
            return cur.lastrowid

    def reports(self):
        with self.db() as c:
            return [
                dict(r) | {"body": json.loads(r["body"])}
                for r in c.execute("SELECT * FROM reports ORDER BY id DESC LIMIT 50")
            ]
