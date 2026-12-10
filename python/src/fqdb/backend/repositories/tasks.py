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
        return self._task_storage("task_subscription", id=subscription_id, states=list(statuses))

    def tasks(self, *, newest_first=False, visible_only=False, status=None):
        return self._task_storage("task_list", newest_first=newest_first, visible_only=visible_only, status=status)

    def tasks_by_ids(self, identities):
        return {row["id"]: row for row in self._task_storage("task_by_ids", ids=list(identities))}

    def resume_tasks(self, identities, transition):
        """Apply an explicit restart to eligible task rows and their history in one transaction."""
        self._task_storage("task_resume", ids=list(identities), transition=transition)

    def scheduled_tasks(self, authorized_ids, states, *, first_only=False):
        if not authorized_ids:
            return []
        return self._task_storage("task_scheduled", ids=list(authorized_ids), states=list(states), first_only=first_only)

    def overview_tasks(self, catalog_ids):
        """Read visible history and the tasks needed for package statuses in one snapshot."""
        for task in self._task_storage("task_overview", ids=list(catalog_ids)):
            yield task, bool(task.pop("history_visible"))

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
        return self._task_storage("report_create", body=body)

    def reports(self):
        return self._task_storage("reports")
