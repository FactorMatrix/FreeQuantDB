"""Task, transfer and configuration views for the dashboard."""

from fqdb.catalog.magnet import default_catalog_source
from fqdb.layout import runtime_path
from fqdb.backend.spring import manage
from .rows import task_facts


class OperationViews:
    def __init__(self, owner):
        self.owner = owner
        self.store = owner.store

    def settings(self):
        return {
            "settings": self.owner.config.read(),
            "default_catalog_source": default_catalog_source(),
            "data_dir": str(self.store.root),
            "subscriptions": self.store.subscriptions(),
        }

    def runtime(self):
        with self.owner.lock:
            transfers = self.owner.transfer_status()
            if transfers:
                entries = self.store.entries_by_hash(t["id"] for t in transfers)
                for transfer in transfers:
                    entry = entries.get(transfer["id"])
                    transfer.update(
                        dataset=entry.dataset if entry else None,
                        frequency=entry.frequency if entry else None,
                        date=entry.trading_date if entry else None,
                        period_kind=entry.period_kind if entry else None,
                        period=entry.period if entry else None,
                    )
            return {
                "provider": self.owner.seeding.enabled,
                "provision": self.owner.seeding.status(transfers),
                "provider_issues": self.owner.seeding.issues,
                "settings": self.owner.config.read(),
                "transfers": transfers,
                **manage("downloads.runtime_totals", {"rows": transfers}),
                **self.owner.upload_policy_status(),
                "data_dir": str(self.store.root),
                "last_error": self.owner.last_error,
                "subscriptions": self.store.subscriptions(),
            }

    def reports(self):
        return self.store.reports()

    def logs(self):
        path = runtime_path(self.owner.config.root, "logs") / "service.log"
        if not path.exists():
            return {"text": "Foreground service: logs are written to its terminal"}
        with path.open("rb") as stream:
            stream.seek(max(0, path.stat().st_size - 32000))
            return {"text": stream.read().decode(errors="replace")}

    def layout(self, **filters):
        root = self.store.root
        paths = {"data": root / "data", "catalog": root / "catalog"}
        paths.update({name: runtime_path(root, name) for name in ("state", "staging", "imports", "logs")})
        return {
            "data_dir": str(root),
            "layout": "current",
            "format_version": 2,
            "paths": {name: {"path": str(path), "exists": path.is_dir()} for name, path in paths.items()},
        }

    def features(self, **filters):
        with self.owner.lock:
            return self.owner.management_status()

    def publisher_options(self):
        return {
            "items": [
                {"dataset": schema["id"], "frequency": frequency}
                for schema in self.store.datasets()
                for frequency in schema["frequencies"]
            ]
        }

    def coverage_downloads(self, activity="false"):
        return self.download_activity(include_failed=manage("workbench.activity", {"activity": activity}))

    def download_activity(self, *, include_failed):
        result = self.store.download_activity(include_failed=include_failed)
        result["ids"] = self.owner.transfers.authorized_downloads(result["ids"])
        return result

    def tasks(
        self, dataset=None, frequency=None, status=None, month=None, offset=0, limit=50, *,
        exact_month=None, status_group=None,
    ):
        tasks = self.store.tasks(newest_first=True, visible_only=True)
        rows = [task_facts(task) for task in self.owner.transfers.task_states(tasks)]
        offset, limit = max(0, int(offset)), min(200, max(1, int(limit)))
        return manage("workbench.tasks", {
            "rows": rows, "dataset": dataset, "frequency": frequency, "status": status,
            "month": month, "exact_month": exact_month, "status_group": status_group,
            "offset": min(offset, len(rows)), "limit": limit,
        }) | {"offset": offset, "limit": limit}

    def plan(self, **args):
        offset, limit = args.pop("offset", 0), args.pop("limit", 50)
        result = self.owner.dispatch("plan", args)
        items = result.pop("items")
        offset, limit = max(0, int(offset)), min(200, max(1, int(limit)))
        view = manage("downloads.plan_view", {
            "actions": [item["action"] for item in items], "offset": min(offset, len(items)), "limit": limit,
        })
        visible = items[view.pop("from"):view.pop("to")]
        return result | view | {"items": visible, "offset": offset, "limit": limit}
