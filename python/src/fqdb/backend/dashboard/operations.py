"""Task, transfer and configuration views for the dashboard."""

from fqdb.catalog.magnet import default_catalog_source
from fqdb.layout import runtime_path
from fqdb.backend.spring import manage
from fqdb.util import FQDBError
from .rows import page, task_row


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
                "provision": self.owner.seeding.status(),
                "provider_issues": self.owner.seeding.issues,
                "settings": self.owner.config.read(),
                "transfers": transfers,
                "download_rate": sum(t["download_rate"] for t in transfers),
                "upload_rate": sum(t["upload_rate"] for t in transfers),
                **self.owner.upload_policy_status(),
                "peer_connections": sum(t["peers"] for t in transfers),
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
        if activity not in ("true", "false"):
            raise FQDBError("activity must be true or false")
        result = self.store.download_activity(include_failed=activity == "true")
        result["ids"] = self.owner.transfers.authorized_downloads(result["ids"])
        return result

    def tasks(
        self, dataset=None, frequency=None, status=None, month=None, offset=0, limit=50, *,
        exact_month=None, status_group=None,
    ):
        rows = [
            task_row(self.owner.transfers.task_state(task))
            for task in self.store.tasks(newest_first=True, visible_only=True)
        ]
        offset, limit = max(0, int(offset)), min(200, max(1, int(limit)))
        return manage("downloads.list", {
            "rows": rows, "dataset": dataset, "frequency": frequency, "status": status,
            "month": month, "exact_month": exact_month, "status_group": status_group,
            "offset": min(offset, len(rows)), "limit": limit,
        }) | {"offset": offset, "limit": limit}

    def plan(self, **args):
        offset, limit = args.pop("offset", 0), args.pop("limit", 50)
        result = self.owner.dispatch("plan", args)
        items = result.pop("items")
        return (
            page(items, offset, limit)
            | result
            | {
                "ready": sum(i["action"] == "ready" for i in items),
                "revision": sum(i["action"] == "revision" for i in items),
                "to_download": sum(i["action"] in ("revision", "verify_or_download") for i in items),
                "no_magnet": sum(i["action"] == "no_magnet" for i in items),
            }
        )
