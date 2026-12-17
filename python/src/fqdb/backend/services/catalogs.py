"""Connect the file catalog to explicit download and refresh operations."""

from dataclasses import replace
from functools import lru_cache

from fqdb.backend.spring import manage, wait_native_job
from fqdb.catalog.magnet import MagnetCatalog, default_catalog_source
from fqdb.catalog.models import Entry
from fqdb.util import FQDBError


def scope_bounds(start_date=None, end_date=None, year=None, month=None):
    bounds = manage("dataset.bounds", {
        "start_date": str(start_date) if start_date else None,
        "end_date": str(end_date) if end_date else None,
        "year": year, "month": month,
    })
    return bounds["first"], bounds["last"]


def plan_periods(packages, first, last, **options):
    keys = ("period_kind", "path", "start_date", "end_date", "daily_rows", "magnet_status", "local_status")
    result = manage("dataset.plan", {
        "packages": [{key: package[key] for key in keys} for package in packages],
        "start": first, "end": last, **options,
    })
    return [packages[i] for i in result["positions"]], result["expected"], result["fallback"]


def _package_options(body):
    return {key: body[key] for key in ("granularity", "year", "month", "allow_daily_fallback") if key in body}


def _scope_snapshot(snapshot, dataset, frequency, first, last):
    scope = f"{dataset}/{frequency}"
    descriptor = next((row for row in snapshot["datasets"] if row["scope"] == scope), {})
    provided = descriptor.get("provided_range")
    scoped = [item for item in snapshot["packages"] if item["scope"] == scope]
    plan = manage("catalog.scope_candidates", {
        "first": first, "last": last, "provided": provided, "states": descriptor.get("period_states", {}),
        "packages": [{key: item[key] for key in ("period", "daily_rows")} for item in scoped],
    })
    return [scoped[i] for i in plan["positions"]], descriptor, plan["states"], provided


def _empty_plan_status(preview):
    return manage("catalog.empty_status", {"first": preview["start_date"], "last": preview["end_date"],
                                         "state_count": len(preview["period_states"])})


@lru_cache(maxsize=64)
def _item_action(magnet_status, version_status):
    return manage("catalog.item", {"magnet_status": magnet_status, "version_status": version_status})


class Catalogs:
    def __init__(self, owner):
        self.owner, self.store, self.config = owner, owner.store, owner.config
        self.catalog = MagnetCatalog(self.store.root)

    def inspect(self, *, deep=False, catalog_path=None, scope=None, readonly=False, include_task_history=False,
                operation="catalog.inspect_files", **options):
        engine = self.owner._engine
        return self.catalog._read_catalog(
            operation, deep=deep, path=catalog_path, scope=scope, readonly=readonly,
            history=include_task_history, session=engine._id if engine else None,
            authorized=list(self.owner.transfers._authorized), **options,
        )

    def _package(self, path, *, deep=False):
        packages = self.inspect(catalog_path=path, deep=deep)["packages"]
        if len(packages) != 1:
            raise FQDBError(f"No visible catalog package: {path}")
        return packages[0]

    def check_package(self, catalog_path):
        return self._package(catalog_path, deep=True)

    def verify_hash(self, catalog_path):
        return self.catalog._read_catalog("catalog.verify_hash", path=catalog_path)

    def _entry(self, package):
        value = Entry.from_magnet(
            package["dataset"], package["frequency"], package["period"], package["magnet"]
        )
        return replace(value, size=package["size_bytes"])

    def _item(self, package):
        action = _item_action(package["magnet_status"], package.get("version_status"))
        entry = None if action == "no_magnet" else self.store.validate_entry(self._entry(package)).to_dict()
        return {"entry": entry, "package": package, "action": action, "local": package["local_status"]}

    def preview(
        self,
        dataset,
        frequency=None,
        start_date=None,
        end_date=None,
        year=None,
        month=None,
        *,
        granularity=None,
        allow_daily_fallback=False,
    ):
        if dataset is None or frequency is None:
            index = self.catalog.resolve_scope(dataset, frequency)
            dataset, frequency = index["dataset"], index["frequency"]
        first, last = scope_bounds(start_date, end_date, year, month)
        snapshot = self.inspect(scope=f"{dataset}/{frequency}")
        candidates, descriptor, period_states, provided = _scope_snapshot(snapshot, dataset, frequency, first, last)
        selected, expected, fallback = plan_periods(
            candidates, first, last,
            granularity=granularity,
            year=year,
            month=month,
            allow_daily_fallback=allow_daily_fallback,
        )
        items = [self._item(item) for item in selected]
        schema = self.store.catalog_market_schema(descriptor)
        calendar = schema.calendars.get(frequency, []) if schema else []
        preview = {
            "dataset": dataset,
            "frequency": frequency,
            "start_date": first,
            "end_date": last,
            "items": items,
            "period_states": period_states,
            "provided_range": provided,
            "expected_kind": expected,
            "stale_packages": [],
        }
        preview.update(manage("catalog.preview", {
            "first": first, "last": last, "state_count": len(period_states), "calendar": bool(calendar),
            "kinds": sorted({p["period_kind"] for p in candidates}), "fallback": fallback,
            "allow_fallback": allow_daily_fallback,
            "items": [{"action": item["action"], "size": (item["entry"] or {}).get("size", 0)} for item in items],
        }))
        return preview

    def _enqueue(self, items, *, resume_paused=False):
        with self.owner.lock:
            ids = self.store._storage(
                "task_packages", root=str(self.store.root), resume=resume_paused,
                items=[{"action": item["action"], "package": {key: item["package"].get(key) for key in
                       ("dataset", "frequency", "period", "magnet", "size_bytes")}} for item in items],
            )
            self.owner.transfers.activate(ids)
        return ids

    def subscription_candidates(self, body, refreshed):
        result = wait_native_job("subscriptions.packages", {"root": str(self.store.root), "body": body, "snapshot": refreshed})
        return [Entry(**row) for row in result["entries"]], result["observed"]

    def enqueue_subscription(self, entries, identity):
        with self.owner.lock:
            tasks = self.store.enqueue_subscription(entries, identity)
            self.owner.transfers.activate(tasks, queued=True)
        return tasks

    def resume_subscription(self, body):
        ids = manage("subscriptions.resume_ids", {"root": str(self.store.root), "body": body})
        self.owner.transfers.activate(ids)

    def plan(self, scope, *, download=False):
        preview = self.preview(**scope)
        if not download:
            return preview
        status = manage("dataset.enqueue", {
            "publication_status": preview.get("publication_status"),
            "fallback_required": preview["fallback_required"],
            "daily_fallback_selected": preview["daily_fallback_selected"],
            "has_granularities": bool(preview["available_granularities"]),
            "items": [{"action": item["action"], "local": item["local"]} for item in preview["items"]],
            "empty_status": _empty_plan_status(preview) if not preview["items"] else None,
        })
        ids = []
        if status == "enqueue":
            ids = self._enqueue(preview["items"])
            status = "queued" if ids else "complete"
        return {"task_ids": ids, "plan": preview, "status": status}

    def download_package(self, catalog_path):
        package = self._package(catalog_path)
        if package["magnet_status"] != "available":
            raise FQDBError(f"Package has no usable magnet link: {catalog_path}")
        ids = self._enqueue([self._item(package)], resume_paused=True)
        return {"task_ids": ids, "package": package, "status": "queued" if ids else "complete"}

    def export(self, output_dir, *, dry_run=False, **scope):
        from fqdb.publish.catalog import export_public_catalog

        return export_public_catalog(self.store, output_dir, dry_run=dry_run, **scope)

    def _source_operation(self, operation, source, **fields):
        self.config.check_available()
        return wait_native_job(operation, {
            "root": str(self.store.root), "default_source": default_catalog_source(), "source": source, **fields,
        })["value"]

    def refresh(self, body):
        with self.owner.storage_lock:
            return self._source_operation("catalog.refresh", body.get("source"))

    def add(self, source):
        with self.owner.storage_lock:
            return self._source_operation("catalog.refresh", source, activate=True)

    def save_source(self, source, previous=None, make_default=False):
        return self._source_operation("catalog.save_source", source, previous=previous, make_default=make_default)

    def test_source(self, source):
        if not isinstance(source, str) or not source.strip() or not source.strip().isprintable():
            raise FQDBError("A catalog source address is required")
        return self.catalog.test_source(source.strip())

    def remove(self, source):
        return self._source_operation("catalog.remove_source", source)

    def import_local(self, source, relative=None):
        with self.owner.storage_lock:
            return self.catalog.import_local(source, relative=relative)

    def scan(self, *, deep=False, progress=None):
        return self.inspect(deep=deep)
