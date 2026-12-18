"""Connect the file catalog to explicit download and refresh operations."""

from fqdb.backend.spring import manage, wait_native_job
from fqdb.catalog.magnet import MagnetCatalog, default_catalog_source
from fqdb.catalog.models import Entry
from fqdb.util import FQDBError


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

    def preview(self, dataset, frequency=None, start_date=None, end_date=None, year=None, month=None,
                *, granularity=None, allow_daily_fallback=False):
        return self.plan(dict(dataset=dataset, frequency=frequency, start_date=start_date, end_date=end_date,
                              year=year, month=month, granularity=granularity,
                              allow_daily_fallback=allow_daily_fallback))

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

    def _submit(self, operation, body):
        with self.owner.lock:
            result = self.inspect(operation=operation, body=body)
            if result["task_ids"]:
                self.owner.transfers.activate(result["task_ids"])
            return result

    def plan(self, scope, *, download=False):
        body = {key: str(value) if value and key in ("start_date", "end_date") else value
                for key, value in scope.items()}
        if download:
            return self._submit("catalog.enqueue", body)
        return self.inspect(operation="catalog.plan", body=body)

    def download_package(self, catalog_path):
        return self._submit("catalog.download_package", {"catalog_path": catalog_path})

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
