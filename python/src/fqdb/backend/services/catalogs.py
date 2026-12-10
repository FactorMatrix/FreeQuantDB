"""Connect the file catalog to explicit download and refresh operations."""

from dataclasses import replace
from functools import lru_cache
from stat import S_ISREG

from fqdb.backend.spring import manage
from fqdb.bt.torrents import MAX_METADATA, torrent_cache_path, validate_daily, verify_pieces
from fqdb.catalog.magnet import MagnetCatalog, default_catalog_source
from fqdb.catalog.models import Entry
from fqdb.catalog.remote import source_root
from fqdb.backend.repositories.market import local_sparse_dates
from fqdb.util import FQDBError, now, safe_path, sha256
from fqdb.validation.coverage import dates
from fqdb.validation.files import inspect_file_stat
from fqdb.backend.transfer_policy import transfer_rules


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


@lru_cache(maxsize=64)
def _should_enqueue(action):
    return manage("catalog.queueable", {"action": action})


@lru_cache(maxsize=64)
def _force_task(status, resume):
    return manage("catalog.force", {"status": status, "resume": resume})


class Catalogs:
    def __init__(self, owner):
        self.owner, self.store, self.config = owner, owner.store, owner.config
        self.catalog = MagnetCatalog(self.store.root)

    def _matches_active_file(self, package, evidence):
        # An old release can have a different row count or size from the new descriptor.
        # Recognize its own recorded stat and readable Parquet footer.
        if not package["observed"].get("rows"):
            return False
        try:
            stat = safe_path(self.store.root, package["file"]).stat()
        except FileNotFoundError:
            return False
        return S_ISREG(stat.st_mode) and (stat.st_size, stat.st_mtime_ns) == evidence[1:]

    def inspect(self, *, deep=False, catalog_path=None, scope=None, readonly=False, include_task_history=False):
        scanned = self.catalog.scan(
            deep=deep, path=catalog_path, scope=scope, readonly=readonly, include_file_stat=readonly,
        )
        identities = {package.get("info_hash") for package in scanned["packages"]} - {None}
        tasks = {}
        if include_task_history:
            history = []
            recorded = list(self.store.overview_tasks(identities))
            projected_rows = self.owner.transfers.task_states(task for task, _ in recorded)
            for (task, visible), projected in zip(recorded, projected_rows):
                if visible:
                    history.append(projected)
                if task["id"] in identities:
                    tasks[task["id"]] = projected
            scanned["visible_tasks"] = history
        elif identities:
            records = self.store.tasks_by_ids(list(identities))
            tasks = {task["id"]: task for task in self.owner.transfers.task_states(records.values())}
        if not scanned["packages"]:
            return scanned
        selected = scanned["datasets"][0] if scope is not None or catalog_path is not None else None
        active = self.store.active_file_evidence(
            (selected["dataset"], selected["frequency"]) if selected else None
        )
        versions = []
        for package in scanned["packages"]:
            file_stat = package.pop("_file_stat", None)
            previous = active.get(package["file"])
            identity = package.get("info_hash")
            package["task"] = tasks.get(identity)
            same = False
            if previous and identity:
                same = (
                    bool(package["observed"].get("rows")) and file_stat == previous[1:]
                    if readonly else self._matches_active_file(package, previous)
                )
            versions.append({
                "file": package["file"], "local_hash": previous[0] if previous else None, "info_hash": identity,
                "local_status": package["local_status"], "same_file": same,
            })
        for offset in range(0, len(versions), 256):
            decisions = manage("catalog.versions", {"packages": versions[offset:offset + 256]})
            for package, decision in zip(scanned["packages"][offset:offset + 256], decisions, strict=True):
                if issue := decision.pop("issue", None):
                    package["issues"].append(issue)
                package.update(decision)
        return scanned

    def _package(self, path, *, deep=False):
        packages = self.inspect(catalog_path=path, deep=deep)["packages"]
        if len(packages) != 1:
            raise FQDBError(f"No visible catalog package: {path}")
        return packages[0]

    def check_package(self, catalog_path):
        return self._package(catalog_path, deep=True)

    def verify_hash(self, catalog_path):
        package = self.catalog.package_descriptor(catalog_path)
        root = self.store.root
        path = safe_path(root, package["file"])

        def stamp(local_file):
            stat = local_file.stat()
            if not S_ISREG(stat.st_mode):
                raise FQDBError("The selected package is not a regular file")
            return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns

        try:
            before = stamp(path)
        except FileNotFoundError:
            return {"status": "missing", "method": None}
        identity = package["info_hash"]
        if not identity and not package.get("sha256"):
            return {"status": "unavailable", "method": None}
        entry = self.store.entries_by_hash([identity]).get(identity) if identity else None
        expected = package.get("sha256") or (entry and entry.sha256)
        if expected:
            actual = sha256(path)
            valid = actual == expected
            result = {"method": "sha256", "expected": expected, "actual": actual}
        else:
            entry = self._entry(package)
            metadata = torrent_cache_path(root, entry)
            try:
                if not metadata.is_file():
                    return {"status": "unavailable", "method": None}
                with metadata.open("rb") as stream:
                    payload = stream.read(MAX_METADATA + 1)
                    validate_daily(payload, entry, root)
            except (FileNotFoundError, RuntimeError, FQDBError):
                return {"status": "unavailable", "method": None}
            valid = verify_pieces(payload, path)
            result = {"method": "bt_pieces"}
        if (
            stamp(safe_path(root, package["file"])) != before
            or self.catalog.package_descriptor(catalog_path) != package
        ):
            raise FQDBError("文件或磁力目录在校验期间发生了变化，请重新校验。")
        return result | {"status": "verified" if valid else "mismatch"}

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
        ids = []
        with self.owner.lock:
            for item in items:
                if not _should_enqueue(item["action"]):
                    continue
                entry = self.store.add_magnet(self._entry(item["package"]))
                old = self.store.task(entry.info_hash)
                force = old is not None and _force_task(old["status"], resume_paused)
                ids.append(self.store.enqueue(entry, force=force))
            self.owner.transfers.activate(ids)
        return ids

    def subscription_candidates(self, body, refreshed):
        """Plan automatic enrollment from the same snapshot as the catalog check."""
        dataset, frequency = body["dataset"], body["frequency"]
        identity = f"{dataset}/{frequency}"
        first, last = scope_bounds(*(body.get(key) for key in ("start_date", "end_date", "year", "month")))
        candidates, descriptor, _, _ = _scope_snapshot(refreshed, dataset, frequency, first, last)
        packages = [p for p in candidates if p["magnet_status"] == "available"]
        previous = self.store.subscription_packages(identity)
        selected, _, _ = plan_periods(packages, first, last, **_package_options(body))
        changes = manage("catalog.enroll_changes", {
            "first": first, "last": last, "previous": previous,
            "packages": [{k: p[k] for k in ("path", "info_hash")} for p in packages],
            "selected": [{k: p[k] for k in ("path", "info_hash", "end_date")} for p in selected],
            "added": refreshed.get("added", []), "updated": refreshed.get("updated", []),
        })
        if changes["unchanged"]:
            return [], None
        observed = changes["observed"]
        selected = [selected[i] for i in changes["positions"]]
        if not selected:
            return [], observed

        matches = self._missing_subscription_packages(descriptor, selected, first, last, previous or {})
        return [self._entry(package).validate(self.store.root) for package in matches], observed

    def _missing_subscription_packages(self, descriptor, selected, first, last, previous):
        dataset, frequency = descriptor["dataset"], descriptor["frequency"]
        start = max(min(p["start_date"] for p in selected), first or "")
        end = min(max(p["end_date"] for p in selected), last or "9999-12-31")
        active = self.store.active(dataset, frequency, start, end)
        if not active:
            return selected

        local = {e.file: e.info_hash for e, _ in active}
        verified = []
        for entry, evidence in active:
            try:
                stat = safe_path(self.store.root, entry.file).stat()
            except FileNotFoundError:
                continue
            if inspect_file_stat(stat, entry, evidence)["file"] == "verified_cached":
                verified.append((entry, evidence))
        ready = {entry.info_hash for entry, _ in verified}
        schema = self.store.catalog_market_schema(descriptor)
        proof = manage("catalog.enroll_proof", {
            "local": local, "ready": sorted(ready), "previous": previous, "market": schema is not None,
            "first": first, "last": last,
            "packages": [{k: p[k] for k in ("info_hash", "file", "path", "daily_rows")} | {"rollup": bool(p.get("rollup"))}
                         for p in selected],
        })
        wanted = set(proof["wanted"])
        if not wanted:
            positions = manage("catalog.uncovered", proof | {"covered": []})
            return [selected[i] for i in positions]
        covered = set()
        for entry, evidence in verified:
            if entry.sparse:
                if not any(d in wanted for d in dates(max(start, entry.start), min(end, entry.end))):
                    continue
                try:
                    covered.update(local_sparse_dates(self.store, schema, frequency, [(entry, evidence)]))
                except (OSError, ValueError):
                    # Unreadable local dates cannot establish package coverage.
                    continue
            else:
                covered.update(entry.days)
        positions = manage("catalog.uncovered", proof | {"covered": sorted(covered)})
        return [selected[i] for i in positions]

    def enqueue_subscription(self, entries, identity):
        with self.owner.lock:
            tasks = self.store.enqueue_subscription(entries, identity)
            self.owner.transfers.activate(tasks, queued=True)
        return tasks

    def resume_subscription(self, body):
        """Recover this subscription's pending work after an explicit Gateway start."""
        identity = f"{body['dataset']}/{body['frequency']}"
        first, last = scope_bounds(*(body.get(key) for key in ("start_date", "end_date", "year", "month")))
        tasks = self.store.subscription_tasks(identity, transfer_rules()["work"])
        _, expected, _ = plan_periods([], first, last, **_package_options(body))
        ids = manage("catalog.resume", {
            "first": first, "last": last, "expected": expected, "allow_fallback": body.get("allow_daily_fallback"),
            "tasks": [{key: task["body"]["entry"][key] for key in ("start_date", "end_date", "period_kind")}
                      | {"id": task["id"]} for task in tasks],
        })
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

    def refresh(self, body):
        sources = self.config.read()["sources"]
        source = body.get("source") or (sources[0] if sources else default_catalog_source())
        if not isinstance(source, str) or not source.strip():
            raise FQDBError("A catalog source address is required")
        try:
            with self.owner.storage_lock:
                result = self.catalog.sync(source)
        except Exception as exc:
            self._record_source(source, "catalog_unavailable", error=str(exc))
            raise
        self._record_source(
            source,
            "catalog_available",
            result={
                key: result[key]
                for key in ("added", "updated", "removed", "hidden", "unchanged")
                if key in result
            },
        )
        return result

    def _record_source(self, source, status, **details):
        with self.owner.lock:
            checks = self.config.read()["source_checks"]
            self.config.update(
                source_checks=checks | {source: {"checked_at": now(), "status": status, **details}}
            )

    def add(self, source):
        # Sync before saving so a failed import cannot replace the working mirror.
        result = self.refresh({"source": source})
        with self.owner.lock:
            sources = self.config.read()["sources"]
            self.config.update(sources=manage("dataset.source", {"action": "activate", "sources": sources, "source": source}))
        return result

    @staticmethod
    def _source_address(source):
        if not isinstance(source, str) or not source.strip() or not source.strip().isprintable():
            raise FQDBError("A catalog source address is required")
        return source.strip()

    def save_source(self, source, previous=None, make_default=False):
        """Save a catalog address independently from refreshing its snapshot."""
        if type(make_default) is not bool:
            raise FQDBError("make_default must be boolean")
        source = self._source_address(source)
        root = source_root(source)
        saved = list(self.config.read()["sources"] or [default_catalog_source()])
        roots = []
        for item in saved:
            try:
                roots.append(source_root(item))
            except (ValueError, OSError):
                roots.append(None)
        saved = manage("dataset.source", {
            "action": "save", "sources": saved, "roots": roots, "root": root,
            "source": source, "previous": previous, "make_default": make_default,
        })
        return {"sources": self.config.update(sources=saved)["sources"]}

    def test_source(self, source):
        return self.catalog.test_source(self._source_address(source))

    def remove(self, source):
        sources = self.config.read()["sources"]
        remaining = manage("dataset.source", {"action": "remove", "sources": sources, "source": source})
        settings = self.config.update(sources=remaining)
        return {"sources": settings["sources"], "removed": source}

    def import_local(self, source, relative=None):
        with self.owner.storage_lock:
            return self.catalog.import_local(source, relative=relative)

    def migrate(self, source, dataset, frequency, period):
        from fqdb.publish.migrate import migrate_package

        with self.owner.storage_lock:
            entry = migrate_package(self.store, source, dataset=dataset, frequency=frequency, period=period)
        with self.owner.lock:
            self.owner.seeding.storage_changed(entry["info_hash"])
        return entry

    def scan(self, *, deep=False, progress=None):
        return self.inspect(deep=deep)
