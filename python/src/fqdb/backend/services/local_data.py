"""Preview and remove local package files without withdrawing catalog entries."""

from collections import defaultdict
from pathlib import Path

from filelock import FileLock

from fqdb.catalog.magnet_manifest import scope_identity
from fqdb.catalog.models import period_bounds
from fqdb.layout import runtime_path
from fqdb.backend.spring import manage, wait_native_job
from fqdb.util import FQDBError


class LocalData:
    def __init__(self, owner):
        self.owner = owner
        self.store = owner.store
        self.root = self.store.root

    def _packages(self, dataset, frequency):
        scope = scope_identity(f"{dataset}/{frequency}")
        if scope["dataset"] != dataset or scope["frequency"] != frequency:
            raise FQDBError("请选择明确的数据集与频率。")
        revisions = defaultdict(list)
        descriptions = {}
        for entry in self.store.entries(dataset, frequency, latest=False):
            try:
                entry.validate(self.root)
            except FQDBError:
                continue
            revisions[entry.file].append(entry)
            descriptions[entry.file] = {
                "period_kind": entry.period_kind, "period": entry.period,
                "start_date": entry.start, "end_date": entry.end,
            }
        for package in self.owner.catalogs.catalog.scan(scope=scope["scope"], readonly=True)["packages"]:
            descriptions.setdefault(package["file"], {
                key: package[key] for key in ("period_kind", "period", "start_date", "end_date")
            })

        groups = []
        for relative, description in descriptions.items():
            entries = revisions[relative]
            identities = sorted(entry.info_hash for entry in entries)
            basename = Path(relative).name
            names = [relative, *(f".state/history/{identity}/{basename}" for identity in identities)]
            staging = [f".state/staging/{identity}/{basename}" for identity in identities]
            resume = [f".state/state/{identity}.fastresume" for identity in identities]
            key = entries[0].key if entries else self._key(dataset, frequency, description)
            groups.append((relative, description, key, identities, names, staging, resume))
        if not groups:
            return {}
        snapshots = wait_native_job("removal.observe", {
            "root": str(self.root), "groups": [data + stage + resume for *_, data, stage, resume in groups],
        })["groups"]
        observations, physical = [], {}
        for (relative, description, key, identities, names, stage, _), files in zip(groups, snapshots, strict=True):
            if not files or not (data := {name: files[name] for name in names if name in files}):
                continue
            staging = {name: files[name] for name in stage if name in files}
            observations.append({
                "path": relative, "key": key, "description": description, "identities": identities,
                "data": data, "staging": staging,
            })
            physical[relative] = key, identities, files, relative
        if not observations:
            return {}
        return {
            row["item"]["id"]: (row["item"], *physical[row["path"]])
            for row in manage("local.preview", {"rows": observations})
        }

    @staticmethod
    def _key(dataset, frequency, package):
        kind, period = package["period_kind"], package["period"]
        partition = period_bounds(kind, period)[0] if kind == "day" else f"{kind}:{period}"
        return dataset, frequency, partition

    def preview(self, dataset, frequency):
        with self.owner.config.pin(), self.owner.storage_lock:
            plans = self._packages(dataset, frequency)
        return {"items": [plan[0] for plan in plans.values()]}

    def delete(self, dataset, frequency, ids):
        ids = manage("local.validate_ids", {"ids": ids})
        owner = self.owner
        lock_path = runtime_path(self.root, "state") / "market-publish.lock"
        with owner.config.pin(), owner.storage_lock, owner.lock, FileLock(lock_path, timeout=30):
            plans = self._packages(dataset, frequency)
            chosen = manage("local.select", {"ids": ids, "observed": list(plans)})
            selected = [plans[identity] for identity in chosen]
            keys = {plan[1] for plan in selected}
            identities = {identity for plan in selected for identity in plan[2]}
            paths = {plan[4] for plan in selected}
            self._check_busy(paths, identities)
            engine = owner._engine
            for identity in identities:
                if engine is not None:
                    engine.resume_seeds.discard(identity)
                    engine.remove(identity)
                owner.seeding.storage_changed(identity)
            files = {name: stamp for plan in selected for name, stamp in plan[3].items()}
            owner.config.check_available()
            cleaned = wait_native_job("removal.execute", {
                "root": str(self.root), "files": list(files.items()),
                "keys": sorted(keys), "identities": sorted(identities),
            })["cleaned"]
        result = {"deleted": len(selected)}
        if not cleaned:
            result["cleanup_pending"] = True
        return result

    def _check_busy(self, paths, identities):
        owner = self.owner
        engine = owner._engine
        manage("local.check_busy", {
            "paths": list(paths), "identities": list(identities), "verifying": list(owner.seeding.verifying_seeds),
            "moving": list(engine.moves) if engine is not None else [],
            "rows": [
                {"status": task["status"], "file": task["body"].get("entry", {}).get("file")}
                for task in self.store.tasks()
            ],
        })
