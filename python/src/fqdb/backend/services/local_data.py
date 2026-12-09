"""Preview and remove local package files without withdrawing catalog entries."""

from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path
import re

from filelock import FileLock

from fqdb.catalog.magnet_manifest import scope_identity
from fqdb.catalog.models import period_bounds
from fqdb.layout import runtime_path
from fqdb.backend.repositories.local_delete import checked_path, file_stamp, remove_local_files
from fqdb.util import FQDBError
from fqdb.backend.transfer_policy import transfer_rules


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

        plans = {}
        for relative, description in descriptions.items():
            entries = revisions[relative]
            identities = sorted(entry.info_hash for entry in entries)
            basename = Path(relative).name
            names = [relative, *(f".state/history/{identity}/{basename}" for identity in identities)]
            try:
                data = self._existing(names)
                if not data:
                    continue
                staging = self._existing(f".state/staging/{identity}/{basename}" for identity in identities)
                files = data | staging | self._existing(f".state/state/{identity}.fastresume" for identity in identities)
            except FQDBError:
                # Unsafe files have no selectable deletion identity.
                continue
            key = entries[0].key if entries else self._key(dataset, frequency, description)
            fingerprint = json.dumps([key, identities, sorted(data.items())], separators=(",", ":")).encode()
            identity = sha256(fingerprint).hexdigest()
            content = {(value[0], value[1] or name): value[2] for name, value in (data | staging).items()}
            item = description | {"id": identity, "size_bytes": sum(content.values())}
            plans[identity] = (item, key, identities, files, relative)
        return plans

    @staticmethod
    def _key(dataset, frequency, package):
        kind, period = package["period_kind"], package["period"]
        partition = period_bounds(kind, period)[0] if kind == "day" else f"{kind}:{period}"
        return dataset, frequency, partition

    def _existing(self, names):
        return {name: stamp for name in names if (stamp := file_stamp(checked_path(self.root, name))) is not None}

    def preview(self, dataset, frequency):
        with self.owner.config.pin(), self.owner.storage_lock:
            plans = self._packages(dataset, frequency)
        return {"items": sorted((plan[0] for plan in plans.values()), key=lambda row: row["period"], reverse=True)}

    def delete(self, dataset, frequency, ids):
        if (
            not isinstance(ids, list) or not ids
            or any(not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{64}", value) for value in ids)
            or len(ids) != len(set(ids))
        ):
            raise FQDBError("请选择要删除的本地数据包。")
        owner = self.owner
        lock_path = runtime_path(self.root, "state") / "market-publish.lock"
        with owner.config.pin(), owner.storage_lock, owner.lock, FileLock(lock_path, timeout=30):
            plans = self._packages(dataset, frequency)
            if any(identity not in plans for identity in ids):
                raise FQDBError("本地数据已变化，请重新预览后再删除。")
            selected = [plans[identity] for identity in ids]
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
            try:
                cleaned = remove_local_files(self.store, files, keys, identities)
            except PermissionError as exc:
                raise FQDBError("本地文件正在被占用，请关闭正在读取它的程序后重试。") from exc
        result = {"deleted": len(selected)}
        if not cleaned:
            result["cleanup_pending"] = True
        return result

    def _check_busy(self, paths, identities):
        owner = self.owner
        engine = owner._engine
        if owner.seeding.verifying_seeds & identities or (engine is not None and identities.intersection(engine.moves)):
            raise FQDBError("这些数据包正在校验或落盘，请稍后再删除。")
        for task in self.store.tasks():
            entry = task["body"].get("entry", {})
            if task["status"] in (*transfer_rules()["work"], "validating", "moving") and entry.get("file") in paths:
                raise FQDBError("这些数据包正在下载，请暂停或取消相关任务后再删除。")
