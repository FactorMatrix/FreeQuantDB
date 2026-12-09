"""Reuse one consistent catalog observation across the overview and its calendar."""

from contextlib import contextmanager
from dataclasses import dataclass
from functools import lru_cache
from hashlib import sha256
import json
from pathlib import Path
from threading import Condition
from time import monotonic
from uuid import uuid4

from fqdb.backend.spring import manage
from fqdb.util import atomic_bytes


_CHECKPOINT_VERSION = 2
_INDEX_FIELDS = ("scope", "kind", "provided_range", "period_states", "instruments")
_PACKAGE_FIELDS = ("path", "period", "period_kind", "start_date", "end_date", "daily_rows",
                   "status", "local_status", "magnet_status", "local_range", "coverage_status", "rows", "instruments")


def _checkpoint_path(directory, scope):
    return Path(directory) / (sha256(scope.encode()).hexdigest() + ".json")


@lru_cache(maxsize=4)
def _transfer_projection(local_status, receiving):
    task = {"status": "downloading"} if receiving else None
    row = {"local_status": local_status, "magnet_status": "available", "task": task}
    status = manage("catalog.rows", {"packages": [row]})[0]["status"]
    return {"task": task, "status": status}


@dataclass(frozen=True)
class CoverageSnapshot:
    generation: str
    payload: dict
    positions: dict
    receiving: frozenset
    index: dict
    packages: list

    def activity(self, active_ids):
        return frozenset(identity for identity in active_ids if identity in self.positions)

    def version_for(self, receiving):
        if receiving is None or receiving == self.receiving:
            return self.generation
        return self.generation + sha256(" ".join(sorted(receiving)).encode()).hexdigest()

    def payload_for(self, receiving):
        if receiving is None or receiving == self.receiving:
            return self.payload
        packages = self.payload["packages"].copy()
        for identity in receiving ^ self.receiving:
            for position in self.positions[identity]:
                row = packages[position]
                packages[position] = row | _transfer_projection(row["local_status"], identity in receiving)
        return self.payload | {"packages": packages}

    def save(self, directory):
        """Persist the projection for an already verified overview generation."""
        store_root, index, rows = (self.payload[key] for key in ("dataDir", "index", "packages"))
        scope = index["scope"]
        checkpoint = {
            "version": _CHECKPOINT_VERSION,
            "generation": self.generation,
            "root": store_root,
            "index": index,
            "packages": rows,
            "positions": self.positions,
            "receiving": sorted(self.receiving),
        }
        try:
            data = json.dumps(checkpoint, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
            atomic_bytes(_checkpoint_path(directory, scope), data)
        except (OSError, TypeError, ValueError):
            return None
        return sha256(data).hexdigest()

    @classmethod
    def restore(cls, directory, scope, digest, root):
        """A checksum in the last completed overview identifies the exact verified projection."""
        try:
            data = _checkpoint_path(directory, scope).read_bytes()
            if sha256(data).hexdigest() != digest:
                return None
            checkpoint = json.loads(data)
            index = checkpoint["index"]
            if checkpoint["version"] != _CHECKPOINT_VERSION or checkpoint["root"] != str(root) or index["scope"] != scope:
                return None
            payload = {"dataDir": str(root), "index": index, "packages": checkpoint["packages"]}
            return cls(checkpoint["generation"], payload, checkpoint["positions"],
                       frozenset(checkpoint["receiving"]), {}, [])
        except (OSError, ValueError, TypeError, KeyError):
            return None

    @classmethod
    def build(cls, root, index, packages):
        positions, receiving, rows = {}, set(), []
        for package in packages:
            row = {key: package[key] for key in _PACKAGE_FIELDS if key in package}
            if task := package.get("task"):
                row["task"] = {"status": task["status"]}
            if observed := package.get("observed"):
                row["observed"] = {k: observed[k] for k in ("end_date", "size_bytes") if k in observed}
            identity = package.get("info_hash")
            if identity and row.get("magnet_status") == "available" and row["local_status"] in ("missing", "new_version"):
                positions.setdefault(identity, []).append(len(rows))
                if task and task["status"] == "downloading":
                    receiving.add(identity)
            rows.append(row)
        return cls(uuid4().hex, {
            "dataDir": str(root), "index": {k: index[k] for k in _INDEX_FIELDS if k in index}, "packages": rows,
        }, positions, frozenset(receiving), index, packages)


class CoverageIndex:
    def __init__(self):
        self._condition = Condition()
        self._version = 0
        self._entries = {}
        self._restored = {}
        self._checkpoints = {}
        self._restore_until = 0
        self._loading = set()

    def restore_versions(self, versions, remaining):
        with self._condition:
            self._checkpoints = dict(versions)
            self._restore_until = monotonic() + remaining

    def invalidate(self):
        with self._condition:
            self._entries.clear()
            self._restored.clear()
            self._checkpoints.clear()
            self._version += 1
            self._condition.notify_all()

    @contextmanager
    def overview_scan(self):
        with self._condition:
            version = self._version

        def publish(snapshots):
            with self._condition:
                if self._version == version:
                    deadline = monotonic() + 300
                    self._entries = {key: (value, deadline) for key, value in snapshots.items()}
                    self._restored.clear()
                    self._checkpoints.clear()
                    self._condition.notify_all()

        yield publish

    def read(self, scope, load, *, restore=None):
        while True:
            with self._condition:
                current = self._entries.get(scope)
                if current and monotonic() < current[1]:
                    return current[0]
                allow_restore = restore is not None and monotonic() < self._restore_until
                if allow_restore and scope in self._restored:
                    return self._restored[scope]
                if scope in self._loading:
                    self._condition.wait()
                    continue
                version = self._version
                checkpoint = self._checkpoints.get(scope) if allow_restore else None
                self._loading.add(scope)
            try:
                prior = restore(checkpoint) if checkpoint else None
                snapshot = prior if prior is not None else load()
                with self._condition:
                    if self._version == version:
                        current = self._entries.get(scope)
                        if current and monotonic() < current[1]:
                            return current[0]
                        if prior is not None:
                            self._restored[scope] = snapshot
                        else:
                            self._entries[scope] = snapshot, monotonic() + 300
                        return snapshot
            finally:
                with self._condition:
                    self._loading.remove(scope)
                    self._condition.notify_all()
