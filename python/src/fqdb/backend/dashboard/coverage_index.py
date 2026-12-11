"""Reuse the Java view request for overview and package browsing."""

from contextlib import contextmanager
from dataclasses import dataclass
from threading import Condition
from time import monotonic
from uuid import uuid4

_INDEX_FIELDS = ("scope", "kind", "provided_range", "period_states", "instruments")
_PACKAGE_FIELDS = ("path", "period", "period_kind", "start_date", "end_date", "daily_rows",
                   "status", "local_status", "magnet_status", "local_range", "coverage_status", "rows", "instruments")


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

    def activity_delta(self, receiving):
        if receiving is None or receiving == self.receiving:
            return {}
        return {position: identity in receiving
                for identity in receiving ^ self.receiving for position in self.positions[identity]}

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
        self._loading = set()

    def invalidate(self):
        with self._condition:
            self._entries.clear()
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
                    self._condition.notify_all()

        yield publish

    def read(self, scope, load):
        while True:
            with self._condition:
                current = self._entries.get(scope)
                if current and monotonic() < current[1]:
                    return current[0]
                if scope in self._loading:
                    self._condition.wait()
                    continue
                version = self._version
                self._loading.add(scope)
            try:
                snapshot = load()
                with self._condition:
                    if self._version == version:
                        current = self._entries.get(scope)
                        if current and monotonic() < current[1]:
                            return current[0]
                        self._entries[scope] = snapshot, monotonic() + 300
                        return snapshot
            finally:
                with self._condition:
                    self._loading.remove(scope)
                    self._condition.notify_all()
