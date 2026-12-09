"""Audits and repair plans for immutable market packages."""

import time

from fqdb.backend.spring import manage
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.catalog.models import Entry
from fqdb.planning.planner import plan
from fqdb.publish.paths import resolve_file
from fqdb.util import FQDBError, now
from fqdb.validation.coverage import coverage
from fqdb.validation.files import inspect_file, passed


class Checks:
    def __init__(self, store, lock, activate_downloads):
        self.store = store
        self.lock = lock
        self.activate_downloads = activate_downloads

    def check(self, dataset, frequency=None, start_date=None, end_date=None, deep=False, progress=None, **scope):
        from fqdb.catalog.index import select

        if frequency is None:
            frequency = MagnetCatalog(self.store.root).resolve_scope(dataset)["frequency"]
        entries, start, end = select(
            self.store, dataset, frequency, start_date, end_date, scope.get("year"), scope.get("month")
        )
        schema = self.store.dataset(dataset)
        local = self.store.active(dataset, frequency, start, end)
        coverage_entries = entries
        latest = {e.key: e for e in entries}
        local_latest = [latest.get(e.key, e) for e, _ in local]
        by_hash = {e.info_hash: e for e in [*entries, *local_latest]}
        def facts(e):
            return {"hash": e.info_hash, "period": e.period, "days": list(e.days), "stale": self.store.aggregate_stale(e)}
        facts_by_hash = {h: facts(e) for h, e in by_hash.items()}
        targets = manage("quality.targets", {
            "from": start, "to": end, "preferred": scope.get("granularity") or (
                "month" if scope.get("month") else "year" if scope.get("year") else "day"),
            "choices": [facts_by_hash[e.info_hash] for e in entries], "selected": [facts_by_hash[e.info_hash] for e in local_latest],
        })
        selected = {h: by_hash[h] for h in targets}
        if any(entry.sparse for entry in entries):
            preview = plan(
                self.store,
                dataset,
                frequency,
                start_date,
                end_date,
                year=scope.get("year"),
                month=scope.get("month"),
                granularity=scope.get("granularity"),
            )
            for item in preview["items"]:
                entry = Entry(**item["entry"])
                if entry.sparse:
                    selected[entry.info_hash] = entry
        # Optional overlapping packages are not missing local data. Inspect
        # selected local content and one source for each uncovered day.
        entries = list(selected.values())
        cached = {e.info_hash: c for e, c in local}
        rows = []
        begin = time.perf_counter()
        for index, entry in enumerate(entries):
            path = resolve_file(self.store.root, entry)
            before = path.stat() if path.exists() else None
            if progress:
                progress(index, len(entries), f"checking {entry.trading_date} v{entry.version}")
            result = inspect_file(self.store.root, entry, schema, deep, cached.get(entry.info_hash))
            if self.store.aggregate_stale(entry):
                result["quality"] = "pending"
                result["reason"].append("aggregate_source_revision")
            if deep and passed(result) and not entry.sparse:
                with self.lock:
                    after = path.stat()
                    if before and (before.st_size, before.st_mtime_ns) == (after.st_size, after.st_mtime_ns):
                        self.store.activate(entry)
                    else:
                        result.update(file="recheck_required")
                        result["reason"].append("file_changed_during_check")
            rows.append({"entry": entry.to_dict(), **result})
        result = {
            "dataset": dataset,
            "frequency": frequency,
            "start_date": start,
            "end_date": end,
            "rule_version": schema.rule_version,
            "created_at": now(),
            "deep": deep,
            "files": rows,
            "coverage": coverage(
                schema,
                frequency,
                coverage_entries,
                self.store.active(dataset, frequency, start, end),
                start,
                end,
                self.store.root,
                deep,
                observed_days={
                    r["entry"]["info_hash"]: r["trading_days"]
                    for r in rows
                    if r["format"] == "verified" and r["bt_pieces"] == "verified" and r.get("trading_days")
                },
            ),
            "elapsed_seconds": time.perf_counter() - begin,
        }
        result["summary"] = self._report(rows)["summary"]
        result["id"] = self.store.report(result)
        return result

    def repair(self, report, dry_run=True):
        rows = report["files"]
        cov = report["coverage"]
        plan = self._report(rows, cov)
        items = [rows[i]["entry"] for i in plan["items"]]
        result = {
            "items": items, "bytes": plan["bytes"], "unrepairable_source_content": [rows[i] for i in plan["blocked"]],
            "source_record_gaps": [cov["instruments"][i] for i in plan["gaps"]],
            "stale_packages": [rows[i]["entry"] for i in plan["stale"]],
            "source_unpublished": [cov["days"][i] for i in plan["unpublished"]], "pending_metadata": plan["pending"],
            "task_ids": [],
        }
        if not dry_run:
            trusted = self.store.entries_by_hash(e["info_hash"] for e in items)
            identities = manage("repair.authorize", {
                "rows": items, "trusted": {identity: entry.to_dict() for identity, entry in trusted.items()},
            })
            result["task_ids"] = [self.store.enqueue(trusted[identity], force=True) for identity in identities]
            self.activate_downloads(result["task_ids"])
        return result


    @staticmethod
    def _report(rows, coverage=None):
        coverage = coverage or {}
        return manage("quality.report", {
            "files": [{"file": r["file"], "format": r["format"], "quality": r.get("quality"), "bt": r.get("bt_pieces"),
                       "reasons": r["reason"], "size": r["entry"]["size"]} for r in rows],
            "records": [r["status"] for r in coverage.get("instruments", [])],
            "dates": [d["status"] for d in coverage.get("days", [])], "coverage": coverage.get("status"),
        })
