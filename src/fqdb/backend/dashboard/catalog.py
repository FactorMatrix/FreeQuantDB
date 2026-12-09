"""Read-only dashboard views of the current on-disk magnet catalog."""

from collections import Counter, defaultdict
import csv
from datetime import date
from io import StringIO
import json

import pyarrow as pa

from fqdb.backend.repositories.descriptor_query import descriptor_schema, package_instruments, query_candidate, query_descriptor
from fqdb.backend.repositories.market import get_market_price
from fqdb.backend.repositories.query import get_price
from fqdb.util import FQDBError, day
from .coverage import coverage_download_status, coverage_timeline, dataset_coverage, event_dataset, service_date
from .rows import page, task_row

_WAITING_PEERS = {"waiting_peers", "waiting_metadata_peers"}
_RUNNING = {"queued", "fetching_metadata", "downloading", "checking", "moving", "retry_wait", "preparing"}


def _package_status(package, task):
    if package["magnet_status"] == "invalid" or package["local_status"] == "invalid":
        return "anomaly"
    if task:
        status = task["status"]
        if status in _WAITING_PEERS:
            return "no_peers"
        if status in _RUNNING:
            return "downloading"
    if package["local_status"] == "new_version" or package.get("version_status") == "new_version":
        return "revision"
    if task and "no_available_peers" in (task["reason"] or "") and package["version_status"] != "current":
        return "no_peers"
    if package["local_status"] == "missing" and package["magnet_status"] != "available":
        return "pending"
    return {"available": "local", "missing": "missing"}.get(package["local_status"], "pending")


def _edge(packages, name, function):
    return function((p[name] for p in packages if p.get(name)), default=None)


def _local_ranges(packages):
    intervals = sorted(package["local_range"] for package in packages if package.get("local_range"))
    ranges = []
    for start, end in intervals:
        if ranges and date.fromisoformat(start).toordinal() <= date.fromisoformat(ranges[-1]["end_date"]).toordinal() + 1:
            ranges[-1]["end_date"] = max(ranges[-1]["end_date"], end)
        else:
            ranges.append({"start_date": start, "end_date": end})
    return ranges


def _scope_stats(dataset, packages):
    local = [p for p in packages if p["local_status"] in ("available", "invalid", "new_version")]
    counts = Counter(p["status"] for p in packages)
    counts_by_period = Counter(p["period_kind"] for p in packages)
    ordered = sorted(packages, key=lambda p: p.get("start_date") or "")
    complete = all(p.get("start_date") and p.get("end_date") for p in ordered)
    separate = complete and all(
        left["end_date"] < right["start_date"] for left, right in zip(ordered, ordered[1:])
    )
    published_rows = (
        sum(p["rows"] for p in packages)
        if separate and all(p.get("rows") is not None for p in packages)
        else None
    )
    magnets = [p for p in packages if p["magnet_status"] == "available"]
    ranges = _local_ranges(packages)
    return dataset | {
        "published": len(packages),
        "local": len(local),
        "local_ranges": ranges,
        "bytes": sum((p.get("observed") or {}).get("size_bytes") or 0 for p in local),
        "published_rows": published_rows,
        "published_instruments": (
            packages[0].get("instruments") if len(packages) == 1 else dataset.get("instruments")
        ),
        "start_date": _edge(packages, "start_date", min),
        "end_date": _edge(packages, "end_date", max),
        "latest_published": _edge(packages, "end_date", max),
        "latest_magnet": _edge(magnets, "end_date", max),
        "latest_local": ranges[-1]["end_date"] if ranges else None,
        "status": next(
            (
                status
                for status in ("anomaly", "revision", "no_peers", "downloading", "missing", "local")
                if counts[status]
            ),
            "pending",
        ),
        "counts": dict(counts),
        "period_counts": dict(counts_by_period),
        "downloadable": len(magnets),
        "coverage_pending": sum(
            p["local_status"] == "available" and p.get("coverage_status") not in ("verified", "available")
            for p in packages
        ),
    }


def _period_months(package):
    period = package["period"]
    if package["period_kind"] != "year":
        return {period[4:6]}
    first, last = package.get("start_date"), package.get("end_date")
    if not first or not last:
        return set()
    return {f"{number:02}" for number in range(int(first[5:7]), int(last[5:7]) + 1)}


def _latest_daily_magnets(datasets, packages):
    daily = [
        package for package in packages
        if package["period_kind"] == "day" and package["magnet_status"] == "available"
    ]
    latest_package = max((package["end_date"] for package in daily), default="")
    latest_no_increment = max(
        (
            date for dataset in datasets for date, state in dataset.get("period_states", {}).items()
            if state == "empty"
        ),
        default="",
    )
    latest = max(latest_package, latest_no_increment)
    if not latest:
        return None
    available = {package["scope"] for package in daily if package["end_date"] == latest}
    no_increment = {
        dataset["scope"] for dataset in datasets
        if dataset["scope"] not in available and dataset.get("period_states", {}).get(latest) == "empty"
    }
    updated = available | no_increment
    return {
        "date": latest,
        "available": len(available),
        "no_increment": len(no_increment),
        "expected": len(datasets),
        "missing_scopes": sorted(dataset["scope"] for dataset in datasets if dataset["scope"] not in updated),
    }


class CatalogViews:
    def __init__(self, owner):
        self.owner = owner

    def _snapshot(self, *, catalog_path=None, scope=None):
        catalog = self.owner.catalogs.inspect(catalog_path=catalog_path, scope=scope, readonly=True)
        return self._package_rows(catalog)

    def _package_rows(self, catalog):
        previous_hashes = {
            package["local_hash"] for package in catalog["packages"]
            if package["local_status"] == "new_version" and package.get("local_hash")
        }
        earlier = self.owner.store.entries_by_hash(previous_hashes) if previous_hashes else {}
        groups = defaultdict(list)
        packages = []
        for package in catalog["packages"]:
            task = package.get("task")
            observed = package.get("observed") or {}
            local_range = None
            if package["local_status"] == "available":
                start = observed.get("start_date") or package.get("start_date")
                end = observed.get("end_date") or package.get("end_date")
                if start and end:
                    local_range = (start, end)
            elif package["local_status"] == "new_version" and observed.get("size_bytes"):
                active = earlier.get(package.get("local_hash"))
                if active:
                    local_range = (active.start, active.end)
            row = package | {
                "status": _package_status(package, task),
                "task": task_row(task) if task else None,
                "local_range": local_range,
            }
            groups[row["scope"]].append(row)
            packages.append(row)
        return catalog["datasets"], packages, groups, catalog.get("issues", [])

    @staticmethod
    def _scope(datasets, dataset, frequency):
        scope = f"{dataset}/{frequency}"
        found = next((d for d in datasets if d["scope"] == scope), None)
        if found is None:
            raise FQDBError(f"数据集目录中没有 {scope}")
        return found

    def summary(self, runtime, include_runtime="true", *, include_activity=False):
        if include_runtime not in ("true", "false"):
            raise FQDBError("include_runtime must be true or false")
        catalog = self.owner.catalogs.inspect(readonly=True, include_task_history=True)
        datasets, packages, groups, issues = self._package_rows(catalog)
        tasks = catalog["visible_tasks"]
        rows = []
        today = service_date()
        for dataset in datasets:
            scoped = groups[dataset["scope"]]
            years = defaultdict(Counter)
            for package in scoped:
                years[package["period"][:4]][package["status"]] += 1
            rows.append(_scope_stats(dataset, scoped) | {
                "years": dict(years),
                "event_dataset": event_dataset(dataset),
                "coverage_timeline": coverage_timeline(dataset, scoped, today=today),
            })
        counts = Counter(p["status"] for p in packages)
        issues = [issue for issue in issues if issue["code"] in ("dataset_descriptor", "package_descriptor")]
        result = {
            "today": today.isoformat(),
            "latest_daily_magnets": _latest_daily_magnets(datasets, packages),
            "totals": {
                "registered": len(rows),
                "published_datasets": sum(r["published"] > 0 for r in rows),
                "published": len(packages),
                "local_files": sum(r["local"] for r in rows),
                "bytes": sum(r["bytes"] for r in rows),
                "missing": counts["missing"],
                "anomaly": counts["anomaly"],
                "revision": counts["revision"],
                "no_peers": counts["no_peers"],
                "latest_local": max((r["latest_local"] for r in rows if r["latest_local"]), default=None),
                "coverage_pending": sum(r["coverage_pending"] for r in rows),
            },
            "datasets": rows,
            "issues": issues[:20],
            "issue_count": len(issues),
            "task_counts": dict(Counter(t["status"] for t in tasks)),
            "latest_task": task_row(tasks[0]) if tasks else None,
        }
        if include_runtime == "true":
            result["runtime"] = runtime()
        if include_activity:
            result["activity"] = {
                "ids": sorted(task["id"] for task in tasks if task["status"] == "downloading"),
                "failed": result["task_counts"].get("failed", 0),
            }
        return result

    def dataset(self, dataset, frequency):
        datasets, _, groups, _ = self._snapshot(scope=f"{dataset}/{frequency}")
        index = self._scope(datasets, dataset, frequency)
        packages = groups[index["scope"]]
        market = self.owner.store.catalog_market_schema(index)
        symbols = set()
        if market is not None:
            types = market.fields
            timezone = market.timezone
            time_filter = frequency == "1m"
            query_supported = True
            identities = {p.get("info_hash") for p in packages if p["local_status"] == "available"}
            symbols = {
                symbol
                for entry in self.owner.store.entries(dataset, frequency)
                if entry.info_hash in identities
                for symbol in (entry.symbols or ())
            }
        else:
            physical = descriptor_schema(self.owner.store, index, packages)
            types = {field.name: str(field.type) for field in physical} if physical is not None else {}
            moment = physical.field(index["time_column"]).type if physical is not None else None
            time_filter = moment is not None and pa.types.is_timestamp(moment)
            timezone = moment.tz if time_filter else None
            query_supported = physical is not None
        return {
            "schema": {
                "fields": {field: types.get(field) for field in index["fields"]},
                "field_order": index["fields"],
                "timezone": timezone,
                "query_supported": query_supported,
                "time_filter_supported": time_filter,
                "instrument_optional": market is None,
                "instrument_column": index["instrument_column"],
                "time_column": index["time_column"],
            },
            "summary": _scope_stats(index, packages),
            "symbols": sorted(symbols)[:100],
        }

    def instruments(self, dataset, frequency):
        datasets, _, groups, _ = self._snapshot(scope=f"{dataset}/{frequency}")
        index = self._scope(datasets, dataset, frequency)
        packages = [package for package in groups[index["scope"]] if query_candidate(package)]
        store = self.owner.store
        market = store.catalog_market_schema(index)
        entries = store.entries_by_hash(
            package["info_hash"] for package in packages if package["version_status"] == "current"
        )
        symbols = set()
        for package in packages:
            entry = entries.get(package.get("info_hash"))
            if market is not None and (entry is None or store.aggregate_stale(entry)):
                continue
            known_symbols = entry.symbols if entry is not None else None
            try:
                symbols.update(package_instruments(store, index, package, known_symbols=known_symbols))
            except (OSError, ValueError, pa.ArrowException):
                continue
        return {"symbols": sorted(symbols)}

    def coverage(self, dataset, frequency, first_year=None, last_year=None, year=None, month=None):
        datasets, rows, _, _ = self._snapshot(scope=f"{dataset}/{frequency}")
        index = self._scope(datasets, dataset, frequency)
        return dataset_coverage(self.owner.store, index, rows, first_year, last_year, year, month)

    def browse(
        self,
        dataset,
        frequency,
        year=None,
        month=None,
        status=None,
        start_date=None,
        end_date=None,
        offset=0,
        limit=40,
    ):
        datasets, _, groups, _ = self._snapshot(scope=f"{dataset}/{frequency}")
        index = self._scope(datasets, dataset, frequency)
        packages = groups[index["scope"]]
        months = defaultdict(set)
        for package in packages:
            months[package["period"][:4]].update(_period_months(package))
        first = day(start_date) if start_date else None
        last = day(end_date) if end_date else None
        if first and last and first > last:
            raise FQDBError("开始日期不能晚于结束日期")
        selected = [
            p
            for p in packages
            if (not year or p["period"][:4] == str(year))
            and (not month or str(month).zfill(2) in _period_months(p))
            and (not status or p["status"] == status)
            and (not first or not p.get("end_date") or p["end_date"] >= first)
            and (not last or not p.get("start_date") or p["start_date"] <= last)
        ]
        selected.sort(key=lambda p: (p.get("end_date") or "", p["period"]), reverse=True)
        return page(selected, offset, limit) | {
            "years": sorted(months, reverse=True),
            "year_months": {key: sorted(value) for key, value in months.items()},
        }

    def package(self, catalog_path):
        datasets, packages, _, _ = self._snapshot(catalog_path=catalog_path)
        found = next((p for p in packages if p["path"] == catalog_path), None)
        if found is None:
            raise FQDBError(f"当前目录中没有数据包 {catalog_path}")
        index = self._scope(datasets, found["dataset"], found["frequency"])
        if self.owner.store.catalog_market_schema(index) is not None:
            query_supported = found["local_status"] == "available" and found["version_status"] == "current"
        else:
            query_supported = descriptor_schema(self.owner.store, index, [found]) is not None
        return found | {"query_supported": query_supported, "coverage_download_status": coverage_download_status(found)}

    def audit(self, dataset, frequency, start_date=None, end_date=None, status=None, offset=0, limit=30):
        return self.browse(
            dataset,
            frequency,
            status=status,
            start_date=start_date,
            end_date=end_date,
            offset=offset,
            limit=limit,
        )

    def query(self, args, *, limit, offset, export):
        catalog = self.owner.catalogs.catalog
        dataset, frequency = args.get("dataset"), args.get("frequency")
        if dataset is None or frequency is None:
            index = catalog.resolve_scope(dataset, frequency)
            dataset, frequency = index["dataset"], index["frequency"]
        else:
            scope = f"{dataset}/{frequency}"
            index = catalog.dataset_descriptor(scope)
            if index is None:
                raise FQDBError(f"数据集目录中没有 {scope}")
        if self.owner.store.catalog_market_schema(index) is not None:
            options = args | {"dataset": dataset, "frequency": frequency}
            if options.get("instruments") in (None, []):
                frame = get_market_price(
                    self.owner.store, **(options | {"instruments": None}), limit=limit, offset=offset,
                    all_instruments=True,
                )
            else:
                frame = get_price(self.owner.store, **options, limit=limit, offset=offset)
            if export:
                return frame.to_csv(index=False)
            records = json.loads(frame.to_json(orient="records", date_format="iso"))
            metadata = frame.attrs
        else:
            scope = index["scope"]
            datasets, _, packages, _ = self._snapshot(scope=scope)
            index = self._scope(datasets, dataset, frequency)
            options = {key: value for key, value in args.items() if key not in ("dataset", "frequency")}
            records, metadata, fields = query_descriptor(
                self.owner.store, index, packages[scope], **options, limit=limit, offset=offset
            )
            if export:
                output = StringIO(newline="")
                writer = csv.DictWriter(output, fieldnames=fields)
                writer.writeheader()
                writer.writerows({
                    key: json.dumps(value, ensure_ascii=False) if isinstance(value, (dict, list)) else value
                    for key, value in row.items()
                } for row in records)
                return output.getvalue()
        return {
            "records": records,
            "metadata": metadata,
            "offset": offset,
            "limit": limit,
            "next_offset": offset + len(records) if metadata.get("page_has_more") else None,
        }
