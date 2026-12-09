"""Read-only dashboard views of the current on-disk magnet catalog."""

from collections import defaultdict
import csv
from contextlib import nullcontext
from io import StringIO
import json

import pyarrow as pa

from fqdb.backend.repositories.descriptor_query import descriptor_schema, package_instruments, query_candidate, query_descriptor
from fqdb.backend.repositories.market import get_market_price
from fqdb.backend.repositories.query import get_price
from fqdb.layout import runtime_path
from fqdb.util import FQDBError, day
from .coverage import coverage_window, service_date
from .coverage_index import CoverageIndex, CoverageSnapshot
from ..spring import core, manage
from .rows import task_row

_STATUS_FIELDS = ("local_status", "magnet_status", "version_status", "start_date", "end_date")


def _row_evidence(package, task, previous=None):
    evidence = {field: package.get(field) for field in _STATUS_FIELDS}
    if observed := package.get("observed"):
        evidence["observed"] = {k: observed[k] for k in ("start_date", "end_date", "size_bytes") if k in observed}
    if task:
        evidence["task"] = {k: task.get(k) for k in ("status", "reason")}
    if previous is not None:
        evidence["previous_range"] = [previous.start, previous.end]
    return evidence


class CatalogViews:
    def __init__(self, owner, *, cache_coverage=False):
        self.owner = owner
        self.coverage_index = CoverageIndex() if cache_coverage else None
        self.checkpoint_dir = runtime_path(owner.store.root, "state") / "dashboard-calendars" if cache_coverage else None

    def _snapshot(self, *, catalog_path=None, scope=None):
        catalog = self.owner.catalogs.inspect(catalog_path=catalog_path, scope=scope, readonly=True)
        return self._package_rows(catalog, detail=catalog_path is not None)

    def _package_rows(self, catalog, *, detail=False):
        previous_hashes = {
            package["local_hash"] for package in catalog["packages"]
            if package["local_status"] == "new_version" and package.get("local_hash")
        }
        earlier = self.owner.store.entries_by_hash(previous_hashes) if previous_hashes else {}
        packages = catalog["packages"]
        evidence = [_row_evidence(p, p.get("task"), earlier.get(p.get("local_hash"))) for p in packages]
        views = manage("catalog.rows", {"packages": evidence}) if evidence else []
        groups, rows = defaultdict(list), []
        for package, view in zip(packages, views, strict=True):
            task = package.get("task")
            if not detail:
                view.pop("coverage_download_status")
            row = package | view | {"task": task_row(task) if task else None}
            groups[row["scope"]].append(row)
            rows.append(row)
        return catalog["datasets"], rows, groups, catalog.get("issues", [])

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
        if self.coverage_index:
            core.warm()
        with self.coverage_index.overview_scan() if self.coverage_index else nullcontext() as publish:
            catalog = self.owner.catalogs.inspect(readonly=True, include_task_history=True)
            datasets, packages, groups, issues = self._package_rows(catalog)
            snapshots = {
                index["scope"]: CoverageSnapshot.build(self.owner.store.root, index, groups[index["scope"]])
                for index in datasets
            }
            if publish:
                publish(snapshots)
        tasks = catalog["visible_tasks"]
        rows, scopes = [], []
        today = service_date()
        for dataset in datasets:
            view = core.coverage(snapshots[dataset["scope"]], today, {"operation": "scope"})
            stats = view.pop("stats")
            release = view.pop("release")
            scopes.append(release | {
                k: stats[k] for k in ("published", "local", "bytes", "coverage_pending", "counts", "latest_local")
            })
            rows.append(dataset | stats | view)
        result = manage("catalog.overview", {
            "scopes": scopes, "issues": issues, "tasks": [{k: t[k] for k in ("id", "status")} for t in tasks],
            "include_activity": include_activity,
        })
        result.update(today=today.isoformat(), datasets=rows, latest_task=task_row(tasks[0]) if tasks else None)
        if include_runtime == "true":
            result["runtime"] = runtime()
        if self.checkpoint_dir:
            result["_calendar_versions"] = {
                scope: digest for scope, snapshot in snapshots.items() if (digest := snapshot.save(self.checkpoint_dir))
            }
        return result

    def _observation(self, dataset, frequency, *, calendar_only=False):
        scope = f"{dataset}/{frequency}"

        def load():
            datasets, rows, _, _ = self._snapshot(scope=scope)
            return CoverageSnapshot.build(self.owner.store.root, self._scope(datasets, dataset, frequency), rows)

        def restore(generation):
            return CoverageSnapshot.restore(self.checkpoint_dir, scope, generation, self.owner.store.root)

        if self.coverage_index:
            return self.coverage_index.read(scope, load, restore=restore if calendar_only else None)
        return load()

    def dataset(self, dataset, frequency):
        observation = self._observation(dataset, frequency)
        index, packages = observation.index, observation.packages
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
            "summary": index | core.coverage(observation, service_date(), {"operation": "stats"}),
            "symbols": sorted(symbols)[:100],
        }

    def instruments(self, dataset, frequency):
        observation = self._observation(dataset, frequency)
        index = observation.index
        packages = [package for package in observation.packages if query_candidate(package)]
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
        core.warm()
        snapshot = self._observation(dataset, frequency, calendar_only=True)
        receiving = None
        if self.coverage_index:
            active = self.owner.store.download_activity(include_failed=False)["ids"]
            receiving = snapshot.activity(self.owner.transfers.authorized_downloads(active))
        return coverage_window(snapshot, first_year, last_year, year, month, receiving=receiving)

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
        first, last = day(start_date) if start_date else None, day(end_date) if end_date else None
        if first and last and first > last:
            raise FQDBError("开始日期不能晚于结束日期")
        snapshot = self._observation(dataset, frequency)
        offset = max(0, int(offset))
        filters = {
            "year": str(year) if year else None, "month": str(month).zfill(2) if month else None,
            "status": status or None, "start": first, "end": last,
            "offset": min(offset, len(snapshot.packages)), "limit": max(1, min(200, int(limit))),
        }
        result = core.coverage(snapshot, service_date(), {"operation": "browse", "filters": filters})
        result["offset"] = offset
        result["items"] = [snapshot.packages[i] for i in result.pop("positions")]
        return result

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
        return found | {"query_supported": query_supported}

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
