"""Read-only dashboard views of the current on-disk magnet catalog."""

from collections import defaultdict
import csv
from io import StringIO
import json

import pyarrow as pa

from fqdb.backend.repositories.descriptor_query import descriptor_schema, package_instruments, query_candidate, query_descriptor
from fqdb.backend.repositories.market import get_market_price
from fqdb.backend.repositories.query import get_price
from fqdb.util import FQDBError, day
from .coverage import service_date
from uuid import uuid4
from ..spring import manage

class CatalogViews:
    def __init__(self, owner, *, cache_coverage=False):
        self.owner = owner
        self.workspace = uuid4().hex if cache_coverage else None

    def invalidate(self):
        if self.workspace:
            manage("workbench.invalidate_scopes", {"workspace": self.workspace})

    def _snapshot(self, *, catalog_path=None, scope=None):
        catalog = self.owner.catalogs.inspect(catalog_path=catalog_path, scope=scope, readonly=True,
                                            operation="workbench.catalog_rows")
        groups = defaultdict(list)
        for row in catalog["packages"]:
            groups[row["scope"]].append(row)
        return catalog["datasets"], catalog["packages"], groups, catalog["issues"]

    @staticmethod
    def _scope(datasets, dataset, frequency):
        scope = f"{dataset}/{frequency}"
        found = next((d for d in datasets if d["scope"] == scope), None)
        if found is None:
            raise FQDBError(f"数据集目录中没有 {scope}")
        return found

    def summary(self, runtime, include_runtime="true", *, include_activity=False):
        request = manage("workbench.summary", {"include_runtime": include_runtime})
        result = self.owner.catalogs.inspect(readonly=True, include_task_history=True,
                                           operation="workbench.catalog_summary", today=service_date().isoformat(),
                                           activity=include_activity, workspace=self.workspace)
        if request["runtime"]:
            result["runtime"] = runtime()
        return result

    def _observation(self, dataset, frequency):
        scope = f"{dataset}/{frequency}"

        return self.owner.catalogs.inspect(readonly=True, scope=scope, operation="workbench.scope_read",
                                           workspace=self.workspace)

    def dataset(self, dataset, frequency):
        observation = self._observation(dataset, frequency)
        index, packages = observation["index"], observation["packages"]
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
            "summary": index | observation["stats"],
            "symbols": sorted(symbols)[:100],
        }

    def instruments(self, dataset, frequency):
        observation = self._observation(dataset, frequency)
        index = observation["index"]
        packages = [package for package in observation["packages"] if query_candidate(package)]
        store = self.owner.store
        market = store.catalog_market_schema(index)
        entries = store.entries_by_hash(
            package["info_hash"] for package in packages if package["version_status"] == "current"
        )
        active = store.active_file_evidence((dataset, frequency)) if entries else {}
        symbols = set()
        for package in packages:
            entry = entries.get(package.get("info_hash"))
            if market is not None and (entry is None or store.aggregate_stale(entry)):
                continue
            known_symbols = entry.symbols if entry is not None else None
            try:
                symbols.update(package_instruments(store, index, package, known_symbols=known_symbols, active=active))
            except (OSError, ValueError, pa.ArrowException):
                continue
        return {"symbols": sorted(symbols)}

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
        return self.owner.catalogs.inspect(
            readonly=True, scope=f"{dataset}/{frequency}", operation="workbench.scope_browse", workspace=self.workspace,
            filters={"year": str(year) if year else None, "month": str(month).zfill(2) if month else None,
                     "status": status or None, "start": first, "end": last, "offset": min(2**63-1, max(0, int(offset))),
                     "limit": min(200, max(1, int(limit)))},
        )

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
