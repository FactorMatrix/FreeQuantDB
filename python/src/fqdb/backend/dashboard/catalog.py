"""Read-only dashboard views of the current on-disk magnet catalog."""

from fqdb.schema.assets import symbol_overrides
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

    def summary(self, runtime, include_runtime="true", *, include_activity=False):
        request = manage("workbench.summary", {"include_runtime": include_runtime})
        result = self.owner.catalogs.inspect(readonly=True, include_task_history=True,
                                           operation="workbench.catalog_summary", today=service_date().isoformat(),
                                           activity=include_activity, workspace=self.workspace)
        if request["runtime"]:
            result["runtime"] = runtime()
        return result

    def dataset(self, dataset, frequency):
        return self.owner.catalogs.inspect(readonly=True, scope=f"{dataset}/{frequency}", operation="workbench.dataset",
                                           workspace=self.workspace)

    def instruments(self, dataset, frequency):
        return self.owner.catalogs.inspect(readonly=True, scope=f"{dataset}/{frequency}", operation="workbench.instruments",
                                           workspace=self.workspace)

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
        return self.owner.catalogs.inspect(
            readonly=True, scope=f"{dataset}/{frequency}", operation="workbench.scope_browse", workspace=self.workspace,
            filters={"year": year, "month": month, "status": status, "start": start_date, "end": end_date,
                     "offset": offset, "limit": limit},
        )

    def package(self, catalog_path):
        return self.owner.catalogs.inspect(readonly=True, catalog_path=catalog_path, operation="workbench.package")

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
        return self.owner.catalogs.inspect(readonly=True, operation="workbench.query",
                                           query=args | {"limit": limit, "offset": offset, "export": export,
                                                         "patternOverrides": symbol_overrides()})
