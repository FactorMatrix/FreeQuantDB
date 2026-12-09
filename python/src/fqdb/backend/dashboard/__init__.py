"""Read-only view registry for the local console."""

from functools import partial

from fqdb.layout import runtime_path
from fqdb.util import FQDBError
from ..spring import manage
from .catalog import CatalogViews
from .coverage import service_date
from .operations import OperationViews
from .overview import OverviewSnapshot


class UnknownView(FQDBError):
    pass


class Dashboard:
    def __init__(self, owner, *, background_overview=False):
        self.datasets = CatalogViews(owner, cache_coverage=background_overview)
        self.operations = OperationViews(owner)
        self.overview = None
        if background_overview:
            self.overview = OverviewSnapshot(
                runtime_path(owner.store.root, "state") / "dashboard-overview.json",
                partial(self.datasets.summary, self.operations.runtime, include_runtime="false"),
                owner.config.check_available,
                on_invalidate=self.datasets.coverage_index.invalidate,
            )
            self.datasets.coverage_index.restore_versions(*self.overview.calendar_versions())
        self._views = {
            "summary": self.summary,
            "browse": self.datasets.browse,
            "coverage": self.datasets.coverage,
            "coverage_downloads": self.operations.coverage_downloads,
            "dataset": self.datasets.dataset,
            "instruments": self.datasets.instruments,
            "package": self.datasets.package,
            "audit": self.datasets.audit,
            "runtime": self.operations.runtime,
            "settings": self.operations.settings,
            "tasks": self.operations.tasks,
            "features": self.operations.features,
            "layout": self.operations.layout,
            "publisher_options": self.operations.publisher_options,
        }
        if self.overview is not None:
            self._views["overview_status"] = self.overview_status

    def overview_status(self, generation=None, activity="false"):
        summary, status = self.overview.read()
        plan = manage("workbench.overview_status", {
            "activity": activity, "generation": generation, "current": status["generation"],
        })
        if plan["activity"]:
            status["activity"] = self.operations.download_activity(include_failed=True)
        if summary is not None and plan["summary"]:
            return status | {"summary": summary}
        return status

    def summary(self, include_runtime="true"):
        if self.overview is None:
            return self.datasets.summary(
                self.operations.runtime, include_runtime, include_activity=include_runtime == "false"
            )
        summary, status = self.overview.read()
        plan = manage("workbench.summary", {
            "include_runtime": include_runtime, "today": service_date().isoformat() if summary is None else None,
        })
        if summary is None:
            summary = plan["empty"]
        if plan["activity"]:
            status["activity"] = self.operations.download_activity(include_failed=True)
        result = summary | {"snapshot": status}
        if plan["runtime"]:
            result["runtime"] = self.operations.runtime()
        return result

    def view(self, name, params):
        handler = self._views.get(name)
        if handler is None:
            raise UnknownView("Unknown console view")
        return handler(**params)
