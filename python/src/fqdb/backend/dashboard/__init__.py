"""Read-only view registry for the local console."""

from functools import partial

from fqdb.layout import runtime_path
from fqdb.util import FQDBError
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
        if activity not in ("true", "false"):
            raise FQDBError("activity must be true or false")
        summary, status = self.overview.read()
        if activity == "true":
            status["activity"] = self.operations.coverage_downloads(activity="true")
        if summary is not None and generation is not None and generation != status["generation"]:
            return status | {"summary": summary}
        return status

    def summary(self, include_runtime="true"):
        if self.overview is None:
            return self.datasets.summary(
                self.operations.runtime, include_runtime, include_activity=include_runtime == "false"
            )
        if include_runtime not in ("true", "false"):
            raise FQDBError("include_runtime must be true or false")
        summary, status = self.overview.read()
        if summary is None:
            summary = {
                "today": service_date().isoformat(),
                "latest_daily_magnets": None,
                "totals": {"registered": 0, "published": 0, "local_files": 0, "bytes": 0},
                "datasets": [], "issues": [], "issue_count": 0, "task_counts": {}, "latest_task": None,
            }
        if include_runtime == "false":
            status["activity"] = self.operations.coverage_downloads(activity="true")
        result = summary | {"snapshot": status}
        if include_runtime == "true":
            result["runtime"] = self.operations.runtime()
        return result

    def view(self, name, params):
        handler = self._views.get(name)
        if handler is None:
            raise UnknownView("Unknown console view")
        return handler(**params)
