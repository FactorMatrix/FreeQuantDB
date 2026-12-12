"""Bridge the workbench to the Java overview cache for its selected data root."""

from ..spring import manage
from ...catalog.magnet import default_catalog_source
from ...catalog.remote import source_root


class OverviewSnapshot:
    def __init__(self, views):
        self.views = views

    def _call(self, operation, **options):
        owner = self.views.owner
        engine = owner._engine
        return manage("overview." + operation, {
            "root": str(owner.config.root), "workspace": self.views.workspace,
            "primary": source_root(default_catalog_source()), "readonly": True, "history": True,
            "activity": False, "authorized": list(owner.transfers._authorized),
            "session": engine._id if engine else None, **options,
        })

    def status(self, *, force=False):
        return self._call("status", force=force)

    def read(self):
        result = self._call("read")
        return result["summary"], result["status"]

    def invalidate(self):
        self._call("invalidate")

    def close(self):
        self._call("close")
