"""Schedule catalog checks and scoped downloads in the shared worker."""

import time

from fqdb.backend.spring import manage, wait_native_job
from fqdb.catalog.magnet import default_catalog_source
from fqdb.catalog.remote import source_root

DEFAULT_INTERVAL = 3 * 60 * 60


def next_run(body, timestamp=None):
    timestamp = time.time() if timestamp is None else timestamp
    return manage("subscriptions.next", {"body": body, "timestamp": timestamp})


class Subscriptions:
    """Bridge worker lifecycle and catalog refresh to the Java subscription scheduler."""

    def __init__(self, owner):
        self.owner, self.store, self.jobs = owner, owner.store, owner.jobs
        self.active_requested = False
        self.work = False

    def _args(self, **options):
        return {"root": str(self.store.root), "scheduler": self.jobs.scheduler, **options}

    def _call(self, operation, **options):
        return manage("subscriptions.owner_" + operation, self._args(**options))

    def activate_background(self):
        self.active_requested = True
        self.work = self._call("activate")

    def has_work(self):
        return self.work

    def drain(self):
        self._call("drain")

    def close(self):
        self._call("close")

    def unsubscribe(self, identity):
        result = self._call("unsubscribe", id=identity)
        self.work = result["work"]
        return result["result"]

    def subscribe(self, options):
        result = self._call("subscribe", body=options, primary=source_root(default_catalog_source()))
        self.work = result["work"]
        return result["result"]

    def schedule(self, *, manual_provider=False):
        result = self._call("tick", manual_provider=manual_provider, default_source=default_catalog_source())
        self.work = result["work"]
        if result["resume"]:
            self.owner.transfers.activate(result["resume"])

    def _current(self, identity, generation):
        return self._call("current", id=identity, generation=generation)

    def check(self, args, progress):
        checked = self._call("check", request=args)
        if not checked["count"]:
            return {"catalog": {}, "subscriptions": {}}
        snapshot = self.owner.catalogs.refresh({"source": args["source"]})
        result = wait_native_job("subscriptions.owner_enroll", self._args(
            checked=checked, snapshot=snapshot, job_id=getattr(progress, "job_id", None)))
        self.owner.transfers.activate(result["authorized"], queued=True)
        return result["result"]
