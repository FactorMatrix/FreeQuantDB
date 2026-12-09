"""Schedule catalog checks and scoped downloads in the shared worker."""

import time

from fqdb.backend.spring import manage
from fqdb.catalog.magnet import default_catalog_source
from fqdb.util import FQDBError
from .catalogs import scope_bounds

DEFAULT_INTERVAL = 3 * 60 * 60
_SCOPE_OPTIONS = ("start_date", "end_date", "year", "month")
_PACKAGE_OPTIONS = ("granularity", "allow_daily_fallback")
_SELECTION_OPTIONS = ("dataset", "frequency", "source", "download", *_SCOPE_OPTIONS, *_PACKAGE_OPTIONS)
_SCHEDULE_OPTIONS = ("interval", "at", "timezone", "enabled")


def next_run(body, timestamp=None):
    timestamp = time.time() if timestamp is None else timestamp
    return manage("subscriptions.next", {"body": body, "timestamp": timestamp})


class Subscriptions:
    def __init__(self, owner):
        self.owner, self.store, self.jobs = owner, owner.store, owner.jobs
        self.background_active = False
        self.initial_checks = set()
        self.resume_pending = set()
        self.wake_at = 0
        self.last_schedule = 0

    def activate_background(self):
        if not self.background_active:
            self.background_active = True
            self.initial_checks = {
                row["id"] for row in self.store.subscriptions() if row["body"].get("enabled", True)
            }
            self.resume_pending = self.initial_checks.copy()
            self.wake_at = 0 if self.initial_checks else None
            self.last_schedule = 0

    def has_work(self):
        return self.background_active and self.wake_at is not None

    def _wake(self):
        self.wake_at = 0
        self.last_schedule = 0

    def _cancel_unused(self, job_id):
        if job_id and not any(row["body"].get("running_job") == job_id for row in self.store.subscriptions()):
            self.jobs.set(job_id, status="cancelled")

    def unsubscribe(self, identity):
        previous = self.store.subscription(identity)
        self.store.unsubscribe(identity)
        if previous:
            self._cancel_unused(previous["body"].get("running_job"))
        self.initial_checks.discard(identity)
        self.resume_pending.discard(identity)
        self._wake()
        return {"removed": identity}

    def subscribe(self, options):
        body = {key: options[key] for key in (*_SELECTION_OPTIONS, *_SCHEDULE_OPTIONS) if key in options}
        body.setdefault("enabled", True)
        body.setdefault("download", False)
        if type(body["enabled"]) is not bool or type(body["download"]) is not bool:
            raise FQDBError("Subscription enabled and download settings must be boolean")
        if body.get("dataset") is not None and not isinstance(body["dataset"], str):
            raise FQDBError("A subscription requires a dataset identifier")
        if body.get("dataset"):
            if body.get("frequency") is None:
                body["frequency"] = self.owner.catalogs.catalog.resolve_scope(body["dataset"])["frequency"]
            scope_bounds(**{key: body[key] for key in _SCOPE_OPTIONS if key in body})
            if (
                body.get("granularity") not in (None, "auto", "day", "month", "year")
                or type(body.get("allow_daily_fallback", False)) is not bool
            ):
                raise FQDBError("Invalid download granularity or daily fallback option")
            identity = f"{body['dataset']}/{body['frequency']}"
        else:
            for key in ("dataset", "frequency", *_SCOPE_OPTIONS, *_PACKAGE_OPTIONS):
                body.pop(key, None)
            body["download"] = False
            identity = "catalog"

        if body.get("at") is not None and not body["at"]:
            body.pop("at", None)
        previous = self.store.subscription(identity)
        last = previous["body"] if previous else {}
        decision = manage("subscriptions.configure", {
            "body": body, "previous": last, "background": self.background_active, "timestamp": time.time(),
        })
        body, due = decision["body"], decision["next_run"]
        self.store.subscribe(body, next_run=due, reset_selection=decision["reset_selection"])
        self._cancel_unused(last.get("running_job"))
        if self.background_active and body["enabled"]:
            self.resume_pending.add(identity)
        self._wake()
        return {"id": identity, "download": body["download"], "next_run": due}

    def schedule(self, *, manual_provider=False):
        if time.monotonic() - self.last_schedule < 1:
            return
        self.last_schedule = time.monotonic()
        self.jobs.tick()
        if self.owner.background_draining:
            return
        timestamp = time.time()
        if not (self.background_active or manual_provider) or self.wake_at is None or self.wake_at > timestamp:
            return
        sources = self.owner.config.read()["sources"]
        default_source = sources[0] if sources else default_catalog_source()
        rows, running_jobs = self.store.subscriptions(), {}
        for row in rows:
            identity, body = row["id"], row["body"]
            if not body.get("enabled", True):
                continue
            if identity in self.resume_pending:
                if body.get("download") and body.get("dataset"):
                    self.owner.catalogs.resume_subscription(body)
                self.resume_pending.discard(identity)
            if running := body.get("running_job"):
                if running not in running_jobs:
                    running_jobs[running] = self.jobs.get(running)
        plan = manage("subscriptions.schedule", {
            "rows": rows, "jobs": running_jobs, "initial_checks": sorted(self.initial_checks),
            "default_source": default_source, "timestamp": timestamp,
        })
        for row in plan["finished"]:
            self.store.update_subscription(row["id"], row["body"], row["next_run"])
        for source, checks in plan["batches"].items():
            job = self.jobs.submit(
                "subscription_check",
                {
                    "source": source,
                    "checks": {row["id"]: row["body"].get("generation") for row in checks},
                    "download": self.background_active,
                },
            )
            for row in checks:
                self.store.update_subscription(
                    row["id"], row["body"] | {"running_job": job["job_id"]}, row["next_run"],
                )
                self.initial_checks.discard(row["id"])
        self.wake_at = plan["wake_at"]

    def _current(self, identity, generation):
        if self.owner.closing or self.owner.background_draining or getattr(self.owner, "lifecycle_stopping", False):
            return None
        row = self.store.subscription(identity)
        if row:
            body = row["body"]
            if body.get("enabled", True) and body.get("generation") == generation:
                return body
        return None

    def check(self, args, progress):
        with self.owner.lock:
            checks = {
                identity: body
                for identity, generation in args["checks"].items()
                if (body := self._current(identity, generation)) is not None
            }
        if not checks:
            return {"catalog": {}, "subscriptions": {}}
        refreshed = self.owner.catalogs.refresh({"source": args["source"]})
        outcomes = {}
        for index, (identity, body) in enumerate(checks.items()):
            if not (args["download"] and body.get("download") and body.get("dataset")):
                continue
            try:
                generation = body.get("generation")
                with self.owner.lock:
                    if self._current(identity, generation) is None:
                        continue
                entries, observation = self.owner.catalogs.subscription_candidates(body, refreshed)
                with self.owner.lock:
                    if self._current(identity, generation) is None:
                        continue
                    progress(index, len(checks), "queueing subscribed packages")
                    ids = self.owner.catalogs.enqueue_subscription(entries, identity)
                    if observation is not None:
                        self.store.save_subscription_packages(identity, observation)
                outcomes[identity] = {"task_ids": ids}
            except (FQDBError, OSError) as exc:
                outcomes[identity] = {"error": str(exc)}
        summary = {"source": refreshed["source"], "package_count": len(refreshed.get("packages", []))}
        for key in ("added", "updated", "removed", "hidden"):
            summary[key] = len(refreshed.get(key, []))
        return {"catalog": summary, "subscriptions": outcomes}
