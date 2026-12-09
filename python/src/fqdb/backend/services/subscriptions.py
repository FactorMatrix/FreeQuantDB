"""Schedule catalog checks and scoped downloads in the shared worker."""

from functools import lru_cache
import time

from fqdb.backend.spring import manage
from fqdb.catalog.magnet import default_catalog_source
from fqdb.util import FQDBError

DEFAULT_INTERVAL = 3 * 60 * 60


def next_run(body, timestamp=None):
    timestamp = time.time() if timestamp is None else timestamp
    return manage("subscriptions.next", {"body": body, "timestamp": timestamp})


@lru_cache(maxsize=16)
def _schedule_allowed(background, manual_provider, draining, due):
    return manage("subscriptions.schedule_allowed", {
        "background": background, "manual_provider": manual_provider, "draining": draining, "due": due,
    })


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
            rows = self.store.subscriptions()
            self.initial_checks = set(manage("subscriptions.enabled", {"rows": rows})) if rows else set()
            self.resume_pending = self.initial_checks.copy()
            self.wake_at = 0 if self.initial_checks else None
            self.last_schedule = 0

    def has_work(self):
        return self.background_active and self.wake_at is not None

    def _wake(self):
        self.wake_at = 0
        self.last_schedule = 0

    def _cancel_unused(self, job_id):
        if job_id and not manage("subscriptions.owner_of_job", {"rows": self.store.subscriptions(), "job_id": job_id}):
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
        selection = manage("subscriptions.select", {"options": options})
        if dataset := selection.get("lookup_frequency"):
            entry = self.owner.catalogs.catalog.resolve_scope(dataset)
            selection = manage("subscriptions.select", {"options": selection["body"] | {"frequency": entry["frequency"]}})
        body, identity = selection["body"], selection["id"]
        previous = self.store.subscription(identity)
        last = previous["body"] if previous else {}
        decision = manage("subscriptions.configure", {
            "body": body, "previous": last, "background": self.background_active, "timestamp": time.time(),
        })
        body, due = decision["body"], decision["next_run"]
        self.store.subscribe(body, next_run=due, reset_selection=decision["reset_selection"])
        self._cancel_unused(last.get("running_job"))
        if decision["resume"]:
            self.resume_pending.add(identity)
        self._wake()
        return {"id": identity, "download": body["download"], "next_run": due}

    def schedule(self, *, manual_provider=False):
        if time.monotonic() - self.last_schedule < 1:
            return
        self.last_schedule = time.monotonic()
        self.jobs.tick()
        timestamp = time.time()
        if not _schedule_allowed(self.background_active, manual_provider, self.owner.background_draining,
                                 self.wake_at is not None and self.wake_at <= timestamp):
            return
        sources = self.owner.config.read()["sources"]
        default_source = sources[0] if sources else default_catalog_source()
        rows = self.store.subscriptions()
        if not rows:
            self.wake_at = None
            return
        inputs = manage("subscriptions.schedule_inputs", {"rows": rows, "resume_pending": sorted(self.resume_pending)})
        for body in inputs["downloads"]:
            self.owner.catalogs.resume_subscription(body)
        self.resume_pending.difference_update(inputs["resumed"])
        running_jobs = {identity: self.jobs.get(identity) for identity in inputs["jobs"]}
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
        return manage("subscriptions.current", {"row": row, "generation": generation}) if row else None

    def check(self, args, progress):
        with self.owner.lock:
            if self.owner.closing or self.owner.background_draining or getattr(self.owner, "lifecycle_stopping", False):
                return {"catalog": {}, "subscriptions": {}}
            rows = [row for identity in args["checks"] if (row := self.store.subscription(identity))]
            checks = manage("subscriptions.check", {
                "rows": rows, "generations": args["checks"], "download": args["download"],
            })
        if not checks["count"]:
            return {"catalog": {}, "subscriptions": {}}
        refreshed = self.owner.catalogs.refresh({"source": args["source"]})
        outcomes = {}
        for selection in checks["downloads"]:
            identity, body = selection["id"], selection["body"]
            try:
                generation = body.get("generation")
                with self.owner.lock:
                    if self._current(identity, generation) is None:
                        continue
                entries, observation = self.owner.catalogs.subscription_candidates(body, refreshed)
                with self.owner.lock:
                    if self._current(identity, generation) is None:
                        continue
                    progress(selection["offset"], checks["count"], "queueing subscribed packages")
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
