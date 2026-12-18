"""Durable download authorization, native handles and transfer jobs."""

from __future__ import annotations

from functools import lru_cache
import logging
import time
import uuid

from fqdb.backend.spring import manage, wait_native_job
from fqdb.backend.transfer_policy import transfer_rules

log = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def _resume_transition():
    return manage("downloads.resume", {})


class Transfers:
    """Drive only downloads authorized by this data root's current owner."""

    def __init__(self, owner):
        self.owner, self.store, self.config, self.lock = owner, owner.store, owner.config, owner.lock
        self._authorized = set()
        self.last_peer_connect = 0
        self._queue_plan = None

    def restart(self):
        self._queue_plan = None
        if self._authorized:
            self.store.resume_tasks(self._authorized, _resume_transition())

    def activate(self, task_ids, *, queued=False):
        """Authorize downloads selected directly or through a saved subscription."""
        with self.lock:
            selected = set(task_ids)
            newly_authorized = selected - self._authorized
            if not queued and newly_authorized:
                self.store.resume_tasks(newly_authorized, _resume_transition())
            self._authorized.update(selected)
            if newly_authorized:
                self.owner.invalidate_overview()

    def task_state(self, task):
        return self.task_states([task])[0]

    def task_states(self, tasks):
        """Project interrupted durable work without changing it during a read."""
        tasks = list(tasks)
        if not tasks:
            return []
        engine = self.owner._engine
        return manage("downloads.task_views", {
            "tasks": tasks, "session": engine._id if engine is not None else None,
            "authorized": list(self._authorized),
        })

    def authorized_downloads(self, downloading_ids):
        """Interrupted durable downloads remain paused until authorized by this owner."""
        return sorted(self._authorized.intersection(downloading_ids))

    def states(self, ids):
        engine = self.owner._engine
        return self.store._storage(
            "downloads.selected_states", ids=ids, session=engine._id if engine else None,
            authorized=list(self._authorized),
        )

    def has_work(self):
        return bool(self._authorized and self.store.scheduled_tasks(
            self._authorized, transfer_rules()["work"], first_only=True,
        ))

    def active_ids(self, candidates):
        identities = self._authorized.intersection(candidates)
        if not identities:
            return set()
        return {row["id"] for row in self.store.scheduled_tasks(identities, transfer_rules()["work"])}

    def is_active(self, identity):
        return bool(self.active_ids((identity,)))

    def _installed(self, identity, result):
        engine = self.owner.engine
        if result["promoted"]:
            engine.promoted(identity)
        else:
            engine._forget(identity)
        if result.get("cleanup_error"):
            log.warning("Could not finish staging cleanup for %s: %s", identity, result["cleanup_error"])
        self.owner.seeding.storage_changed(identity)
        self._authorized.discard(identity)
        self.owner.invalidate_overview()

    def fail(self, identity, reason, retry):
        cfg = self.config.read()
        engine = self.owner.engine
        result = self.store._storage("downloads.fail_attempt", session=engine._id, id=identity, reason=reason,
                                     retry=retry, max_retries=cfg["max_retries"], retry_interval=cfg["retry_interval"],
                                     timestamp=time.time())
        self._failed(identity, reason, result)

    def _failed(self, identity, reason, result):
        if result["removed"]:
            self.owner.engine._forget(identity)
        if result["finished"]:
            self._authorized.discard(identity)
            self.owner.invalidate_overview()
        log.warning("Task %s: %s", identity, reason)

    def tick(self, cfg):
        self._start_ready(cfg)
        self._update_handles(cfg)
        if time.monotonic() - self.last_peer_connect >= 1:
            endpoints = [(node["ip"], node["port"]) for node in cfg["peer_nodes"] if node["enabled"]]
            endpoints.extend(self.owner.public_easytier.endpoints())
            self.owner.engine.connect(endpoints)
            self.last_peer_connect = time.monotonic()

    def release_queue(self):
        if self._queue_plan is not None:
            # This only evicts the JVM authorization cache, even if the disk is offline.
            manage("storage.task_queue_release", {"path": str(self.store.path), "owner": self._queue_plan[0]})
            self._queue_plan = None

    def _start_ready(self, cfg):
        if not self._authorized:
            self.release_queue()
            return
        engine = self.owner.engine
        owner, previous = self._queue_plan or (str(uuid.uuid4()), None)
        authorized = previous if previous == self._authorized else frozenset(self._authorized)
        args = {
            "owner": owner, "session": engine._id, "timestamp": time.time(), "max_active": cfg["max_active"],
            "scheduler": self.owner.jobs.scheduler,
            "max_retries": cfg["max_retries"], "retry_interval": cfg["retry_interval"],
        }
        if previous is None:
            args["ids"] = list(authorized)
        elif previous != authorized:
            args["add_ids"] = list(authorized - previous)
            args["remove_ids"] = list(previous - authorized)
        result = self.store._storage("downloads.run_queue", **args)
        if result.get("need_authorization"):
            args.pop("add_ids", None)
            args.pop("remove_ids", None)
            result = self.store._storage("downloads.run_queue", **(args | {"ids": list(authorized)}))
        self._queue_plan = owner, authorized
        for change in result["changes"]:
            identity, action = change["id"], change["action"]
            if action == "start":
                engine.started(identity, metadata=change["metadata"])
            elif action in ("failed", "yield"):
                engine._forget(identity)
                if action == "failed":
                    self._authorized.discard(identity)
                    self.owner.invalidate_overview()

    def _native_error(self, engine, identity, reason):
        if identity in engine.uploads:
            if identity in engine.moves:
                self.owner.seeding.storage_changed(identity)
            else:
                self.owner.seeding.native_error(identity, reason)
            engine.remove(identity)
        else:
            self.fail(identity, reason, retry=False)

    def _update_handles(self, cfg):
        engine = self.owner.engine
        verifying = self.owner.seeding.verifying_seeds
        for identity in list(engine.errors):
            if identity not in verifying:
                self._native_error(engine, identity, engine.errors.pop(identity))
        if len(engine.handles) == len(engine.uploads):
            self.owner.peers.apply_upload_limit(cfg["upload_limit"])
            return
        result = wait_native_job("downloads.advance_session", {
            "root": str(self.store.root), "enabled": self.owner.seeding.enabled, "settings": cfg,
            "max_retries": cfg["max_retries"], "retry_interval": cfg["retry_interval"],
            "session": engine._id, "path": str(self.store.path), "authorized": list(self._authorized),
            "verifying": list(verifying),
            "peer_timeout": cfg["peer_timeout"],
        })
        for identity, audit in result["accepted"].items():
            engine.metadata_pending.discard(identity)
            engine.metadata_audit[identity] = audit
        for failure in result["failures"]:
            self._failed(failure["id"], failure["reason"], failure)
        for item in result["completed"]:
            self._installed(item["id"], item)

    def control(self, identity, operation):
        engine = self.owner._engine
        authorized = identity in self._authorized
        result = self.store._storage("downloads.control_attempt", session=engine._id if engine else None,
                                     id=identity, operation=operation, authorized=authorized)
        if result["authorize"]:
            self._authorized.add(identity)
            if not authorized:
                self.owner.invalidate_overview()
        else:
            self._authorized.discard(identity)
        if engine is not None:
            engine._forget(identity)
        return result["task"]
