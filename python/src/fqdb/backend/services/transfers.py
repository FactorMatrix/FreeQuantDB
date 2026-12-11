"""Durable download authorization, native handles and transfer jobs."""

from __future__ import annotations

from functools import lru_cache
import logging
from pathlib import Path
import tempfile
import time
import uuid

from fqdb.bt.states import CHECKING, native_state
from fqdb.bt.torrents import torrent_cache_path, check_metadata
from fqdb.backend.spring import manage, wait_native_job
from fqdb.backend.transfer_policy import transfer_rules
from fqdb.catalog.magnet_manifest import package_path
from fqdb.catalog.models import Entry
from fqdb.layout import runtime_path
from fqdb.publish.paths import resolve_file
from fqdb.util import FQDBError, atomic_bytes

log = logging.getLogger(__name__)


@lru_cache(maxsize=16)
def _preparation_plan(pending, has_preparation, job_status):
    return manage("downloads.begin", {
        "metadata_pending": pending, "has_preparation": has_preparation, "job_status": job_status,
    })


@lru_cache(maxsize=1)
def _resume_transition():
    return manage("downloads.resume", {})


class Transfers:
    """Drive only downloads authorized by this data root's current owner."""

    def __init__(self, owner):
        self.owner, self.store, self.config, self.lock = owner, owner.store, owner.config, owner.lock
        self._authorized = set()
        self._receiving = set()
        self.started = {}
        self.preparation_jobs = {}
        self.last_peer_connect = 0
        self._queue_plan = None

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
        states = transfer_rules()["work"]
        unauthorized = [{"id": task["id"], "status": task["status"]} for task in tasks
                        if task["id"] not in self._authorized and task["status"] in states]
        updates = manage("downloads.project", {"rows": unauthorized}) if unauthorized else {}
        return [self._native_task(task) | updates.get(task["id"], {}) for task in tasks]

    def _native_task(self, task):
        engine = self.owner._engine
        identity = task["id"]
        handle = engine.handles.get(identity) if engine is not None else None
        if handle is None or not handle.is_valid():
            task = task | {
                "metrics": task.get("metrics", {})
                | {"peers": 0, "download_rate": 0, "upload_rate": 0, "seeding": False}
            }
        elif task["status"] == "complete":
            metrics = self._metrics(identity, handle.status())
            metrics["downloaded"] = max(metrics["downloaded"], task["metrics"].get("downloaded", 0))
            task = task | {"metrics": task["metrics"] | metrics}
        return task

    def authorized_downloads(self, downloading_ids):
        """Interrupted durable downloads remain paused until authorized by this owner."""
        return sorted(self._authorized.intersection(downloading_ids))

    def states(self, ids):
        if not isinstance(ids, list) or any(not isinstance(identity, str) for identity in ids):
            raise FQDBError("Expected a list of transfer task IDs")
        records = self.store.tasks_by_ids(ids)
        if any(identity not in records for identity in ids):
            raise FQDBError("Selected transfer task no longer exists")
        return self.task_states(records[identity] for identity in ids)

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

    @property
    def receiving(self):
        return bool(self._receiving)

    def begin(self, task):
        identity, body = task["id"], task["body"]
        root = self.config.root
        pending = identity in self.owner.engine.metadata_pending
        preparation = self.preparation_jobs.get(identity)
        job = self.owner.jobs.get(preparation[0]) if preparation is not None and not pending else None
        decision = _preparation_plan(pending, preparation is not None, job["status"] if job else None)
        if decision == "reuse_metadata":
            self._start_attempt(task, "fetching_metadata")
            return
        if decision == "submit_preparation":
            token = uuid.uuid4().hex
            job = self.owner.jobs.submit("transfer_prepare", body | {"attempt_token": token})
            self.preparation_jobs[identity] = (job["job_id"], token)
            self.store.set_task(identity, status="preparing", reason=None)
            return
        if decision == "wait":
            return
        if decision == "error":
            raise FQDBError(job["error"] or "Transfer preparation cancelled")
        self.preparation_jobs.pop(identity, None)
        self.owner.engine.remove(identity)
        save = runtime_path(root, "staging") / identity
        entry = Entry(**body["entry"])
        cached = torrent_cache_path(root, entry)
        status = manage("downloads.native_attempt", {"cached": cached.is_file(), "magnet": bool(entry.magnet)})
        if status == "checking":
            self.owner.engine.add(identity, cached, save, magnet=entry.magnet)
        else:
            self.owner.engine.add_magnet(identity, entry.magnet, save)
        self._start_attempt(task, status)

    def _start_attempt(self, task, status):
        self.started[task["id"]] = time.monotonic()
        self.store.set_task(
            task["id"],
            status=status,
            reason=None,
            attempts=task["attempts"] + 1,
        )

    def finish_file(self, task, handle, status):
        entry = Entry(**task["body"]["entry"])
        if Path(status.save_path) != runtime_path(self.config.root, "staging") / task["id"]:
            raise FQDBError("Completed torrent is outside its download staging directory")
        source = Path(status.save_path) / Path(entry.file).name
        native_size = self.owner.engine.completed_size(task["id"], entry, handle=handle)
        entry = self.store.activate_bt(entry, source, native_size)
        identity = task["id"]
        try:
            if self.owner.seeding.wants_seed(entry):
                try:
                    self.owner.engine.promote(
                        identity, source, resolve_file(self.config.root, entry, immutable=True)
                    )
                    return
                except Exception:
                    # The complete local data can be restored from its final path.
                    log.exception("Could not transition completed torrent %s to its installed path", identity)
            self.owner.engine.remove(identity)
            source.unlink(missing_ok=True)
        except Exception:
            log.warning("Could not finish staging cleanup for completed torrent %s", identity, exc_info=True)
        finally:
            self._complete(identity)

    def _complete(self, identity, **details):
        self.owner.seeding.storage_changed(identity)
        metrics = self.store.task(identity)["metrics"] | {"bt_pieces_verified": True} | details
        metrics.setdefault("downloaded", 0)
        self.store.set_task(identity, status="complete", reason=None, progress=1, metrics=metrics)
        self.started.pop(identity, None)
        self._authorized.discard(identity)
        self.owner.invalidate_overview()

    def fail(self, task, reason, retry):
        cfg = self.config.read()
        self.preparation_jobs.pop(task["id"], None)
        current = self.store.task(task["id"])
        decision = manage("downloads.failure", {
            "retry": retry, "attempts": current["attempts"], "max_retries": cfg["max_retries"],
            "timestamp": time.time(), "retry_interval": cfg["retry_interval"],
        })
        can_retry = decision["retry"]
        # Let a delayed tracker response, BEP 9 exchange or WebRTC handshake
        # finish during backoff. The metadata-only handle cannot request pieces.
        if not can_retry or task["id"] not in self.owner.engine.metadata_pending:
            self.owner.engine.remove(task["id"])
        if not can_retry:
            self._authorized.discard(task["id"])
            self.started.pop(task["id"], None)
        self.store.set_task(
            task["id"],
            status=decision["status"],
            reason=reason,
            next_retry=decision["next_retry"],
        )
        if not can_retry:
            self.owner.invalidate_overview()
        log.warning("Task %s: %s", task["id"], reason)

    def tick(self, cfg):
        self._start_ready(cfg)
        self._receiving = self._update_handles(cfg)
        self.owner.peers.apply_upload_limit(cfg["upload_limit"])
        if time.monotonic() - self.last_peer_connect >= 1:
            endpoints = [(node["ip"], node["port"]) for node in cfg["peer_nodes"] if node["enabled"]]
            endpoints.extend(self.owner.public_easytier.endpoints())
            self.owner.engine.connect(endpoints)
            self.last_peer_connect = time.monotonic()

    def _start_ready(self, cfg):
        if not self._authorized:
            self._queue_plan = None
            return
        engine = self.owner._engine
        pending = self._authorized.intersection(engine.metadata_pending) if engine is not None else set()
        owner, previous = self._queue_plan or (str(uuid.uuid4()), None)
        authorized = previous if previous == self._authorized else frozenset(self._authorized)
        args = {
            "owner": owner, "pending": list(pending), "timestamp": time.time(), "max_active": cfg["max_active"],
        }
        if previous is None:
            args["ids"] = list(authorized)
        elif previous != authorized:
            args["add_ids"] = list(authorized - previous)
            args["remove_ids"] = list(previous - authorized)
        page = self.store._task_storage("task_queue", **args)
        if page.get("need_authorization"):
            # A restarted JVM cannot inherit authorization from its predecessor.
            args.pop("add_ids", None)
            args.pop("remove_ids", None)
            page = self.store._task_storage("task_queue", **(args | {"ids": list(authorized)}))
        self._queue_plan = owner, authorized
        slots = page["slots"]
        waiting_metadata = []
        while True:
            for action in page["actions"]:
                identity, status = action["id"], action["status"]
                if identity not in self._authorized:
                    continue
                if status == "preparing" or (status == "queued" and slots):
                    task = self.store.task(identity)
                    if task is None or task["status"] != status:
                        continue
                    try:
                        self.begin(task)
                        if status == "queued":
                            slots -= 1
                    except Exception as exc:
                        self.fail(task, str(exc), retry=False)
                elif action["pending"]:
                    waiting_metadata.append(identity)
            if "cursor" not in page or (not slots and not page["tail_required"]):
                break
            page = self.store._task_storage(
                "task_queue_page", owner=owner, generation=page["generation"], cursor=page["cursor"], slots=slots,
            )

        # Pending metadata may occupy spare slots. It yields to authorized ready work.
        for identity in waiting_metadata[slots:]:
            engine.remove(identity)

    def _metrics(self, identity, s):
        return {
            "peers": s.num_peers,
            "download_rate": s.download_rate,
            "upload_rate": s.upload_rate,
            "uploaded": max(s.all_time_upload, s.total_payload_upload),
            "downloaded": max(s.all_time_download, s.total_payload_download),
            "seeding": s.is_seeding,
            "save_path": s.save_path,
        } | self.owner.engine.metadata_audit.get(identity, {})

    def _observe_handle(self, identity, handle):
        engine = self.owner.engine
        if not handle.is_valid() or identity in self.owner.seeding.verifying_seeds:
            return
        if identity in engine.uploads:
            reason = engine.errors.pop(identity, None)
            if reason:
                if identity in engine.moves:
                    self.owner.seeding.storage_changed(identity)
                else:
                    self.owner.seeding.native_error(identity, reason)
                engine.remove(identity)
            return
        task = self.store.task(identity)
        reason = engine.errors.pop(identity, None)
        if reason:
            if task:
                self.fail(task, reason, retry=False)
            else:
                engine.remove(identity)
            return
        if not task or task["status"] not in transfer_rules()["active"]:
            return
        s = handle.status()
        metrics = self._metrics(identity, s)
        self.store.set_task(identity, progress=float(s.progress), metrics=metrics)
        metadata = identity in engine.metadata_pending
        accepted = False
        if metadata:
            try:
                accepted = engine.accept_metadata(identity, Entry(**task["body"]["entry"]))
            except Exception as exc:
                self.fail(task, f"metadata_invalid: {exc}", retry=False)
                return
        timestamp = time.monotonic()
        state = native_state(s.state)
        observation = {
            "id": identity, "metadata": metadata, "accepted": accepted, "complete": s.is_seeding,
            "elapsed": timestamp - self.started.get(identity, timestamp), "peers": s.num_peers,
            "checking": state in CHECKING,
            "downloading": state == "downloading", "authorized": identity in self._authorized,
            "progress": s.progress, "previous_progress": task["progress"], "rate": s.download_rate,
            "payload_rate": s.download_payload_rate, "downloaded": s.total_payload_download,
            "previous_bytes": task["metrics"].get("downloaded", 0),
        }
        return observation, task, metrics, s

    def _update_handles(self, cfg):
        rows, native = [], {}
        for identity, handle in list(self.owner.engine.handles.items()):
            observed = self._observe_handle(identity, handle)
            if observed:
                row, task, metrics, status = observed
                rows.append(row)
                native[identity] = task, metrics, status, handle
        if not rows:
            return set()
        receiving = set()
        decisions = manage("downloads.observe", {"rows": rows, "peer_timeout": cfg["peer_timeout"]})
        for decision in decisions:
            identity = decision["id"]
            task, metrics, status, handle = native[identity]
            stage = decision.get("stage")
            if retry := decision.get("retry"):
                self.fail(task, retry, retry=True)
            elif stage == "complete":
                try:
                    if not self.owner.engine.flushed_for_read(identity, handle):
                        continue
                    self.finish_file(task, handle, status)
                except Exception as exc:
                    self.fail(task, f"validation_or_storage_failed: {exc}", retry=False)
            elif stage == "accepted":
                self.started[identity] = time.monotonic()
                self.store.set_task(identity, status=decision["status"], reason=None,
                                    metrics=metrics | self.owner.engine.metadata_audit[identity])
            else:
                if decision.get("advance"):
                    self.started[identity] = time.monotonic()
                fields = {key: decision[key] for key in ("status", "reason", "progress") if key in decision}
                self.store.set_task(identity, **fields)
                if decision.get("receiving"):
                    receiving.add(identity)
        return receiving

    def control(self, identity, operation):
        if not self.store.task(identity):
            raise FQDBError("Unknown task")
        decision = manage("downloads.control", {"operation": operation})
        engine = self.owner._engine
        if not decision["authorize"]:
            self._authorized.discard(identity)
            self.started.pop(identity, None)
            if engine is not None:
                engine.save_resume()
                engine.remove(identity)
            self.store.set_task(identity, status=decision["status"])
        else:
            self.activate([identity])
            if engine is not None:
                engine.remove(identity)
            self.store.set_task(identity, status=decision["status"], attempts=0, reason=None)
        self._receiving.discard(identity)
        if engine is not None:
            self.owner.peers.apply_upload_limit(self.config.read()["upload_limit"])
        self.preparation_jobs.pop(identity, None)
        return self.store.task(identity)

    def prepare(self, args, progress):
        entry = Entry(**args["entry"])
        request = {"root": str(self.store.root), "entry": entry.to_dict()}
        if manage("downloads.rollup_eligible", {"kind": entry.period_kind}):
            staging = Path(wait_native_job("transfer.stage_directory", {"root": request["root"]})["path"])
            if self._try_rollup(entry, staging, args["attempt_token"], progress):
                return {"reconstructed": True}
        with self.owner.storage_lock:
            result = wait_native_job("transfer.prepare", request)
        if result["copied"]:
            progress(1, 1, "copied existing pieces into isolated staging")
        return {"save_path": result["save_path"]}

    def _try_rollup(self, entry, staging, token, progress):
        catalog = self.owner.catalogs.catalog
        relative = package_path(f"{entry.dataset}/{entry.frequency}", entry.period)
        try:
            with self.owner.storage_lock:
                package = catalog.package_descriptor(relative)
        except (OSError, FQDBError):
            return False
        if not manage("downloads.rollup_eligible", {
            "kind": entry.period_kind, "expected": entry.info_hash, "hash": package["info_hash"],
            "recipe": package.get("rollup"),
        }):
            return False
        from fqdb.publish.reconstruct import reconstruct_rollup

        progress(0, 1, "reconstructing from local packages")
        with tempfile.TemporaryDirectory(dir=staging, prefix="rollup-") as directory:
            result = Path(directory) / Path(entry.file).name
            try:
                payload = reconstruct_rollup(self.store, package, result)
                size = check_metadata(payload, entry, self.store.root)["size"]
            except (OSError, ValueError, RuntimeError) as exc:
                log.info("Local reconstruction of %s unavailable: %s", entry.info_hash, exc)
                return False
            # Cancellation, retry or a replacement catalog may win during the merge.
            # Leave partial native downloads and their resume state untouched.
            with self.owner.storage_lock, self.lock:
                current = self.preparation_jobs.get(entry.info_hash)
                attempt = {"closing": self.owner.closing, "attempt": current[1] if current else None, "expected": token}
                manage("downloads.rollup_authorize", attempt)
                manage("downloads.rollup_authorize", attempt | {"job_status": self.owner.jobs.get(current[0])["status"]})
                visible = catalog.package_descriptor(relative)
                if not manage("downloads.rollup_matches", {
                    "hash": visible["info_hash"], "expected": entry.info_hash,
                    "recipe": package["rollup"], "current_recipe": visible.get("rollup"),
                    "sha256": package["sha256"], "current_sha256": visible.get("sha256"),
                }):
                    return False
                cached = torrent_cache_path(self.store.root, entry)
                try:
                    atomic_bytes(cached, payload, immutable=True)
                except FileExistsError:
                    check_metadata(cached, entry, self.store.root)
                self.store.activate_bt(entry, result, size)
                self._complete(entry.info_hash, reconstructed=True)
                self.preparation_jobs.pop(entry.info_hash, None)
        return True
