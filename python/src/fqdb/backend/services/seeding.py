"""Restore verified local packages and manage native seed handles."""

from __future__ import annotations

from functools import lru_cache
import time

from fqdb.backend.spring import manage, wait_native_job
from fqdb.bt.listen import normalize_listen
from fqdb.util import FQDBError
from .provision import selected

SEED_RECONCILE_SECONDS = 2


@lru_cache(maxsize=32)
def _provider_work(verifying, enabled, automatic, pending, uploads):
    return manage("provider.work", {
        "verifying": verifying, "enabled": enabled, "automatic": automatic, "pending": pending, "uploads": uploads,
    })


@lru_cache(maxsize=16)
def _scan_interval(enabled, activated, gateway, automatic):
    return manage("provider.scan_interval", {
        "enabled": enabled, "activated": activated, "gateway": gateway, "automatic": automatic,
    })


class Seeding:
    """Own local sharing authorization for a single service session."""

    def __init__(self, owner):
        self.owner, self.store, self.config, self.lock = owner, owner.store, owner.config, owner.lock
        self._enabled = False
        self.automatic = False
        self.auto_activated = False
        self.parent_pid = None
        self.generation = 0
        self.preparation = None
        self.verifying_seeds = set()
        self.issues = []
        self.native_issues = {}
        self._snapshot = None
        self._restore_pending = False
        self._refresh_after = 0
        self._reconcile_after = 0
        self.state = {
            "status": "stopped",
            "message": "做种已停止。",
            "eligible": None,
            "checked": 0,
            "prepared": 0,
            "issues": [],
        }

    @property
    def enabled(self):
        return self._enabled

    @enabled.setter
    def enabled(self, value):
        if self._enabled != value:
            self._enabled = value
            self.owner.sync_seed_authorization()

    def has_work(self):
        engine = self.owner._engine
        return _provider_work(bool(self.verifying_seeds), self.enabled, self.automatic,
                              self._restore_pending, bool(engine and engine.uploads))

    def start_auto(self):
        with self.lock:
            self.auto_activated = True
            if not manage("seeding.auto", {
                "enabled": self.enabled, "state": self.state["status"], "auto_seed": self.config.read()["auto_seed"],
            }):
                return
            self.enabled = self.automatic = True
            self.clear_candidates()
            self._restore_pending = True
            self.native_issues.clear()
            self.state = self.state | {"checked": 0, "prepared": 0, "issues": []}
            self._invalidate()

    def cancel_preparation(self):
        if self.preparation is not None:
            manage("provider.cancel_preparation", {"callback": self.preparation})
            self.preparation = None

    def deactivate(self):
        self.cancel_preparation()
        self.enabled = False
        self.automatic = False
        self.parent_pid = None
        self.generation += 1
        self._restore_pending = False
        self._invalidate()
        self.state = self.state | {"status": "stopped", "message": "做种已暂停。", "eligible": 0, "issues": []}

    def stop(self, args):
        policy = manage("seeding.stop", {
            "scoped": "parent_pid" in args, "ownsSession": args.get("parent_pid") == self.parent_pid,
            "automaticActivated": self.auto_activated,
        })
        if policy == "ignore":
            return self.owner.status()
        self.deactivate()
        if policy == "disable_auto":
            self.config.update(provider=False, auto_seed=False)
        else:
            self.config.update(provider=False)
            if policy == "resume_auto":
                self.start_auto()
        engine = self.owner._engine
        if engine is not None:
            self.reconcile()
        return self.owner.status()

    def verify(self, entry):
        identity = entry.info_hash
        with self.lock:
            engine = self.owner.engine
            self.store._storage("seeding.verify_start", session=engine._id, entry=entry.to_dict())
            engine._forget(identity)
            engine._handle(identity)
            engine.uploads.add(identity)
            self.verifying_seeds.add(identity)
        try:
            wait_native_job("seeding.verify_wait", {"session": engine._id, "id": identity})
        finally:
            with self.lock:
                self.verifying_seeds.discard(identity)
                if not self.wants_seed(entry):
                    engine.remove(identity)

    def wants_seed(self, entry):
        return self.enabled and selected(entry, self.config.read())

    def native_error(self, identity, reason):
        self.native_issues[identity] = reason
        self._invalidate()

    def storage_changed(self, identity):
        # The next reconcile must wait for a scan that includes the installed file.
        self.clear_candidates()
        self.native_issues.pop(identity, None)
        self._invalidate()

    def clear_candidates(self):
        if self._snapshot is not None:
            manage("seeding.release_inventory", {"snapshot": self._snapshot})
        self._snapshot = None

    def _invalidate(self):
        self._refresh_after = 0
        self._reconcile_after = 0

    def refresh_candidates(self):
        """Read seed evidence without holding the owner lock across filesystem work."""
        with self.lock:
            now = time.monotonic()
            if self.owner.closing or now < self._refresh_after:
                return
            interval = _scan_interval(self.enabled, self.auto_activated, self.owner.gateway_enabled, self.automatic)
            if not interval:
                return
            deadline = now + interval
            self._refresh_after = deadline
            native_issues = self.native_issues.copy()
            uploading = self.owner._engine.uploads.copy() if self.automatic and self.owner._engine else set()
        try:
            result = self._scan_candidates(self.config.read(), native_issues, uploading)
        except Exception:
            with self.lock:
                if self._refresh_after == deadline:
                    self._restore_pending = False
            raise
        with self.lock:
            if self._refresh_after != deadline or self.owner.closing:
                manage("seeding.release_inventory", {"snapshot": result["snapshot"]})
                return
            self.clear_candidates()
            self._snapshot = result["snapshot"]
            self.issues = result["issues"]
            if self.enabled and self.owner._engine is None:
                self._restore_pending = bool(result["eligible"])
            self._refresh_after = time.monotonic() + interval
            self._reconcile_after = 0

    def _scan_candidates(self, cfg, native_issues, uploading):
        self.config.check_available()
        return wait_native_job("seeding.scan_inventory", {
            "root": str(self.config.root), "path": str(self.store.path), "native_issues": native_issues,
            "uploading": sorted(uploading), "keep_old": cfg["seed_old_versions"],
            "scopes": cfg["provider_scopes"], "start": cfg["provider_start"], "end": cfg["provider_end"],
        })

    def overview(self, *, include_transfers=False):
        engine = self.owner._engine
        return manage("seeding.inventory_state", {
            "root": str(self.config.root), "session": engine._id if engine is not None else None,
            "snapshot": self._snapshot, "include_transfers": include_transfers, "state": self.state,
            "issues": self.issues, "enabled": self.enabled, "auto_activated": self.auto_activated,
        })

    def status(self):
        return self.overview()["provision"]

    def start(self, args):
        from .provision import prepare
        from fqdb.catalog.magnet_manifest import scope_identity

        cfg = self.config.read()
        plan = manage("seeding.setup", {"options": args, "current": {
            key: cfg[key] for key in ("provider_scopes", "provider_start", "provider_end", "upload_limit", "seed_old_versions")
        }})
        if plan["automatic"]:
            with self.lock:
                self.config.update(auto_seed=True)
                self.start_auto()
                return self.owner.status()

        settings = cfg | plan["settings"]
        scopes = settings["provider_scopes"]
        for scope in scopes:
            identity = scope_identity(scope)
            dataset, frequency = identity["dataset"], identity["frequency"]
            schema = self.store.dataset(dataset, required=False)
            registered = bool(schema and frequency in schema.frequencies)
            sparse = not registered and any(entry.sparse for entry, _ in self.store.active(dataset, frequency))
            manage("seeding.validate_scope", {"registered": registered, "sparse": sparse, "scope": scope})
        parent_pid = plan["parent_pid"]
        limit = settings["upload_limit"]
        listen = normalize_listen(args["listen"]) if "listen" in args else None
        with self.lock:
            if listen is not None:
                self.owner.peers.settings({"listen": listen})
            self.cancel_preparation()
            self.generation += 1
            generation = self.generation
            self.enabled = False
            self.automatic = False
            self.parent_pid = None
            self.issues = []
            self.native_issues.clear()
            self.clear_candidates()
            self._restore_pending = False
            self._invalidate()
            self.state = {
                "status": "preparing",
                "message": "正在准备并校验本地数据。",
                "eligible": None,
                "checked": 0,
                "prepared": 0,
                "issues": [],
            }

        def cancelled():
            return self.owner.closing or generation != self.generation

        with self.owner.storage_lock:
            if cancelled():
                return self.owner.status()
            try:
                prepared = prepare(self, settings, cancelled=cancelled)
            except Exception:
                if not cancelled():
                    self.state = {
                        "status": "invalid_data",
                        "message": "本地数据准备失败，请检查文件和元数据。",
                        "eligible": 0,
                        "checked": 0,
                        "prepared": 0,
                        "issues": [],
                    }
                raise
            with self.lock:
                if cancelled():
                    return self.owner.status()
                if prepared["eligible"] and listen is not None:
                    session = self.owner.engine.session
                    port = int(listen.rsplit(":", 1)[1])
                    if not session.is_listening() or (port and session.listen_port() != port):
                        self.state = prepared | {
                            "status": "invalid_data",
                            "message": f"无法在 {listen} 上监听 BT 连接。",
                        }
                        raise FQDBError(f"Could not bind BT listen address {listen}")
                self.state = prepared
                self.config.update(provider=bool(prepared["eligible"]), **plan["settings"])
                if prepared["eligible"]:
                    if parent_pid is None:
                        self.config.update(auto_seed=True)
                    self.owner.peers.apply_upload_limit(limit)
                    self.owner.peers.apply_priority()
                    self.enabled = True
                    self.parent_pid = parent_pid
                    self._invalidate()
                    self.refresh_candidates()
                    self.owner.tick()
                return self.owner.status()

    def reconcile(self):
        if self.enabled and self._snapshot is None:
            return
        now = time.monotonic()
        if now < self._reconcile_after:
            return
        self._reconcile_after = now + SEED_RECONCILE_SECONDS
        result = self.owner.engine.reconcile_seeds(
            self.store, self._snapshot if self.enabled else None, self.verifying_seeds, self.native_issues,
            self.owner.transfers._authorized, self.automatic,
        )
        self._restore_pending = result["pending"]
        if result["issues"]:
            self.native_issues.update(result["issues"])
            self._invalidate()
        if self._restore_pending:
            self._reconcile_after = 0
