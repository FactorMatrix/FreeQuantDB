"""Restore verified local packages and manage native seed handles."""

from __future__ import annotations

from functools import lru_cache
from itertools import islice
from stat import S_ISREG
import time

import libtorrent as lt

from fqdb.backend.spring import manage
from fqdb.bt.listen import normalize_listen
from fqdb.bt.torrents import torrent_cache_path, validate_daily
from fqdb.publish.paths import resolve_file
from fqdb.util import FQDBError, safe_path
from .provision import permits_seed_verification, selected, selected_ids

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
        self.enabled = False
        self.automatic = False
        self.auto_activated = False
        self.parent_pid = None
        self.generation = 0
        self.verifying_seeds = set()
        self.issues = []
        self.native_issues = {}
        self._candidates = None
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
            self._candidates = None
            self._restore_pending = True
            self.native_issues.clear()
            self.state = self.state | {"checked": 0, "prepared": 0, "issues": []}
            self._invalidate()

    def deactivate(self):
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
        # Keep the owner polling native alerts while hashing runs in libtorrent.
        with self.lock:
            task = self.store.task(entry.info_hash)
            if task and not permits_seed_verification(task["status"]):
                raise FQDBError("Pause or cancel the active download before publishing the same content")
            # A cached native handle may still have open descriptors for damaged
            # bytes. Local publication must hash the newly validated snapshot.
            self.owner.engine.remove(entry.info_hash)
            try:
                handle = self.owner.engine.add(
                    entry.info_hash,
                    torrent_cache_path(self.config.root, entry),
                    resolve_file(self.config.root, entry, immutable=True).parent,
                    recheck=True,
                    upload_only=True,
                    magnet=entry.magnet,
                )
            except Exception:
                self.owner.engine.remove(entry.info_hash)
                raise
            self.verifying_seeds.add(entry.info_hash)
        deadline = time.monotonic() + 60
        try:
            while not handle.status().is_seeding:
                with self.lock:
                    if not self.owner.thread.is_alive():
                        self.owner.engine.poll()
                    if entry.info_hash in self.owner.engine.errors:
                        raise FQDBError(self.owner.engine.errors.pop(entry.info_hash))
                if time.monotonic() > deadline:
                    raise FQDBError("Local libtorrent seed verification timed out; catalog not published")
                time.sleep(0.05)
        finally:
            with self.lock:
                self.verifying_seeds.discard(entry.info_hash)
                if not self.wants_seed(entry):
                    self.owner.engine.remove(entry.info_hash)

    def wants_seed(self, entry):
        return self.enabled and selected(entry, self.config.read())

    def native_error(self, identity, reason):
        self.native_issues[identity] = reason
        self._invalidate()

    def storage_changed(self, identity):
        # The next reconcile must wait for a scan that includes the installed file.
        self._candidates = None
        self.native_issues.pop(identity, None)
        self._invalidate()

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
            ready, issues = self._scan_candidates(self.config.read(), native_issues, uploading)
        except Exception:
            with self.lock:
                if self._refresh_after == deadline:
                    self._restore_pending = False
            raise
        with self.lock:
            if self._refresh_after != deadline or self.owner.closing:
                return
            self._candidates = ready
            self.issues = issues
            if self.enabled and self.owner._engine is None:
                self._restore_pending = bool(ready)
            self._refresh_after = time.monotonic() + interval
            self._reconcile_after = 0

    def _scan_candidates(self, cfg, native_issues, uploading):
        active = {e.info_hash: e for e, _ in self.store.active()}
        cached = self.store.verified_versions()
        historical = manage("seeding.history", {
            "active": list(active), "verified": list(cached), "uploading": sorted(uploading),
            "keepOld": cfg["seed_old_versions"],
        }) if cached else []
        entries = active | self.store.entries_by_hash(historical)
        included = selected_ids(entries.values(), cfg)
        observations, details = [], {}
        for identity, entry in entries.items():
            if identity not in included:
                continue
            observation = {"id": identity, "nativeError": identity in native_issues}
            try:
                immutable = resolve_file(self.config.root, entry, immutable=True)
                files = [immutable.stat()]
                if identity in active:
                    files.append(safe_path(self.config.root, entry.file).stat())
                observation["files"] = [
                    {"regular": S_ISREG(f.st_mode), "size": f.st_size, "mtime": f.st_mtime_ns,
                     "device": str(f.st_dev), "inode": str(f.st_ino)} for f in files
                ]
                observation["metadata"] = torrent_cache_path(self.config.root, entry).is_file()
                evidence = cached.get(identity)
                if evidence:
                    observation["verified"] = {"size": evidence["size"], "mtime": evidence["mtime_ns"]}
            except FileNotFoundError:
                observation["error"] = "published_but_local_missing"
            except (FQDBError, OSError) as exc:
                observation["error"] = "data_invalid"
                details[identity] = str(exc)
            observations.append(observation)
        rejected = manage("seeding.classify", {"entries": observations}) if observations else {}
        ready, issues = {}, []
        for identity, entry in entries.items():
            if identity not in included:
                continue
            if identity not in rejected:
                ready[identity] = entry
                continue
            issue = {"entry": entry.to_dict(), "reason": rejected[identity]}
            if issue["reason"] == "data_invalid":
                issue["detail"] = details.get(identity, native_issues.get(identity, ""))
            issues.append(issue)
        return ready, issues

    def _upload_activity(self, transfers):
        engine = self.owner._engine
        candidates = self._candidates
        if not self.enabled or not candidates or engine is None:
            return {}
        if transfers is None:
            states = (
                handle.status() for identity, handle in engine.handles.items()
                if identity in candidates and identity not in engine.moves and handle.is_valid()
            )
            observations = ((s.upload_rate, s.num_peers) for s in states if s.is_seeding)
        else:
            observations = (
                (row["upload_rate"], row["peers"]) for row in transfers
                if row["id"] in candidates and row["id"] not in engine.moves and row["seeding"]
            )
        uploading = connected = seeding = False
        for rate, peers in observations:
            seeding = True
            uploading = uploading or rate > 0
            connected = connected or peers > 0
            if uploading and connected:
                break
        return {"uploading": uploading, "connected": connected, "seeding": seeding}

    def status(self, transfers=None):
        candidates = self._candidates
        return manage("seeding.native_state", {
            "state": self.state, "issues": self.issues, "enabled": self.enabled, "auto_activated": self.auto_activated,
            "eligible": len(candidates) if candidates is not None else None,
            "observed": self._upload_activity(transfers),
        })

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
            self.generation += 1
            generation = self.generation
            self.enabled = False
            self.automatic = False
            self.parent_pid = None
            self.issues = []
            self.native_issues.clear()
            self._candidates = None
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
                prepared = prepare(self.store, self.verify, settings, cancelled=cancelled)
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
        wanted = self._candidates if self.enabled else {}
        if wanted is None:
            return
        now = time.monotonic()
        if now < self._reconcile_after:
            return
        self._reconcile_after = now + SEED_RECONCILE_SECONDS
        root = self.config.root
        engine = self.owner.engine
        uploading = engine.uploads - self.verifying_seeds
        statuses = engine.statuses(identity for identity in uploading if identity in wanted and identity not in engine.moves)
        for identity in uploading:
            if identity not in wanted:
                engine.remove(identity)
            elif identity not in engine.moves:
                status = statuses.get(identity)
                if status is None or not status.is_seeding and status.state not in (
                    lt.torrent_status.queued_for_checking,
                    lt.torrent_status.checking_resume_data,
                    lt.torrent_status.checking_files,
                ):
                    self.native_error(identity, "本地文件未通过 BT 分片检查。")
                    engine.remove(identity)
        blocked = set(engine.handles) | self.native_issues.keys()
        available = wanted.keys() - blocked
        available.difference_update(self.owner.transfers.active_ids(available))
        if not available:
            self._restore_pending = False
            return
        plan = manage("seeding.restore", {"available": len(available), "automatic": self.automatic})
        self._restore_pending = plan["pending"]
        if self._restore_pending:
            self._reconcile_after = 0
        # Preserve the verified inventory order. Only the count crosses the JVM pipe.
        candidates = (identity for identity in wanted if identity in available)
        for identity in islice(candidates, plan["count"]):
            entry = wanted[identity]
            metadata = torrent_cache_path(root, entry)
            try:
                validate_daily(metadata.read_bytes(), entry, root)
                engine.add(
                    identity,
                    metadata,
                    resolve_file(root, entry, immutable=True).parent,
                    upload_only=True,
                    magnet=entry.magnet,
                )
            except Exception as exc:
                self.native_error(identity, str(exc))
