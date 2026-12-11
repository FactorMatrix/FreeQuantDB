"""Single-owner runtime for a data root."""

from __future__ import annotations

from functools import lru_cache
import logging
import os
import threading
import time

from fqdb.config import Config, DataRootUnavailable
from fqdb.easytier.hosts import EasyTierHosts
from fqdb.easytier.windows import WindowsPublicEasyTier
from fqdb.publish.publisher import Publisher
from fqdb.schema.base import Dataset
from fqdb.schema.registry import install_defaults
from fqdb.backend.repositories.metadata import Store
from fqdb.backend.spring import manage
from fqdb.util import FQDBError
from .actions import dispatch
from .adapters import UpstreamSources
from .catalogs import Catalogs
from .checks import Checks
from .jobs import Jobs
from .local_data import LocalData
from .peers import PeerSettings
from .seeding import Seeding
from .subscriptions import Subscriptions
from .transfers import Transfers

log = logging.getLogger(__name__)

_OVERVIEW_CHANGES = {
    "aggregate", "catalog_check", "catalog_import", "catalog_refresh", "catalog_scan",
    "check", "download_package", "local_delete", "publish", "repair", "scan", "sdk_download", "sync",
    "task", "task_history_clear", "task_history_remove", "update",
}


@lru_cache(maxsize=128)
def _worker_plan(operation, **facts):
    return manage(operation, facts)


def _python_engine(root, settings, *, overlay_ip=None):
    from fqdb.bt.engine import Engine

    return Engine(root, settings, overlay_ip=overlay_ip)


class Owner:
    """Coordinate the runtime components and the locks shared by SDK and HTTP."""

    def __init__(self, config: Config, *, overlay_ip=None):
        self.config = config.ensure()
        self.overlay_ip = overlay_ip
        self.store = Store(config.root, check_available=self.config.check_available)
        install_defaults(self.store)
        self.lock = threading.RLock()
        self.storage_lock = threading.RLock()
        self._engine = None
        self.gateway_enabled = False
        self.background_active = False
        self.background_explicit = False
        self.background_draining = False
        self.running = True
        self.closing = False
        self.last_error = None
        self.overview = None
        self.thread = threading.Thread(target=self.run, name="fqdb-owner", daemon=True)

        self.peers = PeerSettings(self)
        self.public_easytier = WindowsPublicEasyTier(self.config, supported=overlay_ip is None)
        self.transfers = Transfers(self)
        self.seeding = Seeding(self)
        self.easytier_hosts = EasyTierHosts(self.config, self._easytier_seed_target, supported=overlay_ip is None)
        self.checks = Checks(self.store, self.lock, self.transfers.activate)
        self.publisher = Publisher(self.store, verify_seed=lambda entry: self.seeding.verify(entry))
        self.catalogs = Catalogs(self)
        self.local_data = LocalData(self)
        self.upstream = UpstreamSources(self)
        self.public_jobs = {
            "check": lambda args, progress: self.checks.check(**args, progress=progress),
            "publish": lambda args, progress: self.publish(args, progress),
            "aggregate": lambda args, progress: self.aggregate(args, progress),
            "source_fetch": self.upstream.fetch,
            "scan": lambda args, progress: self.catalogs.scan(**args, progress=progress),
            "catalog_refresh": lambda args, progress: self.catalogs.refresh(args),
        }
        self.internal_jobs = {
            "transfer_prepare": self.transfers.prepare,
        }
        self.jobs = Jobs(self.store, self.execute_job)
        self.subscriptions = Subscriptions(self)
        self.internal_jobs["subscription_check"] = self.subscriptions.check

    @property
    def engine(self):
        """Allocate native networking only for explicitly requested BT work."""
        with self.lock:
            if self._engine is None:
                if not self.running:
                    raise FQDBError("The data worker has stopped")
                native = os.environ.get("FQDB_BT_RUNTIME")
                if native is None:
                    capability = _worker_plan("bt.session.capabilities")
                    native = "java" if capability["peer_classes"] else "python"
                if native == "java":
                    from fqdb.bt.java_engine import JavaEngine

                    self._engine = JavaEngine(self.config.root, self.config.read(), overlay_ip=self.overlay_ip)
                elif native == "python":
                    self._engine = _python_engine(self.config.root, self.config.read(), overlay_ip=self.overlay_ip)
                    self.peers.apply_priority()
                else:
                    raise FQDBError("Invalid FQDB_BT_RUNTIME")
            return self._engine

    def _easytier_seed_target(self):
        with self.lock:
            engine = self._engine
            if (
                self.closing or not self.seeding.enabled or engine is None or not engine.loopback_tcp_port
                or not engine.session.is_listening()
            ):
                return None
            for identity in engine.uploads:
                handle = engine.handles.get(identity)
                if handle is not None and handle.is_valid() and handle.status().is_seeding:
                    return "127.0.0.1", engine.loopback_tcp_port
            return None

    def set_gateway(self, enabled):
        with self.lock:
            self.gateway_enabled = bool(enabled)

    def activate_gateway(self, *, persistent=False):
        if persistent:
            self.activate_background(explicit=True)
            return
        with self.lock:
            self._activation(False)
            self._activate_automatic()

    def activate_background(self, *, explicit=False):
        with self.lock:
            result = self._activation(explicit)
            self._activate_automatic()
            self.background_active = True
            self.background_explicit = result["explicit"]
            return result

    def _activation(self, explicit):
        return manage("worker.activate", {
            "explicit": explicit, "previously_explicit": self.background_explicit, "closing": self.closing,
            "stopping": getattr(self, "lifecycle_stopping", False),
        })

    def _activate_automatic(self):
        self.background_draining = False
        self.seeding.start_auto()
        self.subscriptions.activate_background()

    def release_implicit(self):
        """Retire a default worker when its caller explicitly changes directories."""
        with self.lifecycle_lock:
            with self.lock:
                lifetime = getattr(self, "lifetime", None)
                facts = {
                    "explicit": self.background_explicit,
                    "gateway": self.gateway_enabled or bool(lifetime and lifetime.background),
                    "background": self.background_active,
                    "manual_seed": self.seeding.enabled and not self.seeding.automatic,
                    "requests": self.lifecycle_requests,
                }
                decision = manage("worker.release", facts)
                if decision["status"] == "inspect":
                    decision = manage("worker.release", facts | {"work": self._active_operations()})
                if decision["status"] == "kept":
                    return decision
                if decision["status"] == "draining":
                    self.background_draining = True
                    return decision
                self.lifecycle_stopping = True
            self.shutdown()
        return decision

    def has_work(self):
        with self.lock:
            plan = _worker_plan(
                "worker.activity", draining=self.background_draining, background=self.background_active,
            )
            return plan["keep"] or self._work_present(plan["checks"])

    def _active_operations(self):
        return self._work_present(_worker_plan("worker.activity", draining=True, background=False)["checks"])

    def _work_present(self, checks):
        observe = {
            "seed_verification": lambda: bool(self.seeding.verifying_seeds),
            "manual_seed": lambda: self.seeding.enabled and not self.seeding.automatic,
            "seeding": self.seeding.has_work,
            "easytier": self.easytier_hosts.has_work,
            "transfers": self.transfers.has_work,
            "jobs": self.jobs.has_work,
            "manual_jobs": lambda: self.jobs.has_work(exclude=("subscription_check",)),
            "subscriptions": self.subscriptions.has_work,
        }
        return any(observe[name]() for name in checks)

    def start(self):
        self.thread.start()
        self.public_easytier.restore()

    def close(self):
        with self.lock:
            self.closing = True
            self.seeding.deactivate()
        self.public_easytier.close()
        self.easytier_hosts.close()
        # Active publication jobs still need native alerts while draining.
        self.jobs.close()
        self.peers.close()
        self.running = False
        if self.thread.is_alive():
            self.thread.join(timeout=30)
        with self.lock:
            if self._engine is not None:
                self._engine.close()

    def run(self):
        while self.running:
            try:
                self.config.check_available()
                self.seeding.refresh_candidates()
                with self.lock:
                    self.tick()
            except DataRootUnavailable as exc:
                self.last_error = str(exc)
                self.running = False
                if handler := getattr(self, "storage_unavailable", None):
                    handler(exc)
                log.error("%s", exc)
                return
            except Exception as exc:
                self.last_error = str(exc)
                log.exception("Service tick failed")
            time.sleep(0.1)

    def tick(self):
        if self._engine is not None:
            self._engine.poll()
        plan = _worker_plan(
            "worker.tick", closing=self.closing, stopping=getattr(self, "lifecycle_stopping", False),
            native=self._engine is not None, gateway=self.gateway_enabled,
            manual_seed=self.seeding.enabled and not self.seeding.automatic,
        )
        if not plan["schedule"]:
            return
        self.subscriptions.schedule(manual_provider=plan["manual_provider"])
        if not (plan["transfer"] or self._engine is not None or self._work_present(plan["checks"])):
            return
        self.transfers.tick(self.config.read())
        self.seeding.reconcile()

    def register(self, args):
        schema = Dataset(**args)
        self.store.register(schema)
        return schema.to_dict()

    def publish(self, args, progress=None):
        with self.storage_lock:
            result = self.publisher.publish(**args, progress=progress)
        with self.lock:
            for entry in result["entries"]:
                self.seeding.storage_changed(entry["info_hash"])
        return result

    def aggregate(self, args, progress=None):
        with self.storage_lock:
            result = self.publisher.aggregate(**args, progress=progress)
        with self.lock:
            for entry in result["entries"]:
                self.seeding.storage_changed(entry["info_hash"])
        return result

    def describe_package(self, args):
        from fqdb.publish.describe import describe_public_package

        with self.storage_lock:
            return describe_public_package(self.store, **args)

    def dispatch(self, action, args):
        self.config.check_available()
        result = dispatch(self, action, args)
        if action in _OVERVIEW_CHANGES:
            self.invalidate_overview()
        return result

    def execute_job(self, kind, args, progress):
        self.config.check_available()
        handler = self.public_jobs.get(kind) or self.internal_jobs.get(kind)
        if handler is None:
            raise FQDBError("Unsupported job kind")
        result = handler(args, progress)
        if kind in _OVERVIEW_CHANGES:
            self.invalidate_overview()
        return result

    def invalidate_overview(self):
        if self.overview is not None:
            self.overview.invalidate()

    def submit_job(self, kind, args=None):
        if kind not in self.public_jobs:
            raise FQDBError("Unsupported service job kind")
        return self.jobs.submit(kind, args or {})

    def cancel_job(self, identity):
        self.jobs.set(identity, status="cancelled")
        return self.jobs.get(identity)

    def management_status(self):
        with self.lock:
            return {
                "nodes": self.peers.nodes(),
                "priority": self.peers.priority_status(),
                "adapters": self.upstream.source_list(),
                "catalog_checks": self.config.read()["source_checks"],
                "jobs": self.jobs.list(),
            }

    def transfer_status(self):
        with self.lock:
            result = []
            for identity, state in self._engine.statuses().items() if self._engine is not None else []:
                result.append(
                    {
                        "id": identity,
                        "seeding": state.is_seeding,
                        "progress": float(state.progress),
                        "peers": state.num_peers,
                        "upload_rate": state.upload_rate,
                        "download_rate": state.download_rate,
                        "uploaded": max(state.all_time_upload, state.total_payload_upload),
                    }
                )
            return result

    def status(self):
        with self.lock:
            transfers = self.transfer_status()
            provision = self.seeding.status(transfers)
            return {
                "data_dir": str(self.config.root),
                "background_active": self.background_active,
                "background_explicit": self.background_explicit,
                "background_draining": self.background_draining,
                "provider": self.seeding.enabled,
                "provider_parent_pid": self.seeding.parent_pid,
                "provider_issues": self.seeding.issues,
                "provision": provision,
                "listen_port": self._engine.session.listen_port()
                if self._engine is not None and self._engine.session is not None
                else None,
                "transfers": transfers,
                "settings": self.config.read(),
                **self.upload_policy_status(),
                "last_error": self.last_error,
                "datasets": self.store.datasets(),
                "tasks": self.transfers.task_states(self.store.tasks()),
                "subscriptions": self.store.subscriptions(),
                "management": self.management_status(),
                "local": [e.to_dict() for e, _ in self.store.active()],
                "published": [e.to_dict() for e in self.store.entries()],
            }

    def upload_policy_status(self):
        with self.lock:
            return self.peers.upload_policy_status()
