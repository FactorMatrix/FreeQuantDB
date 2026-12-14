"""Data-root worker for local Gateway leases and persistent container deployments."""

from __future__ import annotations

import argparse
import logging
import os
import secrets
import signal
import threading
import time

from filelock import FileLock, Timeout

from fqdb.config import Config, DataRootUnavailable
from fqdb.layout import runtime_path
from fqdb.util import atomic_json
from fqdb.backend.controllers.native import WorkerPorts
from fqdb.backend.dashboard import Dashboard
from fqdb.backend.spring import core, manage
from fqdb.frontend import STATIC_DIR
from fqdb.backend.services.core import Owner
from fqdb.backend.services.lifetime import Lifetime



def process_alive(pid):
    return manage("worker.alive", {"pid": pid})


def _check_bt_port(port):
    try:
        manage("worker.bind_bt", {"port": port})
    except ValueError as exc:
        raise SystemExit(str(exc)) from None


def serve(root=None, port=0, *, container=False):
    bt_port = None
    if container:
        try:
            ports = manage("worker.container_ports", {"web": os.environ.get("FQDB_WEB_PORT"), "bt": os.environ.get("FQDB_BT_PORT")})
        except ValueError as exc:
            raise SystemExit(str(exc)) from None
        port, bt_port = ports["web"], ports["bt"]
    config = Config(root).ensure()
    with config.pin():
        _serve(config, port, bt_port=bt_port)


def _serve(config, port, *, bt_port=None):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    def storage_unavailable(error):
        # A detached/replaced mount invalidates every absolute runtime path.
        # Skip ordinary shutdown, which persists resume data to that path.
        logging.error("%s", error)
        try:
            core.abort()
        finally:
            os._exit(1)

    config.check_available()
    lock = FileLock(runtime_path(config.root, "state") / "service.lock")
    try:
        lock.acquire(timeout=0)
    except Timeout:
        raise SystemExit("A worker already owns this data directory; use fqdb status/gateway")
    owner = callback = overview = None
    stopping = threading.Event()
    signals = {}
    endpoint_path = runtime_path(config.root, "state") / "service.json"
    try:
        container = bt_port is not None
        host = "0.0.0.0" if container else "127.0.0.1"
        if container:
            settings = config.read()
            if settings["auto_seed"]:
                _check_bt_port(bt_port)
            listen = f"{host}:{bt_port}"
            if settings["listen"] != listen:
                config.update(listen=listen)
            config.remember()
        owner = Owner(config)
        owner.storage_unavailable = storage_unavailable
        owner.lifetime = Lifetime(owner, resident=container)
        owner.lifecycle_requests = 0
        owner.lifecycle_lock = threading.RLock()
        owner.lifecycle_stopping = False
        token = secrets.token_urlsafe(32)
        dashboard = Dashboard(owner, background_overview=True)
        owner.overview = overview = dashboard.overview
        ports = WorkerPorts(owner, dashboard, container)
        owner.lifecycle_exiting = stopping.is_set

        def shutdown():
            owner.lifecycle_stopping = True
            owner.lifetime.close_all()
            stopping.set()

        owner.shutdown = shutdown
        if threading.current_thread() is threading.main_thread():
            for signum in (signal.SIGINT, signal.SIGTERM):
                signals[signum] = signal.getsignal(signum)
                signal.signal(signum, lambda sig, frame: stopping.set())
        port = core.listen(ports, {
            "port": port, "token": token, "container": container, "assets": str(STATIC_DIR),
            "dataDir": str(owner.config.root),
            "seedPeers": sorted(ports.seed_admin.peers) if ports.seed_admin else [],
        })
        url = f"http://127.0.0.1:{port}"
        owner.start()
        if container:
            owner.activate_background(explicit=True)
            if owner.seeding.enabled:
                session = owner.engine.session
                if not session.is_listening() or session.listen_port() != bt_port:
                    raise SystemExit(f"Could not bind BT listen port {bt_port}")
        config.check_available()
        atomic_json(endpoint_path, {"url": url, "token": token, "pid": os.getpid()})
        endpoint_path.chmod(0o600)

        def observe(request):
            action = request["action"]
            if action == "observe":
                with owner.lock:
                    parent_pid = owner.seeding.parent_pid
                return {"parent_pid": parent_pid, "busy": owner.lifetime.has_gateway() or owner.has_work()}
            if action == "stop_provider":
                with owner.lock:
                    if owner.seeding.parent_pid == request["value"]:
                        owner.dispatch("provider_stop", {"parent_pid": request["value"]})
            elif action == "stop_if_idle":
                with owner.lifecycle_lock:
                    if owner.lifecycle_requests or owner.has_work() or owner.lifetime.has_gateway():
                        return False
                    owner.shutdown()
                    return True
            elif action == "storage_unavailable":
                storage_unavailable(request["value"])
            elif action == "shutdown":
                logging.error("Worker lifecycle check failed: %s", request["value"])
                owner.shutdown()

        callback = core.register_job_callback(observe)
        monitor_args = {"callback": callback, "root": str(config.root)}
        channel = core.warm()
        manage("worker.monitor_start", monitor_args)
        print(f"FreeQuantDB worker: {url} | data: {config.root}", flush=True)
        while not stopping.wait(0.5):
            if channel.closed or channel.process.poll() is not None:
                config.check_available()
                channel = core.warm()
                owner.restart_tick()
                manage("worker.monitor_start", monitor_args)
        owner.lifecycle_stopping = True
        endpoint_path.unlink(missing_ok=True)
        # Finish HTTP responses (including a shutdown acknowledgement) before closing native handles.
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            with owner.lifecycle_lock:
                if not owner.lifecycle_requests:
                    break
            time.sleep(0.02)
    finally:
        if owner is not None:
            owner.lifecycle_stopping = True
        endpoint_path.unlink(missing_ok=True)
        core.stop_http()
        if callback is not None:
            try:
                manage("worker.monitor_close", {"callback": callback})
            finally:
                core.unregister_job_callback(callback)
        if overview is not None:
            overview.close()
        try:
            config.check_available()
            if owner:
                owner.close()
        except DataRootUnavailable as exc:
            storage_unavailable(exc)
        finally:
            for signum, previous in signals.items():
                signal.signal(signum, previous)
            try:
                config.check_available()
            except DataRootUnavailable as exc:
                storage_unavailable(exc)
            try:
                endpoint_path.unlink(missing_ok=True)
            finally:
                try:
                    core.close()
                finally:
                    lock.release()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--port", type=int, default=0)
    mode.add_argument(
        "--container", action="store_true", help="Run a persistent container gateway and BT worker"
    )
    args = parser.parse_args()
    serve(args.data_dir, args.port, container=args.container)
