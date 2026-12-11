"""Data-root worker for local Gateway leases and persistent container deployments."""

from __future__ import annotations

import argparse
import logging
import os
from pathlib import Path
import secrets
import signal
import socket
import sys
import threading
import time

from filelock import FileLock, Timeout

from fqdb.config import Config, DataRootUnavailable
from fqdb.layout import runtime_path
from fqdb.util import atomic_json
from fqdb.backend.controllers.native import WorkerPorts
from fqdb.backend.dashboard import Dashboard
from fqdb.backend.spring import core
from fqdb.frontend import STATIC_DIR
from fqdb.backend.services.core import Owner
from fqdb.backend.services.lifetime import Lifetime


IDLE_SECONDS = 3.0
STARTUP_SECONDS = 5.0


def process_alive(pid):
    """A manually running provider ends with its controlling Python process."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    if sys.platform.startswith("linux"):
        try:
            # kill(pid, 0) also succeeds for a dead process awaiting its parent.
            state = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
            return state != "Z"
        except FileNotFoundError:
            return False
        except (OSError, IndexError):
            pass
    return True


def _container_port(name, default):
    try:
        value = int(os.environ.get(name, default))
    except ValueError:
        value = 0
    if not 1 <= value <= 65535:
        raise SystemExit(f"{name} must be an integer from 1 to 65535")
    return value


def _check_bt_port(port):
    # libtorrent may fall back to another port if only one transport can bind.
    for protocol in (socket.SOCK_STREAM, socket.SOCK_DGRAM):
        with socket.socket(socket.AF_INET, protocol) as probe:
            if protocol == socket.SOCK_STREAM:
                probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                probe.bind(("0.0.0.0", port))
            except OSError as exc:
                raise SystemExit(f"Could not bind BT {protocol.name} port {port}: {exc}") from exc


def serve(root=None, port=0, *, container=False):
    bt_port = None
    if container:
        port = _container_port("FQDB_WEB_PORT", 8787)
        bt_port = _container_port("FQDB_BT_PORT", 46881)
        if port == bt_port:
            raise SystemExit("FQDB_WEB_PORT and FQDB_BT_PORT must be different")
    config = Config(root).ensure()
    with config.pin():
        _serve(config, port, bt_port=bt_port)


def _serve(config, port, *, bt_port=None):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    def storage_unavailable(error):
        # A detached/replaced mount invalidates every absolute runtime path.
        # Skip ordinary shutdown, which persists resume data to that path.
        logging.error("%s", error)
        os._exit(1)

    config.check_available()
    lock = FileLock(runtime_path(config.root, "state") / "service.lock")
    try:
        lock.acquire(timeout=0)
    except Timeout:
        raise SystemExit("A worker already owns this data directory; use fqdb status/gateway")
    owner = monitor = overview = None
    stopping = threading.Event()
    signals = {}
    stop_monitor = threading.Event()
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

        def supervise():
            idle_since = time.monotonic()
            startup_until = idle_since + STARTUP_SECONDS
            while not stop_monitor.wait(0.2):
                try:
                    config.check_available()
                    core.warm()
                    with owner.lock:
                        parent_pid = owner.seeding.parent_pid
                        if parent_pid is not None and not process_alive(parent_pid):
                            # A foreground provider exit does not set the
                            # user's persistent Gateway pause preference.
                            owner.dispatch("provider_stop", {"parent_pid": parent_pid})
                    # Lease expiry changes runtime gateway authorization before
                    # considering work. Polls alone never keep a worker alive.
                    gateway = owner.lifetime.has_gateway()
                    busy = gateway or owner.has_work()
                    if busy:
                        idle_since = time.monotonic()
                    elif time.monotonic() >= max(startup_until, idle_since + IDLE_SECONDS):
                        with owner.lifecycle_lock:
                            if owner.lifecycle_requests:
                                continue
                            if owner.has_work() or owner.lifetime.has_gateway():
                                idle_since = time.monotonic()
                                continue
                            owner.lifecycle_stopping = True
                            owner.shutdown()
                            return
                except DataRootUnavailable as exc:
                    storage_unavailable(exc)
                except Exception:
                    logging.exception("Worker lifecycle check failed")
                    owner.shutdown()
                    return

        monitor = threading.Thread(target=supervise, name="fqdb-lifecycle", daemon=True)
        monitor.start()
        print(f"FreeQuantDB worker: {url} | data: {config.root}", flush=True)
        stopping.wait()
        owner.lifecycle_stopping = True
        # Finish HTTP responses (including a shutdown acknowledgement) before closing native handles.
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            with owner.lifecycle_lock:
                if not owner.lifecycle_requests:
                    break
            time.sleep(0.02)
    finally:
        stop_monitor.set()
        if monitor:
            monitor.join(timeout=2)
        if overview is not None:
            overview.close()
        try:
            config.check_available()
            if owner:
                owner.close()
        except DataRootUnavailable as exc:
            storage_unavailable(exc)
        finally:
            core.close()
            for signum, previous in signals.items():
                signal.signal(signum, previous)
            try:
                config.check_available()
            except DataRootUnavailable as exc:
                storage_unavailable(exc)
            endpoint_path.unlink(missing_ok=True)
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
