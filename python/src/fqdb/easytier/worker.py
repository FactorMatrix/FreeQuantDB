"""Single unprivileged FQDB owner for a supervised EasyTier instance."""

import json
import os
from pathlib import Path
import select
import signal
import sys

from filelock import FileLock

from fqdb.config import Config
from fqdb.layout import runtime_path
from fqdb.backend.services.core import Owner
from fqdb.util import FQDBError


def initialize(instance):
    """Refuse existing data roots. Only a private EasyTier workspace may be reused."""
    if sys.platform != "linux":
        raise FQDBError("The isolated EasyTier instance requires Linux")
    instance = Path(instance).resolve()
    instance.mkdir(mode=0o700, parents=True, exist_ok=True)
    if instance.stat().st_uid != os.geteuid() or instance.stat().st_mode & 0o077:
        raise FQDBError("EasyTier requires a private instance directory owned by the BT user (0700)")
    marker = instance / ".fqdb-easytier"
    if marker.is_symlink() or (instance / "data-root").is_symlink():
        raise FQDBError("EasyTier instance data must stay inside its private directory")
    if not marker.is_file():
        if any(instance.iterdir()):
            raise FQDBError("Use an empty directory for this EasyTier instance")
        with marker.open("x") as f:
            f.write("1\n")
    if marker.read_text() != "1\n":
        raise FQDBError("Invalid EasyTier instance owner or marker")
    return instance


def run(options, ready_fd):
    directory = initialize(options["instance_dir"])
    os.environ.update(
        FQDB_USER_CONFIG=str(directory / "selection.json"), FQDB_DATA_DIR=str(directory / "data-root")
    )
    cfg = Config(directory / "data-root").ensure()
    with cfg.pin(), FileLock(runtime_path(cfg.root, "state") / "service.lock", timeout=0):
        owner = Owner(cfg, overlay_ip=options["virtual_ip"])
        try:
            ip, port = owner.engine.overlay_endpoint
            discovered = Path(options["discovered_peers"]) if "discovered_peers" in options else None
            if discovered is not None:
                # Keep the bound socket across the public TUN handover. The
                # supervisor verifies that the same listener still owns the port.
                owner.engine.session.apply_settings({"enable_ip_notifier": False})
            with os.fdopen(ready_fd, "w") as ready:
                print(json.dumps({"ip": ip, "port": port, "listener_pid": owner.engine.listener_pid}), file=ready)
            # The parent opens the firewall and authorizes only this peer before acknowledging.
            line = sys.stdin.readline()
            if not line:
                return
            peer = json.loads(line)
            for node in owner.peers.nodes():
                owner.peers.remove(node["ip"], node["port"])
            if peer:
                owner.peers.add(peer["ip"], peer["port"])
            peers_seen = set()
            if options.get("catalog"):
                owner.catalogs.import_local(options["catalog"])
            owner.start()
            owner.seeding.start({})
            # A fresh receiver has no seed candidates until the transfer installs its first package.
            owner.seeding.start_auto()
            package = options.get("package")
            ids = owner.catalogs.download_package(package)["task_ids"] if package else []
            reported = set()
            while not select.select([sys.stdin], [], [], 0.5)[0]:
                if not owner.running or owner.engine.overlay_endpoint != (ip, port):
                    raise FQDBError("EasyTier BT worker lost its listener or storage")
                if discovered is not None:
                    try:
                        endpoints = {tuple(endpoint) for endpoint in json.loads(discovered.read_bytes())}
                    except FileNotFoundError:
                        endpoints = set()
                    for address, peer_port in peers_seen - endpoints:
                        owner.peers.remove(address, peer_port)
                    for address, peer_port in endpoints - peers_seen:
                        owner.peers.add(address, peer_port)
                    peers_seen = endpoints
                for identity in set(ids) - reported:
                    task = owner.store.task(identity)
                    if task["status"] in {"complete", "failed", "paused", "cancelled"}:
                        print(
                            json.dumps(
                                {
                                    "info_hash": identity,
                                    "status": task["status"],
                                    "reason": task["reason"],
                                    "metrics": task["metrics"],
                                }
                            ),
                            flush=True,
                        )
                        if task["status"] != "complete":
                            raise FQDBError("EasyTier download did not complete")
                        reported.add(identity)
        finally:
            owner.close()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    run(json.loads(sys.argv[1]), int(sys.argv[2]))
