"""Unprivileged process and stdio bridge for the isolated Spring BT worker."""

from __future__ import annotations

from pathlib import Path
from queue import Empty, Queue
from threading import Thread
import json
import os
import signal
import sys
import threading

from filelock import FileLock

from fqdb.backend.services.core import Owner
from fqdb.backend.spring import core, manage, wait_native_job
from fqdb.config import Config
from fqdb.layout import runtime_path
from fqdb.util import FQDBError


def initialize(instance):
    return Path(manage("easytier.instance_init", {"directory": str(Path(instance).absolute())}))


def _commands(queue):
    try:
        for message in sys.stdin:
            queue.put(message)
    finally:
        queue.put(None)


def _pipe(owner, options):
    actions = {
        "peers": lambda _: owner.peers.nodes(),
        "set_peers": owner.peers.save_nodes,
        "import": owner.catalogs.import_local,
        "start": lambda _: owner.start(),
        "seed": owner.seeding.start,
        "auto_seed": lambda _: owner.seeding.start_auto(),
        "download": owner.catalogs.download_package,
    }
    callback = core.register_job_callback(lambda request: actions[request["action"]](request["value"]))
    session = {"session": owner.engine._id}
    try:
        ready = manage("easytier.worker_attach", session | {
            "callback": callback, "root": str(owner.config.root), "options": options,
        })
        print(json.dumps(ready), flush=True)
        if not (line := sys.stdin.readline()):
            return
        wait_native_job("easytier.worker_enable", session | {"peer": json.loads(line)})
        commands = Queue(maxsize=128)
        Thread(target=_commands, args=(commands,), daemon=True, name="fqdb-overlay-control").start()
        while True:
            try:
                line = commands.get(timeout=0.5)
                if line is None:
                    return
            except Empty:
                line = None
            poll = wait_native_job if line is not None else manage
            reply = poll("easytier.worker_step", session | {
                "running": owner.running, "command": json.loads(line) if line is not None else None,
            })
            for event in reply["events"]:
                print(json.dumps(event), flush=True)
            if reply.get("error"):
                raise FQDBError(reply["error"])
    finally:
        core.unregister_job_callback(callback)
        manage("easytier.worker_close", session)


def run(options):
    directory = initialize(options["instance_dir"])
    os.environ.update(FQDB_USER_CONFIG=str(directory / "selection.json"), FQDB_DATA_DIR=str(directory / "data-root"))
    cfg = Config(directory / "data-root").ensure()
    with cfg.pin(), FileLock(runtime_path(cfg.root, "state") / "service.lock", timeout=0):
        owner = Owner(cfg, overlay_ip=options["virtual_ip"])
        try:
            _pipe(owner, options)
        finally:
            owner.close()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    run(json.loads(sys.argv[1]))
