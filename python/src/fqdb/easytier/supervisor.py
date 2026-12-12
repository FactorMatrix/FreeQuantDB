"""CLI adapter for the Java-owned isolated Linux instance."""

from pathlib import Path
import signal
import sys
import time

from fqdb.backend.spring import manage
from fqdb.util import FQDBError


def run(path, worker_user=None):
    def stop(*_):
        raise KeyboardInterrupt

    previous = signal.signal(signal.SIGTERM, stop)
    instance = None
    try:
        instance = manage("easytier.instance_start", {
            "path": str(Path(path).absolute()), "user": worker_user, "interpreter": sys.executable,
        })
        while True:
            reply = manage("easytier.instance_poll", {"id": instance})
            for event in reply["events"]:
                print(event, flush=True)
            if reply.get("error"):
                raise FQDBError(reply["error"])
            if reply["done"]:
                return
            time.sleep(0.5)
    finally:
        try:
            if instance is not None:
                manage("easytier.instance_close", {"id": instance})
        finally:
            signal.signal(signal.SIGTERM, previous)
