"""Private files used by an EasyTier host and its native process."""

import os
from pathlib import Path

from fqdb.backend.spring import manage, wait_native_job


def host_directory_path(config, identity, *, kind="hosts"):
    config.check_available()
    return Path(manage("easytier.private_path", {
        "id": identity, "kind": kind, "root": str(config.root),
        "appdata": os.environ.get("LOCALAPPDATA", str(Path.home() / "AppData/Local")),
    }))


def secure_host_directory(config, identity, *, kind="hosts"):
    with config.pin():
        path = host_directory_path(config, identity, kind=kind)
        wait_native_job("easytier.private_directory", {"path": str(path)})
        config.check_available()
        return path
