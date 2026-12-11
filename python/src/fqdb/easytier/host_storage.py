"""Private files used by an EasyTier host and its native process."""

from hashlib import sha256
import json
import os
from pathlib import Path
import re

from fqdb.backend.spring import wait_native_job
from fqdb.layout import runtime_path
from fqdb.util import FQDBError


def host_directory_path(config, identity, *, kind="hosts"):
    if (
        kind not in ("hosts", "connections") or not isinstance(identity, str)
        or not re.fullmatch(r"legacy|[0-9a-f]{32}", identity)
    ):
        raise FQDBError("无效的组网凭据目录标识。")
    config.check_available()
    if os.name != "nt":
        return runtime_path(config.root, "state") / f"easytier-{kind}" / identity
    local = Path(os.environ.get("LOCALAPPDATA", Path.home() / "AppData/Local"))
    marker = config.root / ".state/root-id.json"
    token = json.loads(marker.read_text(encoding="utf-8"))
    root_key = sha256(f"{token}\0{os.path.normcase(str(config.root))}".encode("utf-8")).hexdigest()
    return local / "FQDB" / f"easytier-{kind}" / root_key / identity


def secure_host_directory(config, identity, *, kind="hosts"):
    with config.pin():
        path = host_directory_path(config, identity, kind=kind)
        wait_native_job("easytier.private_directory", {"path": str(path)})
        config.check_available()
        return path
