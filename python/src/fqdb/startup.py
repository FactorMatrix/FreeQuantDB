"""Activate the selected data root from Python and the command line."""

import logging
import os
from pathlib import Path
import sys

from filelock import FileLock

from .config import Config, DataRootUnavailable, user_config_path
from .layout import runtime_path
from .service.client import Client

log = logging.getLogger(__name__)


def autostart_enabled():
    return os.getenv("FQDB_AUTOSTART") != "0"


def _module_entrypoint():
    if sys.argv and sys.argv[0] == "-m":
        original = sys.orig_argv
        return any(
            flag == "-m" and module in {"fqdb", "fqdb.__main__", "fqdb.service.daemon"}
            for flag, module in zip(original, original[1:])
        )
    return False


def _release(previous):
    try:
        if not (runtime_path(previous, "state") / "service.json").is_file():
            return None
        result = Client(previous).release_implicit()
    except DataRootUnavailable as exc:
        result = {"status": "unavailable", "reason": str(exc)}
    if result["status"] in {"kept", "draining", "unavailable"}:
        log.warning(
            "Previous FQDB background at %s: %s (%s)", previous, result["status"], result.get("reason")
        )
    return {"data_dir": str(previous), **result}


def select_client(root=None, *, persist=False, activate=False, opens_service=False):
    """Serialize root selection and background activation across entry points."""
    selection = user_config_path()
    selection.parent.mkdir(parents=True, exist_ok=True)
    with FileLock(selection.with_name(selection.name + ".selection.lock"), timeout=90):
        config = Config(root, _startup={"persist": persist, "activate": activate, "opens_service": opens_service})
        client = Client(config)
        outgoing = []
        for step in config._startup:
            action = step["action"]
            if action == "remember":
                config.remember()
            elif action == "ensure":
                client.ensure()
            elif action == "release":
                if result := _release(Path(step["root"])):
                    outgoing.append(result)
            elif action == "activate":
                client.activate(explicit=step["explicit"])
            elif action == "save":
                config.remember(select=True)
        config._select_process()
        return client, outgoing


def start_on_import():
    if autostart_enabled() and not getattr(sys, "_fqdb_console_import", False) and not _module_entrypoint():
        select_client(activate=True)
