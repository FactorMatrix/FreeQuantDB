"""Choose a data root and hand the browser to its separate local worker."""

import logging
from os import sep
from pathlib import Path
from urllib.parse import urlencode, urlsplit

from filelock import FileLock

from fqdb.config import Config, user_config_path
from fqdb.service.client import Client
from fqdb.backend.spring import manage
from fqdb.util import FQDBError


log = logging.getLogger(__name__)


def _absolute(value):
    if not isinstance(value, str) or not value or not value.isprintable():
        raise FQDBError("请填写本机文件夹的绝对路径。")
    path = Path(value).expanduser()
    if not path.is_absolute():
        raise FQDBError("请填写本机文件夹的绝对路径。")
    return path


def list_directory(root, value):
    path = _absolute(value).resolve(strict=True)
    data = root / "data"
    inside_data = path.is_relative_to(data)
    directories, files = [], []
    for entry in path.iterdir():
        if entry.name.startswith(".") or not entry.name.isprintable():
            continue
        if entry.is_dir():
            directories.append(entry.name)
        elif inside_data and entry.is_file():
            files.append(entry.name)
    return {
        "path": str(path),
        "parent": str(path.parent) if path != path.parent else None,
        "separator": sep,
        "directories": sorted(directories, key=str.casefold),
        "files": sorted(files, key=str.casefold),
    }


def _prepare_root(source, path):
    config = Config(path)
    target = config.root
    plan = manage("gateway.switch_root", {
        "same": target == source, "nested": target.is_relative_to(source) or source.is_relative_to(target),
    })
    if plan == "current":
        return None
    client = Client(target)
    if client.config.root != target:
        raise FQDBError("所选路径在准备过程中已变更。")
    client.config.remember()
    return client


def switch_directory(owner, value):
    path = _absolute(value)
    source = owner.config
    selection = user_config_path()
    selection.parent.mkdir(parents=True, exist_ok=True)
    with FileLock(selection.with_name(selection.name + ".selection.lock"), timeout=90):
        source.check_available()
        client = _prepare_root(source.root, path)
        if client is None:
            source.remember(select=True)
            return {"url": None, "data_dir": str(source.root)}

        endpoint, session = client.open_gateway()
        new_background = False
        session_id = session["session_id"]
        try:
            url = urlsplit(endpoint["url"])
            if url.scheme != "http" or url.hostname != "127.0.0.1" or url.username or not url.port:
                raise FQDBError("无法确认新工作台的本机地址。")
            if owner.lifetime.background and not session.get("background", False):
                client.start_gateway()
                new_background = True
            source.check_available()
            client.config.remember(select=True)
        except Exception:
            cleanup = [("gateway_close", {"session_id": session_id})]
            if new_background:
                cleanup.append(("gateway_background_stop", {}))
            for action, args in cleanup:
                try:
                    client.call(action, args)
                except Exception:
                    log.exception(
                        "Could not release workbench access for an unsuccessful directory selection"
                    )
            raise

        return {
            "url": f"http://127.0.0.1:{url.port}/?" + urlencode({"session": session_id}),
            "data_dir": str(client.config.root),
        }
