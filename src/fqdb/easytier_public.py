"""Validate and cache the public EasyTier bootstrap list from the default catalog."""

import os
from pathlib import Path
import re
import stat
import sys
import time

from filelock import FileLock

from .catalog.magnet import MagnetCatalog, _request_failed, default_catalog_source
from .catalog.magnet_manifest import json_object
from .catalog.remote import MAX_CATALOG, source_root
from .layout import runtime_path
from .util import FQDBError, atomic_json


_CACHE_NAME = "easytier-public.json"
_SOURCE_NAME = "easytier.json"
_ENDPOINT = re.compile(r"(tcp|udp|wss)://([A-Za-z0-9.-]+)(?::([0-9]{1,5}))?")
_ENDPOINT_ERROR = "组网入口支持 TCP、UDP 和 WSS。端口范围为 1–65535，WSS 可省略端口。"


def validate_bootstrap(endpoints, *, allow_empty=False):
    if not isinstance(endpoints, list) or (not endpoints and not allow_empty):
        raise FQDBError("至少需要一个组网入口。")
    unique = {}
    for endpoint in endpoints:
        match = _ENDPOINT.fullmatch(endpoint) if isinstance(endpoint, str) else None
        if match is None:
            raise FQDBError(_ENDPOINT_ERROR)
        scheme, host, port = match.groups()
        number = int(port) if port is not None else (443 if scheme == "wss" else 0)
        if not 1 <= number <= 65535:
            raise FQDBError(_ENDPOINT_ERROR)
        unique.setdefault((scheme, host.lower(), number), endpoint)
    return list(unique.values())


def _public_config(payload):
    document = json_object(payload)
    if (
        document.keys() - {"network_name"} != {"schema_version", "bootstrap"}
        or type(document["schema_version"]) is not int
        or document["schema_version"] != 1
    ):
        raise FQDBError("公共组网配置字段有误。仅接受版本、入口列表和可选的公开网络名。")
    if "network_name" in document:
        name = document["network_name"]
        if not (isinstance(name, str) and name.strip() and name.isprintable()):
            raise FQDBError("公开网络名必须是单行文本。")
    return document | {"bootstrap": validate_bootstrap(document["bootstrap"], allow_empty=True)}


def read_public_cache(directory):
    """Read the cache beside a profile. Missing or unreadable caches are unavailable."""
    path = Path(directory) / _CACHE_NAME
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_CATALOG:
                return None
            payload = stream.read(MAX_CATALOG + 1)
        return _public_config(payload) if len(payload) <= MAX_CATALOG else None
    except (OSError, ValueError):
        return None


def _fetch_public_config(source):
    for attempt in range(3):
        try:
            config, _ = MagnetCatalog._read_remote(source, lambda fetch: _public_config(fetch(_SOURCE_NAME)))
            return config
        except FQDBError as error:
            if attempt == 2 or not _request_failed(error):
                raise
            time.sleep(0.5)


def refresh_public_config(config, args):
    if args:
        raise FQDBError("刷新公共组网配置无需提交参数。")
    if sys.platform != "linux":
        raise FQDBError("EasyTier 隔离实例需要 Linux。")
    with config.pin():
        path = runtime_path(config.root, "config").with_name(_CACHE_NAME)
        if path.parent.is_symlink():
            raise FQDBError("组网配置目录必须位于当前数据根目录。")
        with FileLock(path.with_suffix(".lock"), timeout=60):
            source = source_root(default_catalog_source())
            result = _fetch_public_config(source)
            config.check_available()
            atomic_json(path, result)
    return {"public_config": result}
