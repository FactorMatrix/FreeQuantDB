"""Validate and cache the public EasyTier configuration from the default catalog."""

import os
from pathlib import Path
import stat
import sys
import time

from filelock import FileLock

from fqdb.catalog.magnet import MagnetCatalog, _encode, _request_failed, default_catalog_source
from fqdb.catalog.magnet_manifest import json_object
from fqdb.catalog.remote import MAX_CATALOG, source_root
from fqdb.layout import runtime_path
from fqdb.backend.spring import manage
from fqdb.util import FQDBError, atomic_json


_CACHE_NAME = "easytier-public.json"
_SOURCE_NAME = "easytier.json"


def validate_bootstrap(endpoints, *, allow_empty=False):
    return manage("network.bootstrap", {"endpoints": endpoints, "allowEmpty": allow_empty})


def _public_config(payload):
    return manage("network.public_config", {"config": json_object(payload)})


def public_summary(config):
    return manage("network.public_summary", {"config": config})


def read_public_cache(directory):
    """Read the cache beside a profile. Missing or unreadable caches are unavailable."""
    directory = Path(directory)
    catalog = directory.parent / "catalog" / _SOURCE_NAME if directory.name == ".state" else None
    path = catalog if catalog is not None and catalog.exists() else directory / _CACHE_NAME
    try:
        before = path.lstat()
        if not stat.S_ISREG(before.st_mode) or getattr(before, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            return None
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
        fd = os.open(path, flags)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or not os.path.samestat(before, info) or info.st_size > MAX_CATALOG:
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
    if sys.platform not in ("linux", "win32"):
        raise FQDBError("EasyTier 组网管理需要 Linux 或 Windows。")
    with config.pin():
        path = runtime_path(config.root, "config").with_name(_CACHE_NAME)
        directory = path.parent.lstat()
        if (
            not stat.S_ISDIR(directory.st_mode)
            or getattr(directory, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
        ):
            raise FQDBError("组网配置目录必须位于当前数据根目录。")
        with FileLock(path.with_suffix(".lock"), timeout=60):
            source = source_root(default_catalog_source())
            result = _fetch_public_config(source)
            config.check_available()
            catalog = MagnetCatalog(config.root)
            with catalog._locked():
                catalog._commit({_SOURCE_NAME: _encode(result)})
            atomic_json(path, result)
    return {"public_config": public_summary(result)}
