"""Validate and cache the public EasyTier configuration from the default catalog."""

import ipaddress
import os
from pathlib import Path
import re
import stat
import sys
import time

from filelock import FileLock

from fqdb.catalog.magnet import MagnetCatalog, _request_failed, default_catalog_source
from fqdb.catalog.magnet_manifest import json_object
from fqdb.catalog.remote import MAX_CATALOG, source_root
from fqdb.layout import runtime_path
from fqdb.util import FQDBError, atomic_json


_CACHE_NAME = "easytier-public.json"
_SOURCE_NAME = "easytier.json"
_ENDPOINT = re.compile(r"(tcp|udp|wss)://([A-Za-z0-9.-]+)(?::([0-9]{1,5}))?")
_ENDPOINT_ERROR = "组网入口支持 TCP、UDP 和 WSS。端口范围为 1–65535，WSS 可省略端口。"
_NETWORK_FIELDS = {"network_name", "network_secret", "ipv4_subnet"}
_PRIVATE_SUBNETS = tuple(ipaddress.IPv4Network(value) for value in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))
_ISOLATION_NAT = ipaddress.IPv4Network("10.0.2.0/24")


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
        document.keys() - _NETWORK_FIELDS != {"schema_version", "bootstrap"}
        or type(document["schema_version"]) is not int
        or document["schema_version"] != 1
    ):
        raise FQDBError("公共组网配置的版本或字段有误。")
    if document.keys() & {"network_secret", "ipv4_subnet"} and not _NETWORK_FIELDS <= document.keys():
        raise FQDBError("公开网络配置必须同时包含网络名、公开口令和 IPv4 子网。")
    for field in ("network_name", "network_secret"):
        if field in document:
            value = document[field]
            if not (isinstance(value, str) and value.strip() and value.isprintable()):
                raise FQDBError("公开网络名称和口令必须是单行文本。")
    if "ipv4_subnet" in document:
        try:
            subnet = ipaddress.IPv4Network(document["ipv4_subnet"])
        except (TypeError, ValueError):
            raise FQDBError("公开网络需要有效的 IPv4 子网。") from None
        if (
            str(subnet) != document["ipv4_subnet"]
            or not 16 <= subnet.prefixlen <= 24
            or subnet.overlaps(_ISOLATION_NAT)
            or not any(subnet.subnet_of(private) for private in _PRIVATE_SUBNETS)
        ):
            raise FQDBError("公开网络需要 /16 至 /24 的私有 IPv4 子网，并避开隔离 NAT 网段。")
    return document | {"bootstrap": validate_bootstrap(document["bootstrap"], allow_empty=True)}


def public_summary(config):
    if config is None:
        return None
    keys = ("schema_version", "bootstrap", "network_name", "ipv4_subnet")
    summary = {key: config[key] for key in keys if key in config}
    return summary | {"join_supported": bool(config.get("ipv4_subnet") and config["bootstrap"])}


def read_public_cache(directory):
    """Read the cache beside a profile. Missing or unreadable caches are unavailable."""
    path = Path(directory) / _CACHE_NAME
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
            atomic_json(path, result)
    return {"public_config": public_summary(result)}
