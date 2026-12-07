"""The local EasyTier profile shared by the CLI launcher and the gateway editor."""

import ipaddress
import json
import os
from pathlib import Path
import re
import shlex
import stat
import sys
import tomllib

from .catalog.magnet_manifest import _package_identity
from .layout import runtime_path
from .util import FQDBError, atomic_bytes


_FIELDS = ("virtual_ip", "bootstrap", "credentials", "instance_dir", "peer_file", "catalog", "package")
_PATHS = ("credentials", "instance_dir", "peer_file", "catalog")
_ROLE_FILENAMES = {"host": "easytier-host.toml", "join": "easytier-join.toml"}


def _gateway_role(args):
    if "role" not in args:
        return None
    role = args["role"]
    if not isinstance(role, str) or role not in _ROLE_FILENAMES:
        raise FQDBError("请选择开启组网或加入组网。")
    return role


def _role_error(profile, role):
    if role == "host" and profile.keys() & {"peer_file", "package"}:
        return "开启组网无需填写对端节点文件或下载包。"
    if role == "join" and "peer_file" not in profile:
        return "加入组网需要填写对端节点文件。"
    return None


def _validate(profile, directory):
    required = {"virtual_ip", "bootstrap", "credentials", "instance_dir"}
    if not isinstance(profile, dict) or not required <= profile.keys() or profile.keys() - set(_FIELDS):
        raise FQDBError("组网配置的字段有误。请填写虚拟地址、组网入口、凭据文件和实例目录。")
    for key, value in profile.items():
        if key != "bootstrap" and not (isinstance(value, str) and value.strip() and value.isprintable()):
            raise FQDBError(f"组网配置字段 {key} 需要填写单行文本。")
    try:
        ip = ipaddress.IPv4Interface(profile["virtual_ip"])
    except ValueError:
        raise FQDBError("虚拟地址必须是带子网前缀的 IPv4 地址。") from None
    if ip.network.prefixlen == 32 or ip.ip in (ip.network.network_address, ip.network.broadcast_address):
        raise FQDBError("虚拟地址必须是带子网前缀的主机 IPv4 地址。")
    if any(
        ip.network.overlaps(ipaddress.IPv4Network(cidr))
        for cidr in (
            "0.0.0.0/8",
            "10.0.2.0/24",
            "127.0.0.0/8",
            "169.254.0.0/16",
            "224.0.0.0/4",
            "240.0.0.0/4",
        )
    ):
        raise FQDBError("虚拟子网 (overlay subnet) 与保留地址或隔离 NAT 网段重叠。")
    endpoints = profile["bootstrap"]
    if not isinstance(endpoints, list) or not endpoints:
        raise FQDBError("至少需要一个组网入口。")
    for endpoint in endpoints:
        match = isinstance(endpoint, str) and re.fullmatch(
            r"(tcp|udp|wss)://[A-Za-z0-9.-]+(?::([0-9]{1,5}))?", endpoint
        )
        if match:
            scheme, port = match.groups()
            if (port is None and scheme == "wss") or (port is not None and 1 <= int(port) <= 65535):
                continue
        raise FQDBError("组网入口支持 TCP、UDP 和 WSS。端口范围为 1–65535，WSS 可省略端口。")
    if "package" in profile:
        try:
            _package_identity(profile["package"])
        except (TypeError, ValueError):
            raise FQDBError("下载包需要填写目录中 .parquet.json 描述符的相对路径。") from None
    result = dict(profile)
    for key in _PATHS:
        if key in result:
            result[key] = (directory / result[key]).resolve()
    if result.get("peer_file") == result["credentials"]:
        raise FQDBError("节点文件和入网凭据文件需要分别保存。")
    return result, ip


def load_profile(path):
    """Read an explicitly selected CLI profile and resolve references beside it."""
    path = Path(path).resolve()
    with path.open("rb") as f:
        profile = tomllib.load(f)
    return _validate(profile, path.parent)


def _response(path, profile=None, *, error=None):
    supported = sys.platform == "linux"
    command = None
    if supported and profile is not None and not error:
        command = shlex.join(
            ["sudo", sys.executable, "-I", "-m", "fqdb", "easytier", "run", "--config", str(path)]
        )
    result = {"path": str(path), "profile": profile, "command": command, "supported": supported}
    if error:
        result["error"] = error
    return result


def _managed_path(config, role):
    path = runtime_path(config.root, "config").with_name(_ROLE_FILENAMES.get(role, "easytier.toml"))
    if path.parent.is_symlink():
        raise FQDBError("组网配置目录必须位于当前数据根目录。")
    return path


def _read_managed_profile(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as f:
        if not stat.S_ISREG(os.fstat(f.fileno()).st_mode):
            raise FQDBError("组网配置需要使用常规文件。")
        profile = tomllib.load(f)
    _validate(profile, path.parent)
    return profile


def gateway_profile(config, args=None):
    """Return only public profile fields; never open referenced files or start an instance."""
    args = {} if args is None else args
    if args.keys() - {"role"}:
        raise FQDBError("请提交要读取的组网设置。")
    role = _gateway_role(args)
    with config.pin():
        path = _managed_path(config, role)
        if sys.platform != "linux":
            return _response(path)
        candidates = (path, _managed_path(config, None)) if role else (path,)
        for candidate in candidates:
            try:
                profile = _read_managed_profile(candidate)
            except FileNotFoundError:
                continue
            except (OSError, ValueError, RuntimeError):
                return _response(path, error="当前组网配置无法读取或格式有误，可重新填写并保存。")
            if candidate != path:
                legacy_role = "join" if profile.keys() & {"peer_file", "package"} else "host"
                if legacy_role != role:
                    break
            return _response(candidate, profile, error=_role_error(profile, role))
        return _response(path)


def save_gateway_profile(config, args):
    if sys.platform != "linux":
        raise FQDBError("EasyTier 隔离实例需要 Linux。")
    if "profile" not in args or args.keys() - {"role", "profile"}:
        raise FQDBError("请提交一份组网配置。")
    role = _gateway_role(args)
    profile = args["profile"]
    with config.pin():
        path = _managed_path(config, role)
        _validate(profile, path.parent)
        if error := _role_error(profile, role):
            raise FQDBError(error)
        # This fixed schema has only strings and a list of strings. JSON quotes are TOML basic strings.
        lines = [
            f"{key} = {json.dumps(profile[key], ensure_ascii=False)}\n" for key in _FIELDS if key in profile
        ]
        atomic_bytes(path, "".join(lines).encode("utf-8"))
        return _response(path, profile)
