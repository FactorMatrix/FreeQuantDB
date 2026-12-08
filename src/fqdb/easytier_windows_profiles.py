"""Manage EasyTier connection profiles and their separate, private credential files."""

from contextlib import contextmanager
from ipaddress import IPv4Interface, IPv4Network
import json
import os
from pathlib import Path
import re
import stat
import tomllib
from uuid import uuid4

from filelock import FileLock, Timeout

from .catalog.remote import MAX_CATALOG
from .easytier_host_storage import host_directory_path, secure_host_directory
from .easytier_public import _ISOLATION_NAT, _PRIVATE_SUBNETS, validate_bootstrap
from .layout import runtime_path
from .util import FQDBError, atomic_bytes


_ID = re.compile(r"[0-9a-f]{32}")
_IMPORTED_AUTH = re.compile(r"auth-[0-9a-f]{32}\.toml")
_PUBLIC = {"id": "public", "name": "FreeQuantDB 公开组网"}
_REQUIRED = {"name", "credentials", "bootstrap", "ipv4_subnet"}
_OPTIONAL = {"auth_mode", "virtual_ip", "peer_file"}
_AUTH_FIELDS = {"shared_password": "network_secret", "credential": "credential"}
_FILE_LIMIT = 65536


def _is_reparse_point(info):
    return bool(getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT)


def _regular_file(info):
    return stat.S_ISREG(info.st_mode) and not _is_reparse_point(info)


def _read_regular(path, limit, *, private=False):
    before = path.lstat()
    if not _regular_file(before):
        raise OSError("A regular file is required")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        current = os.fstat(stream.fileno())
        if not _regular_file(current) or not os.path.samestat(before, current):
            raise OSError("The file changed while opening")
        if private and os.name == "posix" and (current.st_uid != os.geteuid() or current.st_mode & 0o077):
            raise OSError("A private file is required")
        if current.st_size > limit:
            raise OSError("File exceeds its configured size limit")
        payload = stream.read(limit + 1)
    if len(payload) > limit:
        raise OSError("File exceeds its configured size limit")
    return payload


def _read_local(path, *, private=False):
    if os.name == "nt":
        from ctypes import WinDLL

        if WinDLL("kernel32").GetDriveTypeW(str(path.anchor)) == 4:  # DRIVE_REMOTE
            raise OSError("A local drive is required")
        for parent in reversed(path.parents):
            info = parent.lstat()
            if not stat.S_ISDIR(info.st_mode) or _is_reparse_point(info):
                raise OSError("A regular parent directory is required")
    return _read_regular(path, _FILE_LIMIT, private=private)


@contextmanager
def _registry(config):
    with config.pin():
        directory = runtime_path(config.root, "config").parent
        info = directory.lstat()
        if not stat.S_ISDIR(info.st_mode) or _is_reparse_point(info):
            raise FQDBError("连接配置目录必须位于当前数据根目录。")
        path = directory / "easytier-windows-profiles.json"
        lock = path.with_suffix(".lock")
        try:
            info = lock.lstat()
        except FileNotFoundError:
            pass
        else:
            if not _regular_file(info):
                raise FQDBError("本机组网连接配置无法读取。")
        try:
            with FileLock(lock, timeout=10):
                yield path
        except (OSError, Timeout):
            raise FQDBError("无法访问本机组网连接配置。") from None


def _text(value):
    return isinstance(value, str) and bool(value.strip()) and value.isprintable()


def _local_path(value):
    if not _text(value):
        raise FQDBError("请输入本机文件的绝对路径。")
    path = Path(value.strip())
    if (
        not path.is_absolute() or path.anchor.startswith(("\\\\", "//"))
        or ".." in path.parts or (os.name == "nt" and (path.is_reserved() or any(":" in p for p in path.parts[1:])))
    ):
        raise FQDBError("请输入本机文件的绝对路径。")
    return str(path)


def _subnet(value):
    try:
        network = IPv4Network(value)
    except (TypeError, ValueError):
        raise FQDBError("请填写有效的 IPv4 子网，例如 10.77.0.0/24。") from None
    if (
        str(network) != value or not 16 <= network.prefixlen <= 30
        or network.overlaps(_ISOLATION_NAT) or not any(network.subnet_of(private) for private in _PRIVATE_SUBNETS)
    ):
        raise FQDBError("请选择 /16 至 /30 的私有 IPv4 子网，并避开隔离 NAT 网段。")
    return network


def _normalize(document):
    if not isinstance(document, dict) or not _REQUIRED <= document.keys() or document.keys() - _REQUIRED - _OPTIONAL:
        raise FQDBError("请填写连接名称、IPv4 子网、组网入口和本机凭据文件。")
    name = document["name"]
    if not _text(name):
        raise FQDBError("请填写单行连接名称。")
    mode = document.get("auth_mode", "shared_password")
    if not isinstance(mode, str) or mode not in _AUTH_FIELDS:
        raise FQDBError("请选择共享网络密码或独立入网凭据。")
    subnet = _subnet(document["ipv4_subnet"])
    profile = {
        "name": name.strip(),
        "credentials": _local_path(document["credentials"]),
        "bootstrap": validate_bootstrap(document["bootstrap"]),
        "ipv4_subnet": str(subnet),
        "auth_mode": mode,
    }
    address = document.get("virtual_ip")
    if address not in (None, ""):
        if not isinstance(address, str) or "/" not in address:
            raise FQDBError("请填写带子网前缀的虚拟 IPv4 地址。")
        try:
            interface = IPv4Interface(address)
        except (TypeError, ValueError):
            raise FQDBError("请填写带子网前缀的虚拟 IPv4 地址。") from None
        if interface.network != subnet or interface.ip in (subnet.network_address, subnet.broadcast_address):
            raise FQDBError("虚拟地址必须是该子网中的主机地址，并使用相同前缀。")
        profile["virtual_ip"] = str(interface)
    if document.get("peer_file") not in (None, ""):
        peer_file = _local_path(document["peer_file"])
        if Path(peer_file) == Path(profile["credentials"]):
            raise FQDBError("节点文件和入网凭据文件需要分别保存。")
        profile["peer_file"] = peer_file
    return profile


def _identity(value):
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise FQDBError("请选择已保存的自定义连接。")
    return value


def _read_profiles(path):
    try:
        document = json.loads(_read_regular(path, MAX_CATALOG))
        if not isinstance(document, dict):
            raise ValueError("Expected a profile registry")
        return {_identity(identity): _normalize(profile) for identity, profile in document.items()}
    except FileNotFoundError:
        return {}
    except (OSError, ValueError):
        raise FQDBError("本机组网连接配置无法读取或格式有误。") from None


def _select(profiles, identity):
    profile = profiles.get(_identity(identity))
    if profile is None:
        raise FQDBError("自定义连接不存在。")
    return {"id": identity, **profile}


def list_profiles(config):
    with _registry(config) as path:
        profiles = _read_profiles(path)
    rows = [
        {"id": identity, **{key: value[key] for key in ("name", "auth_mode", "ipv4_subnet")}}
        for identity, value in profiles.items()
    ]
    return [dict(_PUBLIC), *sorted(rows, key=lambda item: (item["name"].casefold(), item["id"]))]


def get_profile(config, identity):
    if identity == _PUBLIC["id"]:
        return dict(_PUBLIC)
    with _registry(config) as path:
        return _select(_read_profiles(path), identity)


def _imported_auth_path(config, value):
    path = Path(value)
    owner_id = path.parent.name
    if _IMPORTED_AUTH.fullmatch(path.name) and _ID.fullmatch(owner_id):
        if path.parent == host_directory_path(config, owner_id, kind="connections"):
            return path
    return None


def _discard_unused_auth(config, previous, profiles):
    if previous is None:
        return
    previous_path = Path(previous["credentials"])
    if any(previous_path == Path(row["credentials"]) for row in profiles.values()):
        return
    try:
        path = _imported_auth_path(config, previous["credentials"])
        if path is not None and path.parent.is_dir():
            secure_host_directory(config, path.parent.name, kind="connections")
            path.unlink(missing_ok=True)
    except (FQDBError, OSError):
        # The new registry is already committed. Keep an unreachable private file
        # if its directory can no longer be verified or accessed.
        pass


def _write(config, identity, profile, auth=None):
    with _registry(config) as path:
        profiles = _read_profiles(path)
        previous = None
        if identity is None:
            identity = uuid4().hex
        else:
            previous = _select(profiles, identity)
        imported_path = None
        if profile is None:
            del profiles[identity]
        else:
            if auth is not None:
                directory = host_directory_path(config, identity, kind="connections")
                imported_path = directory / f"auth-{uuid4().hex}.toml"
                profile = profile | {"credentials": str(imported_path)}
            profile = _normalize(profile)
            profiles[identity] = profile
        payload = json.dumps(profiles, ensure_ascii=False, indent=2).encode("utf-8")
        if len(payload) > MAX_CATALOG:
            raise FQDBError("本机组网连接配置超过大小限制。")
        if imported_path is not None:
            secure_host_directory(config, identity, kind="connections")
            atomic_bytes(imported_path, auth, immutable=True)
        try:
            config.check_available()
            atomic_bytes(path, payload)
        except BaseException:
            if imported_path is not None:
                config.check_available()
                stored = _read_profiles(path).get(identity)
                if stored is None or stored["credentials"] != str(imported_path):
                    imported_path.unlink(missing_ok=True)
            raise
        _discard_unused_auth(config, previous, profiles)
        return {"id": identity, **(profile or {})}


def save_profile(config, args):
    identity = _identity(args["id"]) if "id" in args else None
    profile = {key: value for key, value in args.items() if key != "id"}
    auth = None
    if "auth_toml" in profile:
        if "credentials" in profile:
            raise FQDBError("请上传认证文件，或填写已有文件路径。")
        contents = profile.pop("auth_toml")
        try:
            if not isinstance(contents, str) or not 0 < len(contents) <= _FILE_LIMIT:
                raise ValueError
            raw = contents.encode("utf-8")
            if len(raw) > _FILE_LIMIT:
                raise ValueError
        except ValueError:
            raise FQDBError("请选择不超过 64 KiB 且有内容的 UTF-8 TOML 认证文件。") from None
        document = _parse_auth(raw, profile.get("auth_mode", "shared_password"))
        auth = "".join(f"{key} = {json.dumps(value, ensure_ascii=False)}\n" for key, value in document.items()).encode("utf-8")
        if len(auth) > _FILE_LIMIT:
            raise FQDBError("认证文件转换后超过 64 KiB。")
    return _write(config, identity, profile, auth)


def remove_profile(config, identity):
    return _write(config, _identity(identity), None)


def _parse_auth(payload, mode):
    if not isinstance(mode, str) or mode not in _AUTH_FIELDS:
        raise FQDBError("请选择共享网络密码或独立入网凭据。")
    field = _AUTH_FIELDS[mode]
    try:
        auth = tomllib.loads(payload.decode("utf-8-sig"))
    except ValueError:
        raise FQDBError("无法读取本机凭据，请检查文件路径、权限和 TOML 格式。") from None
    if auth.keys() != {"network_name", field} or not all(_text(value) for value in auth.values()):
        raise FQDBError(f"凭据文件必须包含 network_name 和 {field}。")
    return auth


def _load_auth(profile):
    try:
        payload = _read_local(Path(profile["credentials"]), private=True)
    except OSError:
        raise FQDBError("无法读取本机凭据，请检查文件路径、权限和 TOML 格式。") from None
    return _parse_auth(payload, profile["auth_mode"])


def _load_peer(profile):
    from .easytier import _node_payload

    try:
        data = json.loads(_read_local(Path(profile["peer_file"])))
        network = IPv4Network(profile["ipv4_subnet"])
        local = IPv4Interface(profile["virtual_ip"]).ip if "virtual_ip" in profile else None
        peer = _node_payload(data, network, local)
    except (ValueError, OSError):
        raise FQDBError("无法读取组网节点文件。请检查文件路径、虚拟 IPv4 地址和 TCP 端口。") from None
    return peer["ip"], peer["port"]


def load_profile(config, identity):
    """Resolve private auth and the optional seed endpoint for the local runtime only."""
    with _registry(config) as path:
        profile = _select(_read_profiles(path), identity)
        imported_path = _imported_auth_path(config, profile["credentials"])
        if imported_path is not None:
            secure_host_directory(config, imported_path.parent.name, kind="connections")
        runtime = _load_auth(profile) | {
            key: profile[key] for key in ("bootstrap", "ipv4_subnet", "auth_mode", "virtual_ip") if key in profile
        }
        if "peer_file" in profile:
            runtime["peer_endpoint"] = _load_peer(profile)
        return runtime
