"""The local EasyTier profile shared by the CLI launcher and the gateway editor."""

import ipaddress
from io import BytesIO
import json
import os
from pathlib import Path
import re
from secrets import token_urlsafe
import shlex
import stat
import sys
import tomllib
from uuid import uuid4

from .catalog.magnet_manifest import _package_identity
from .catalog.remote import MAX_CATALOG
from .easytier_host_storage import secure_host_directory
from .easytier_public import public_summary, read_public_cache, validate_bootstrap
from .easytier_windows_profiles import _is_reparse_point, _load_auth, _local_path, _read_regular
from .layout import runtime_path
from .util import FQDBError, atomic_bytes


_FIELDS = (
    "virtual_ip", "bootstrap", "public_bootstrap", "auth_mode", "credentials", "instance_dir", "peer_file", "catalog",
    "package", "public_network",
)
_PATHS = ("credentials", "instance_dir", "peer_file", "catalog")
_PUBLIC_PROFILE_FIELDS = {"public_network", "instance_dir", "catalog", "package"}
_ROLE_FILENAMES = {"host": "easytier-host.toml", "join": "easytier-join.toml"}
_NETWORK_FILE_PREFIX = "easytier-network-"
_NETWORK_ID = re.compile(r"[0-9a-f]{32}")
_AUTH_DEFAULT = "shared_password"


def _gateway_role(args):
    if "role" not in args:
        return None
    role = args["role"]
    if not isinstance(role, str) or role not in _ROLE_FILENAMES:
        raise FQDBError("请选择组建组网或加入组网。")
    return role


def _role_error(profile, role):
    if profile.get("public_network"):
        return None if role == "join" else "公共网络配置只用于加入组网。"
    if role == "host" and profile.keys() & {"peer_file", "package"}:
        return "组建组网无需填写对端节点文件或下载包。"
    if role == "join" and "peer_file" not in profile:
        return "加入组网需要填写对端节点文件。"
    return None


def _configuration_error(profile, public_config):
    if profile.get("public_network"):
        if not public_config or "ipv4_subnet" not in public_config:
            return "暂无完整的公开网络配置。请先刷新公共配置。"
        if not public_config["bootstrap"]:
            return "暂无可用的公共组网入口。请刷新公共配置。"
    if profile.get("public_bootstrap") and not profile.get("bootstrap") and not (public_config or {}).get("bootstrap"):
        return "暂无公共组网入口。请刷新公共配置或填写自定义组网入口。"
    return None


def _resolve_profile_paths(profile, directory, *, resolve=True):
    if "package" in profile:
        try:
            _package_identity(profile["package"])
        except (TypeError, ValueError):
            raise FQDBError("下载包需要填写目录中 .parquet.json 描述符的相对路径。") from None
    paths = {key: directory / profile[key] for key in _PATHS if key in profile}
    return profile | ({key: value.resolve() for key, value in paths.items()} if resolve else paths)


def _validate_public_profile(profile, directory, public_config, *, require_bootstrap):
    if profile["public_network"] is not True:
        raise FQDBError("公开网络模式需要设置 public_network = true。")
    if "instance_dir" not in profile or profile.keys() - _PUBLIC_PROFILE_FIELDS:
        raise FQDBError("加入公开网络只需要实例目录，并可选填磁力目录和下载包。")
    for key, value in profile.items():
        if key != "public_network" and not (isinstance(value, str) and value.strip() and value.isprintable()):
            raise FQDBError(f"组网配置字段 {key} 需要填写单行文本。")
    if require_bootstrap and (error := _configuration_error(profile, public_config)):
        raise FQDBError(error)
    result = _resolve_profile_paths(profile, directory)
    if public_config and "ipv4_subnet" in public_config:
        result |= {"bootstrap": public_config["bootstrap"], "public_config": public_config}
        return result, ipaddress.IPv4Network(public_config["ipv4_subnet"])
    return result, None


def _validate(profile, directory, *, public_config=None, require_bootstrap=True, resolve_paths=True):
    required = {"virtual_ip", "credentials", "instance_dir"}
    if not isinstance(profile, dict):
        raise FQDBError("请提交一份组网配置。")
    if "public_network" in profile:
        return _validate_public_profile(profile, directory, public_config, require_bootstrap=require_bootstrap)
    if not required <= profile.keys() or profile.keys() - set(_FIELDS):
        raise FQDBError("组网配置的字段有误。请填写虚拟地址、组网入口、凭据文件和实例目录。")
    use_public = profile.get("public_bootstrap", False)
    if type(use_public) is not bool:
        raise FQDBError("是否使用公共组网入口需要使用布尔值。")
    auth_mode = profile.get("auth_mode", _AUTH_DEFAULT)
    if auth_mode not in (_AUTH_DEFAULT, "credential"):
        raise FQDBError("请选择共享网络密码或独立入网凭据。")
    for key, value in profile.items():
        if key not in ("bootstrap", "public_bootstrap") and not (
            isinstance(value, str) and value.strip() and value.isprintable()
        ):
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
    endpoints = validate_bootstrap(profile.get("bootstrap", []), allow_empty=use_public)
    if require_bootstrap and (error := _configuration_error(profile, public_config)):
        raise FQDBError(error)
    if use_public and public_config and public_config["bootstrap"]:
        endpoints = validate_bootstrap(endpoints + public_config["bootstrap"])
    result = _resolve_profile_paths(
        profile | {"bootstrap": endpoints, "auth_mode": auth_mode}, directory, resolve=resolve_paths,
    )
    if result.get("peer_file") == result["credentials"]:
        raise FQDBError("节点文件和入网凭据文件需要分别保存。")
    return result, ip


def _display_name(value):
    if not isinstance(value, str) or not value.strip() or not value.isprintable():
        raise FQDBError("请填写组网显示名称，使用单行文本。")
    return value.strip()


def _profile_document(stream):
    profile = tomllib.load(stream)
    name = _display_name(profile.pop("display_name")) if "display_name" in profile else None
    return profile, name


def load_profile(path):
    """Read an explicitly selected CLI profile and resolve references beside it."""
    path = Path(path).resolve()
    with path.open("rb") as f:
        profile, _ = _profile_document(f)
    use_public = any(profile.get(key) is True for key in ("public_bootstrap", "public_network"))
    public = read_public_cache(path.parent) if use_public else None
    return _validate(profile, path.parent, public_config=public)


def _response(path, profile=None, *, public_config=None, error=None):
    supported = sys.platform == "linux"
    command = None
    if supported and profile is not None and not error:
        command = shlex.join(
            ["sudo", sys.executable, "-I", "-m", "fqdb", "easytier", "run", "--config", str(path)]
        )
    result = {
        "path": str(path), "profile": profile, "command": command, "supported": supported,
        "public_config": public_summary(public_config),
    }
    if error:
        result["error"] = error
    return result


def _managed_directory(config):
    directory = runtime_path(config.root, "config").parent
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or _is_reparse_point(info):
        raise FQDBError("组网配置目录必须位于当前数据根目录。")
    return directory


def _host_profile_defaults(profile, directory):
    if isinstance(profile, dict) and "instance_dir" not in profile:
        return profile | {"instance_dir": str(directory.parent)}
    return profile


def _read_managed_profile(path, *, named_host=False):
    profile, name = _profile_document(BytesIO(_read_regular(path, MAX_CATALOG)))
    settings = _host_profile_defaults(profile, path.parent) if named_host else profile
    _validate(settings, path.parent, require_bootstrap=False, resolve_paths=sys.platform != "win32")
    return profile, name


def _write_managed_profile(path, profile, *, name=None, immutable=False):
    # The allowed strings, string list and boolean have the same TOML representation.
    fields = _FIELDS
    if name is not None:
        profile = profile | {"display_name": name}
        fields = ("display_name", *_FIELDS)
    lines = [f"{key} = {json.dumps(profile[key], ensure_ascii=False)}\n" for key in fields if key in profile]
    atomic_bytes(path, "".join(lines).encode("utf-8"), immutable=immutable)


def gateway_profile(config, args=None):
    """Return only public profile fields; never open referenced files or start an instance."""
    args = {} if args is None else args
    if args.keys() - {"role"}:
        raise FQDBError("请提交要读取的组网设置。")
    role = _gateway_role(args)
    with config.pin():
        directory = _managed_directory(config)
        path = directory / _ROLE_FILENAMES.get(role, "easytier.toml")
        if sys.platform != "linux":
            return _response(path)
        public = read_public_cache(path.parent)
        candidates = (path, directory / "easytier.toml") if role else (path,)
        for candidate in candidates:
            try:
                profile, _ = _read_managed_profile(candidate)
            except FileNotFoundError:
                continue
            except (OSError, ValueError, RuntimeError):
                return _response(path, public_config=public, error="当前组网配置无法读取或格式有误，可重新填写并保存。")
            if candidate != path:
                legacy_role = "join" if profile.keys() & {"peer_file", "package", "public_network"} else "host"
                if legacy_role != role:
                    break
            error = _role_error(profile, role) or _configuration_error(profile, public)
            return _response(candidate, profile, public_config=public, error=error)
        return _response(path, public_config=public)


def save_gateway_profile(config, args):
    if sys.platform != "linux":
        raise FQDBError("EasyTier 隔离实例需要 Linux。")
    if "profile" not in args or args.keys() - {"role", "profile"}:
        raise FQDBError("请提交一份组网配置。")
    role = _gateway_role(args)
    profile = args["profile"]
    with config.pin():
        path = _managed_directory(config) / _ROLE_FILENAMES.get(role, "easytier.toml")
        if isinstance(profile, dict) and (error := _role_error(profile, role)):
            raise FQDBError(error)
        public = read_public_cache(path.parent)
        _validate(profile, path.parent, public_config=public)
        try:
            _, name = _read_managed_profile(path)
        except (OSError, ValueError, RuntimeError):
            name = None
        _write_managed_profile(path, profile, name=name)
        return _response(path, profile, public_config=public)


def _network_id(value):
    if not isinstance(value, str) or (value != "legacy" and not _NETWORK_ID.fullmatch(value)):
        raise FQDBError("无效的本机组网标识。")
    return value


def _network_path(directory, network_id):
    return directory / f"{_NETWORK_FILE_PREFIX}{network_id}.toml"


def _read_network(directory, network_id):
    paths = (
        (directory / _ROLE_FILENAMES["host"], directory / "easytier.toml")
        if network_id == "legacy" else (_network_path(directory, network_id),)
    )
    for path in paths:
        try:
            profile, name = _read_managed_profile(path, named_host=network_id != "legacy")
        except (OSError, ValueError, RuntimeError):
            continue
        if not _role_error(profile, "host") and (name is not None or network_id == "legacy"):
            return path, name or "现有组网", profile
    raise FQDBError("未找到可读取的本机组网配置。")


def _network_response(network_id, path, name, profile, public_config):
    result = _response(path, profile, public_config=public_config, error=_configuration_error(profile, public_config))
    if "instance_dir" not in profile:
        result.update(native=True, command=None)
    if sys.platform == "win32":
        result.update(supported=True, command=None)
    return result | {"id": network_id, "name": name, "auth_mode": profile.get("auth_mode", _AUTH_DEFAULT)}


def gateway_networks(config, args):
    if args:
        raise FQDBError("读取本机组网列表无需提交参数。")
    if sys.platform not in ("linux", "win32"):
        return {"networks": [], "supported": False}
    with config.pin():
        directory = _managed_directory(config)
        public = read_public_cache(directory)
        identities = ["legacy"]
        for path in directory.glob(f"{_NETWORK_FILE_PREFIX}*.toml"):
            network_id = path.stem.removeprefix(_NETWORK_FILE_PREFIX)
            if _NETWORK_ID.fullmatch(network_id):
                identities.append(network_id)
        networks = []
        for network_id in identities:
            try:
                path, name, profile = _read_network(directory, network_id)
            except FQDBError:
                continue
            result = _network_response(network_id, path, name, profile, public)
            fields = ("id", "name", "auth_mode", "path", "command", "native")
            networks.append({key: result[key] for key in fields if key in result})
        return {"networks": sorted(networks, key=lambda item: (item["name"].casefold(), item["id"])), "supported": True}


def gateway_network(config, args):
    if args.keys() != {"id"}:
        raise FQDBError("请选择本机组网。")
    if sys.platform not in ("linux", "win32"):
        raise FQDBError("EasyTier 组网管理需要 Linux 或 Windows。")
    network_id = _network_id(args["id"])
    with config.pin():
        directory = _managed_directory(config)
        path, name, profile = _read_network(directory, network_id)
        return _network_response(network_id, path, name, profile, read_public_cache(directory))


def _host_auth_document(auth):
    if (
        not isinstance(auth, dict) or auth.keys() - {"network_name", "network_secret"}
        or "network_name" not in auth
        or not all(isinstance(value, str) and value.strip() and value.isprintable() for value in auth.values())
    ):
        raise FQDBError("请填写真实组网名称，网络密码可留空自动生成。")
    values = {"network_name": auth["network_name"], "network_secret": auth.get("network_secret") or token_urlsafe(32)}
    lines = (f"{key} = {json.dumps(value, ensure_ascii=False)}\n" for key, value in values.items())
    return "".join(lines).encode("utf-8")


def native_host_directory(config, network_id):
    return secure_host_directory(config, _network_id(network_id))


def load_native_host(config, network_id):
    """Load private settings for the local native host process only."""
    with config.pin():
        directory = _managed_directory(config)
        _, _, profile = _read_network(directory, _network_id(network_id))
        settings, interface = _validate(
            _host_profile_defaults(profile, directory), directory,
            public_config=read_public_cache(directory), resolve_paths=os.name != "nt",
        )
        path = settings["credentials"]
        if os.name == "nt":
            path = Path(_local_path(os.path.abspath(path)))
            if path.name == f"easytier-auth-{network_id}.toml":
                private = native_host_directory(config, network_id)
                if path.parent != private:
                    raise FQDBError("组网凭据路径与当前网络不匹配。")
        auth = _load_auth({"credentials": str(path), "auth_mode": "shared_password"})
        config.check_available()
        return auth | {
            "auth_mode": settings["auth_mode"], "bootstrap": settings["bootstrap"],
            "virtual_ip": str(interface), "ipv4_subnet": str(interface.network), "instance_dir": settings["instance_dir"],
        }


def save_gateway_network(config, args):
    if args.keys() - {"id", "auth"} != {"name", "profile"}:
        raise FQDBError("请提交本机组网的显示名称和配置。")
    if sys.platform not in ("linux", "win32"):
        raise FQDBError("EasyTier 组网管理需要 Linux 或 Windows。")
    creating = "id" not in args
    network_id = uuid4().hex if creating else _network_id(args["id"])
    name, profile = _display_name(args["name"]), args["profile"]
    auth = None
    if "auth" in args:
        if not creating or not isinstance(profile, dict) or "credentials" in profile:
            raise FQDBError("仅在新建组网时可生成本机凭据，请选择生成凭据或使用现有凭据文件。")
        auth = _host_auth_document(args["auth"])
    with config.pin():
        directory = _managed_directory(config)
        if isinstance(profile, dict) and (error := _role_error(profile, "host")):
            raise FQDBError(error)
        if creating:
            path = _network_path(directory, network_id)
        else:
            path, _, _ = _read_network(directory, network_id)
        public = read_public_cache(directory)
        auth_name = f"easytier-auth-{network_id}.toml"
        settings = profile if auth is None else profile | {"credentials": auth_name}
        _validate(
            _host_profile_defaults(settings, directory) if network_id != "legacy" else settings,
            directory, public_config=public, resolve_paths=sys.platform != "win32",
        )
        if auth is None:
            _write_managed_profile(path, profile, name=name, immutable=creating)
        else:
            if os.name == "nt":
                auth_path = native_host_directory(config, network_id) / auth_name
                auth_name = str(auth_path)
            else:
                auth_path = directory / auth_name
            profile = profile | {"credentials": auth_name}
            config.check_available()
            atomic_bytes(auth_path, auth, immutable=True)
            try:
                config.check_available()
                _write_managed_profile(path, profile, name=name, immutable=True)
            except BaseException:
                # The profile may already have been committed before a write cleanup error.
                if not path.exists():
                    auth_path.unlink(missing_ok=True)
                raise
        return _network_response(network_id, path, name, profile, public)
