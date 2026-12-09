"""Narrow local control channel for a host-managed EasyTier seed."""

from ipaddress import ip_address, IPv4Address
import json
import os
from pathlib import Path
import socket
import stat
import time

from fqdb.util import FQDBError


_ACTIONS = {"easytier_seed_status": "status", "easytier_seed_set": "set"}
_RESPONSE_LIMIT = 4096
_TIMEOUT_SECONDS = 10
_STATUS_FIELDS = {"enabled", "network_name", "ip", "port", "error"}
_UNAVAILABLE = "做种控制服务暂不可用，请稍后重试。"


class SeedAdminUnavailable(FQDBError):
    pass


def is_seed_admin(action):
    return action in _ACTIONS


def _status(response):
    if not isinstance(response, dict) or response.keys() != {"ok", "status"} or response["ok"] is not True:
        raise SeedAdminUnavailable(_UNAVAILABLE)
    state = response["status"]
    if (
        not isinstance(state, dict)
        or not _STATUS_FIELDS <= state.keys()
        or state.keys() - (_STATUS_FIELDS | {"starting"})
        or type(state["enabled"]) is not bool
        or type(state.get("starting", False)) is not bool
    ):
        raise SeedAdminUnavailable(_UNAVAILABLE)
    network = state["network_name"]
    ip, port = state["ip"], state["port"]
    if network is not None and not (
        isinstance(network, str) and 0 < len(network) <= 128 and network.isprintable()
    ):
        raise SeedAdminUnavailable(_UNAVAILABLE)
    if ip is not None or port is not None:
        if not isinstance(ip, str) or type(port) is not int or not 0 < port <= 65535:
            raise SeedAdminUnavailable(_UNAVAILABLE)
        try:
            address = IPv4Address(ip)
        except ValueError:
            raise SeedAdminUnavailable(_UNAVAILABLE) from None
        if not address.is_private or address.is_loopback or address.is_unspecified:
            raise SeedAdminUnavailable(_UNAVAILABLE)
    if state["error"] is not None and not isinstance(state["error"], str):
        raise SeedAdminUnavailable(_UNAVAILABLE)
    # The root controller may know host paths or details unnecessary in the
    # browser. Expose a fixed message even if its failure strings change.
    return state | {
        "starting": state.get("starting", False),
        "error": "无法确认做种服务状态，请检查本机组网服务。" if state["error"] else None,
    }


class SeedAdmin:
    def __init__(self, path, peer=None):
        self.path = Path(path)
        self.peers = {"127.0.0.1", "::1"}
        if peer is not None:
            self.peers.add(str(ip_address(peer)))

    @classmethod
    def configured(cls):
        path = os.environ.get("FQDB_EASYTIER_ADMIN_SOCKET")
        peer = os.environ.get("FQDB_EASYTIER_ADMIN_PEER") or None
        if (
            not hasattr(socket, "AF_UNIX")
            or not path
            or not Path(path).is_absolute()
            or "\0" in path
            or len(os.fsencode(path)) > 107
        ):
            return None
        try:
            return cls(path, peer)
        except ValueError:
            return None

    def allows(self, peer):
        return peer in self.peers

    def request(self, action, args):
        verb = _ACTIONS[action]
        if verb == "status":
            if args:
                raise FQDBError("查看做种状态无需参数。")
        elif args.keys() != {"enabled"} or type(args["enabled"]) is not bool:
            raise FQDBError("请选择开启或关闭 EasyTier 做种。")
        message = json.dumps({"action": verb, **args}).encode() + b"\n"
        deadline = time.monotonic() + _TIMEOUT_SECONDS
        try:
            if not stat.S_ISSOCK(self.path.lstat().st_mode):
                raise SeedAdminUnavailable(_UNAVAILABLE)
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as control:
                control.settimeout(deadline - time.monotonic())
                control.connect(os.fspath(self.path))
                control.settimeout(deadline - time.monotonic())
                control.sendall(message)
                response = bytearray()
                while len(response) <= _RESPONSE_LIMIT:
                    control.settimeout(deadline - time.monotonic())
                    chunk = control.recv(_RESPONSE_LIMIT + 1 - len(response))
                    if not chunk:
                        break
                    response.extend(chunk)
                    if b"\n" in chunk:
                        if len(response) > _RESPONSE_LIMIT:
                            break
                        line, remainder = response.split(b"\n", 1)
                        if not remainder:
                            return _status(json.loads(line))
                        break
        except (OSError, ValueError, RecursionError):
            raise SeedAdminUnavailable(_UNAVAILABLE) from None
        raise SeedAdminUnavailable(_UNAVAILABLE)
