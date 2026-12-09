"""Narrow local control channel for a host-managed EasyTier seed."""

from ipaddress import ip_address, IPv4Address
import json
import os
from pathlib import Path
import socket
import stat
import time

from fqdb.backend.spring import manage
from fqdb.util import FQDBError


_ACTIONS = {"easytier_seed_status": "status", "easytier_seed_set": "set"}
_RESPONSE_LIMIT = 4096
_TIMEOUT_SECONDS = 10
_UNAVAILABLE = "做种控制服务暂不可用，请稍后重试。"


class SeedAdminUnavailable(FQDBError):
    pass


def is_seed_admin(action):
    return action in _ACTIONS


def _status(response):
    state = response.get("status") if isinstance(response, dict) else None
    address = state.get("ip") if isinstance(state, dict) else None
    try:
        ip = IPv4Address(address) if isinstance(address, str) else None
    except ValueError:
        ip = None
    try:
        return manage("network.seed_status", {
            "response": response, "privateEndpoint": bool(ip and ip.is_private and not ip.is_loopback and not ip.is_unspecified),
        })
    except FQDBError:
        raise SeedAdminUnavailable(_UNAVAILABLE) from None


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
