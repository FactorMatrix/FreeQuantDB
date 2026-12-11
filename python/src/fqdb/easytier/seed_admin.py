"""Narrow local control channel for a host-managed EasyTier seed."""

from ipaddress import ip_address
import os
from pathlib import Path
import socket

from fqdb.backend.spring import wait_native_job
from fqdb.util import FQDBError


_ACTIONS = {"easytier_seed_status": "status", "easytier_seed_set": "set"}
_UNAVAILABLE = "做种控制服务暂不可用，请稍后重试。"


class SeedAdminUnavailable(FQDBError):
    pass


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
        result = wait_native_job("easytier.seed_request", {
            "socket": str(self.path), "action": _ACTIONS[action], "options": args,
        })
        if result.get("unavailable"):
            raise SeedAdminUnavailable(_UNAVAILABLE)
        return result["status"]
