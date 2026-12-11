"""Narrow local control channel for a host-managed EasyTier seed."""

import os
import socket

from fqdb.backend.spring import manage, wait_native_job
from fqdb.util import FQDBError


_ACTIONS = {"easytier_seed_status": "status", "easytier_seed_set": "set"}
_UNAVAILABLE = "做种控制服务暂不可用，请稍后重试。"


class SeedAdminUnavailable(FQDBError):
    pass


class SeedAdmin:
    def __init__(self, path, peers):
        self.path = path
        self.peers = peers

    @classmethod
    def configured(cls):
        config = manage("easytier.seed_config", {"unix": hasattr(socket, "AF_UNIX"),
                        "socket": os.getenv("FQDB_EASYTIER_ADMIN_SOCKET"), "peer": os.getenv("FQDB_EASYTIER_ADMIN_PEER")})
        return cls(**config) if config is not None else None

    def request(self, action, args):
        result = wait_native_job("easytier.seed_request", {
            "socket": str(self.path), "action": _ACTIONS[action], "options": args,
        })
        if result.get("unavailable"):
            raise SeedAdminUnavailable(_UNAVAILABLE)
        return result["status"]
