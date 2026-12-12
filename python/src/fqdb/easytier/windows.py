"""The opt-in EasyTier client for a regular FreeQuantDB worker."""

from ipaddress import IPv4Address
import sys
import threading

from fqdb.backend.spring import manage

_SETTING = "easytier_public_enabled"
_PROFILE_SETTING = "easytier_profile_id"
_PUBLIC_PROFILE = "public"


def _local_address(routes, hostname, subnet):
    local = manage("overlay.identity", {"routes": routes, "hostname": hostname, "subnet": str(subnet)})["local"]
    return IPv4Address(local) if local is not None else None


class WindowsPublicEasyTier:
    """Bind this worker to its Spring-managed EasyTier client."""

    def __init__(self, config, *, supported=True):
        from uuid import uuid4

        self.config = config
        self.supported = supported and sys.platform in ("linux", "win32")
        self.owner = uuid4().hex
        self.lock = threading.RLock()

    def _call(self, action, **args):
        return manage("easytier.connection_" + action, {"owner": self.owner, "supported": self.supported, **args})

    def _paths(self):
        from .host_storage import host_directory_path

        return {
            "directory": str(self.config.root / ".state"),
            "cache": str(self.config.root / ".state/cache"),
            "connections": str(host_directory_path(self.config, "legacy", kind="connections").parent),
            "interpreter": sys.executable,
        }

    def restore(self):
        if self.supported:
            settings = self.config.read()
            self._call("restore", enabled=settings.get(_SETTING) is True,
                       profile=settings.get(_PROFILE_SETTING, _PUBLIC_PROFILE), **self._paths())

    def set_enabled(self, enabled, profile_id=None):
        with self.lock:
            plan = self._call("prepare", enable=enabled, requestedProfile=profile_id, **self._paths())
            if plan.get("unchanged"):
                return self.status()
            self.config.update(**{_SETTING: plan["enabled"], _PROFILE_SETTING: plan["profile"]})
            return self._call("apply", ticket=plan["ticket"])

    def close(self):
        self._call("close")

    def status(self):
        return self._call("status")

    def endpoints(self):
        return tuple(tuple(peer) for peer in self._call("endpoints"))
