"""Pass terminal control requests to the Spring listener owning browser leases."""

import threading
import time
from uuid import uuid4

from ..spring import core


class Lifetime:
    ttl = 30.0

    def __init__(self, owner, *, resident=False):
        self.owner = owner
        self.lock = threading.RLock()
        self.listener = None
        self.identity = uuid4().hex
        self.config = {"resident": resident, "resumeBackground": False}

    def bind(self, listener, config):
        config.update(resident=self.config["resident"], resumeBackground=self.background, leaseOwner=self.identity)
        self.config = config
        self.listener = listener

    @property
    def background(self):
        return self.config["resumeBackground"]

    def _request(self, action, **args):
        with self.lock:
            values = dict(action=action, owner=self.identity, resident=self.config["resident"], **args)
            if self.listener is None:
                values["now"] = time.monotonic()
            request = {"kind": "management", "operation": "gateway.lease", "args": values}
            channel = self.listener or core
            reply = channel.call(request)
            if reply["activate"]:
                self.owner.activate_gateway(persistent=args["persistent"])
                values["activated"] = True
                reply = channel.call(request)
            self.config["resumeBackground"] = reply["background"]
            if self.owner.gateway_enabled != reply["interactive"]:
                self.owner.set_gateway(reply["interactive"])
            return reply["result"]

    def has_gateway(self):
        return self._request("available")

    def set_background(self, enabled, *, persistent=False):
        return self._request("background", enabled=enabled, persistent=persistent)

    def open(self, *, persistent=False):
        return self._request("open", persistent=persistent)

    def heartbeat(self, session_id, browser=False):
        return self._request("heartbeat", id=session_id, browser=browser)

    def close(self, session_id, grace=0):
        return self._request("close", id=session_id, grace=grace)

    def close_all(self):
        self.config["resident"] = False
        self._request("stop")
