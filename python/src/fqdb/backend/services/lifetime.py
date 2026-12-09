"""Bridge Spring gateway leases to the native data-root owner's lifecycle."""

import threading
import time

from ..spring import manage


class Lifetime:
    ttl = 30.0

    def __init__(self, owner, *, resident=False):
        self.owner = owner
        self.lock = threading.RLock()
        self._state = {"resident": resident}
        self._available = resident
        self._next_expiry = None

    @property
    def background(self):
        return self._state.get("background", False)

    def _request(self, action, **args):
        with self.lock:
            reply = manage("gateway.lease", dict(
                action=action, state=self._state, now=time.monotonic(), ttl=self.ttl, **args,
            ))
            if reply["activate"]:
                self.owner.activate_gateway(persistent=args["persistent"])
            self._state = reply["state"]
            self._available = reply["gateway"]
            self._next_expiry = reply["next_expiry"]
            if self.owner.gateway_enabled != reply["interactive"]:
                self.owner.set_gateway(reply["interactive"])
            return reply["result"]

    def has_gateway(self):
        with self.lock:
            if self._next_expiry is not None and time.monotonic() >= self._next_expiry:
                return self._request("available")
            return self._available

    def has_session(self, session_id):
        return self._request("has", id=session_id)

    def set_background(self, enabled, *, persistent=False):
        return self._request("background", enabled=enabled, persistent=persistent)

    def open(self, *, persistent=False):
        return self._request("open", persistent=persistent)

    def heartbeat(self, session_id, browser=False):
        return self._request("heartbeat", id=session_id, browser=browser)

    def browser_entry(self, session_id, supplied):
        return self._request("entry", id=session_id, supplied=supplied)

    def claim_browser_entry(self, session_id):
        return self._request("claim", id=session_id)

    def attach(self, session_id):
        return self._request("attach", id=session_id)

    def detach(self, session_id, connection_id):
        self._request("detach", id=session_id, connection=connection_id)

    def close(self, session_id, grace=0):
        return self._request("close", id=session_id, grace=grace)

    def close_all(self):
        self._request("stop")
