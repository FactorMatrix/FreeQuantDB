"""BT endpoint settings and rules for allocating native upload bandwidth."""

from functools import lru_cache

from fqdb.backend.spring import manage
from fqdb.bt.listen import discovery_settings, native_listen_interfaces, normalize_listen


@lru_cache(maxsize=16)
def _upload_policy(receiving, seed_limit):
    return manage("peers.upload_limit", {"receiving": receiving, "seed_limit": seed_limit})


class PeerSettings:
    def __init__(self, owner):
        self.owner = owner
        self.config = owner.config
        self._applied_upload_limit = None

    def apply_upload_limit(self, seed_limit):
        """Apply the session-wide upload cap when the transfer mode changes."""
        effective_limit = _upload_policy(self.owner.transfers.receiving, seed_limit)["effective_upload_limit"]
        if effective_limit != self._applied_upload_limit:
            self.owner.engine.session.apply_settings({"upload_rate_limit": effective_limit})
            self._applied_upload_limit = effective_limit

    def upload_policy_status(self):
        effective_limit = self._applied_upload_limit
        if effective_limit is None:
            effective_limit = self.config.read()["upload_limit"]
        policy = _upload_policy(self.owner.transfers.receiving, effective_limit)
        return policy | {"effective_upload_limit": effective_limit}

    def priority_status(self):
        if self.owner._engine is not None and self.owner._engine.session is not None:
            return self.owner._engine.priority.status()
        cfg = self.config.read()
        return manage("peers.priority_view", {
            "active": False, "rules": cfg.get("priority_rules", []), "global_upload_limit": cfg["upload_limit"],
        })

    def apply_priority(self):
        if self.owner._engine is None:
            return self.priority_status()
        cfg = self.config.read()
        return self.owner.engine.priority.apply(cfg.get("priority_rules", []))

    def nodes(self):
        return self.config.read()["peer_nodes"]

    def save_nodes(self, nodes):
        return {"nodes": self.config.update(peer_nodes=nodes)["peer_nodes"]}

    def _change_node(self, action, ip, port, **fields):
        changed = self.config.change_peers("nodes", action, {"ip": ip, "port": int(port), **fields})
        return {"nodes": changed["peer_nodes"]}

    def add(self, ip, port, enabled=True, note=""):
        return self._change_node("set", ip, port, enabled=enabled, note=str(note))

    def remove(self, ip, port):
        return self._change_node("remove", ip, port)

    def enable(self, ip, port, enabled):
        return self._change_node("enable", ip, port, enabled=enabled)

    def _change_rule(self, action, item, reconnect=False):
        changed = self.config.change_peers("priority", action, item, reconnect=reconnect)
        if self.owner._engine is not None:
            return self.owner._engine.priority.apply(changed["priority_rules"])
        return manage("peers.priority_view", {
            "active": False, "rules": changed["priority_rules"], "global_upload_limit": changed["upload_limit"],
        })

    def set_priority(self, ip, level="high", enabled=True, note="", reconnect=False):
        return self._change_rule("set", {"ip": ip, "level": level, "enabled": enabled, "note": note}, reconnect)

    def remove_priority(self, ip):
        return self._change_rule("remove", {"ip": ip})

    def enable_priority(self, ip, enabled):
        return self._change_rule("enable", {"ip": ip, "enabled": enabled})

    def settings(self, args):
        if "listen" in args:
            args["listen"] = normalize_listen(args["listen"])
        current = self.config.read()
        engine = self.owner._engine
        plan = manage("peers.settings", {
            "updates": args, "current": {key: current[key] for key in ("listen", "discovery")},
            "overlay": self.owner.overlay_ip is not None,
            "active": self.owner.easytier_hosts.has_work() or bool(engine is not None and engine.handles),
        })
        result = self.config.update(**args)
        if engine is not None:
            self.apply_upload_limit(result["upload_limit"])
            native = {
                "download_rate_limit": result["download_limit"],
            }
            if "network_profile" in args:
                native["network_profile"] = result["network_profile"]
            if "connections_limit" in args or "network_profile" not in args:
                native["connections_limit"] = result["connections_limit"]
            if plan["network_changed"]:
                engine.discovery = result["discovery"]
                listen = native_listen_interfaces(result["listen"], engine.discovery)
                native["listen_interfaces"] = listen
                if plan["listen_changed"]:
                    engine.loopback_tcp_port = None
                native.update(discovery_settings(engine.discovery, listen))
            engine.session.apply_settings(native)
        self.apply_priority()
        return result
