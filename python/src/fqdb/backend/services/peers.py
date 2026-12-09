"""BT endpoint settings and rules for allocating native upload bandwidth."""

from fqdb.backend.spring import manage
from fqdb.bt.engine import discovery_settings
from fqdb.bt.listen import native_listen_interfaces, normalize_listen
from fqdb.bt.priority import PriorityManager, canonical_ip
from fqdb.util import FQDBError


class PeerSettings:
    def __init__(self, owner):
        self.owner = owner
        self.config = owner.config
        self._priority = None
        self._applied_upload_limit = None

    def apply_upload_limit(self, seed_limit):
        """Apply the session-wide upload cap when the transfer mode changes."""
        effective_limit = 0 if self.owner.transfers.receiving else seed_limit
        if effective_limit != self._applied_upload_limit:
            self.owner.engine.session.apply_settings({"upload_rate_limit": effective_limit})
            self._applied_upload_limit = effective_limit

    def upload_policy_status(self):
        effective_limit = self._applied_upload_limit
        if effective_limit is None:
            effective_limit = self.config.read()["upload_limit"]
        return {
            "effective_upload_limit": effective_limit,
            "upload_limit_mode": "downloading" if self.owner.transfers.receiving else "seeding",
        }

    @property
    def priority(self):
        if self._priority is None:
            cfg = self.config.read()
            self._priority = PriorityManager(
                self.owner.engine.session, cfg.get("priority_rules", []), cfg["upload_limit"]
            )
        return self._priority

    def priority_status(self):
        if self.owner._engine is not None and self.owner._engine.session is not None:
            return self.priority.status(self.owner._engine.handles)
        cfg = self.config.read()
        return {
            "rules": [
                rule
                | {
                    "state": "inactive",
                    "reason": "native_session_not_running",
                    "effective": False,
                    "connected": False,
                    "connections": 0,
                    "pending_reconnect": False,
                    "upload_rate": None,
                    "uploaded": None,
                }
                for rule in cfg.get("priority_rules", [])
            ],
            "global_upload_limit": cfg["upload_limit"],
            "effective": False,
            "reason": "native_session_not_running",
            "connections": [],
            "pending_reconnect": [],
            "rule_limit": 256,
            "peer_classes_used": 0,
            "statistics_scope": "current_live_connections",
        }

    def apply_priority(self):
        if self.owner._engine is None:
            return self.priority_status()
        cfg = self.config.read()
        return self.priority.apply(cfg.get("priority_rules", []), upload_limit=cfg["upload_limit"])

    def nodes(self):
        return self.config.read()["peer_nodes"]

    def save_nodes(self, nodes):
        return {"nodes": self.config.update(peer_nodes=nodes)["peer_nodes"]}

    @staticmethod
    def _endpoint(ip, port):
        port = int(port)
        if not 0 < port < 65536:
            raise FQDBError("Peer port must be 1..65535")
        return canonical_ip(ip), port

    @staticmethod
    def _enabled(value):
        if not isinstance(value, bool):
            raise FQDBError("enabled must be boolean")
        return value

    def _change_node(self, action, ip, port, **fields):
        ip, port = self._endpoint(ip, port)
        if "enabled" in fields:
            fields["enabled"] = self._enabled(fields["enabled"])
        nodes = manage("network.nodes", {
            "current": self.nodes(), "action": action, "item": {"ip": ip, "port": port, **fields},
        })
        return self.save_nodes(nodes)

    def add(self, ip, port, enabled=True, note=""):
        return self._change_node("set", ip, port, enabled=enabled, note=str(note))

    def remove(self, ip, port):
        return self._change_node("remove", ip, port)

    def enable(self, ip, port, enabled):
        return self._change_node("enable", ip, port, enabled=enabled)

    def _change_rule(self, action, item):
        rules = manage("network.priority", {
            "current": self.config.read()["priority_rules"], "action": action, "item": item,
        })
        self.config.update(priority_rules=PriorityManager.normalize_rules(rules))
        self.apply_priority()
        return self.priority_status()

    def set_priority(self, ip, level="high", enabled=True, note="", reconnect=False):
        ip = canonical_ip(ip)
        if reconnect:
            raise FQDBError(
                "Automatic reconnect is not performed; rules apply to new connections, reconnect explicitly"
            )
        rule = PriorityManager.validate_rule(ip, level, self._enabled(enabled), note)
        return self._change_rule("set", rule)

    def remove_priority(self, ip):
        return self._change_rule("remove", {"ip": canonical_ip(ip)})

    def enable_priority(self, ip, enabled):
        return self._change_rule("enable", {"ip": canonical_ip(ip), "enabled": self._enabled(enabled)})

    def settings(self, args):
        if args.keys() & {"easytier_public_enabled", "easytier_profile_id"}:
            raise FQDBError("Use the local gateway EasyTier controls to choose, join or leave a network")
        if self.owner.overlay_ip is not None and ("listen" in args or "discovery" in args):
            raise FQDBError("The isolated overlay worker owns its BT listener and discovery settings")
        if "listen" in args:
            args["listen"] = normalize_listen(args["listen"])
        if "discovery" in args and type(args["discovery"]) is not bool:
            raise FQDBError("Discovery must be boolean")
        current = self.config.read()
        engine = self.owner._engine
        network_changed = any(key in args and args[key] != current[key] for key in ("listen", "discovery"))
        if network_changed and (self.owner.easytier_hosts.has_work() or (engine is not None and engine.handles)):
            raise FQDBError("Stop active BitTorrent work before changing listen or discovery")
        result = self.config.update(**args)
        if engine is not None:
            self.apply_upload_limit(result["upload_limit"])
            native = {
                "download_rate_limit": result["download_limit"],
                "connections_limit": result["connections_limit"],
            }
            if network_changed:
                engine.discovery = result["discovery"]
                listen = native_listen_interfaces(result["listen"], engine.discovery)
                native["listen_interfaces"] = listen
                if result["listen"] != current["listen"]:
                    engine.loopback_tcp_port = None
                native.update(discovery_settings(engine.discovery, listen))
            engine.session.apply_settings(native)
        self.apply_priority()
        return result

    def close(self):
        # Release PriorityManager's session reference before closing the engine.
        self._priority = None
