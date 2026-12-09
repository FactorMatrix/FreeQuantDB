"""Native IP-based upload scheduling, without per-IP bandwidth guarantees.

One shared high-priority peer class is reused for every high rule. The IP class
filter affects new connections only; already observed connections retain their
previous assignment and are explicitly reported as needing reconnection.

References: libtorrent 2.0.11's peer-class APIs, whose Python binding exposes
get_peer_class/set_peer_class as dicts and does not expose per-peer class IDs.
"""

from __future__ import annotations

from ipaddress import ip_address
from typing import Iterable

import libtorrent as lt

from fqdb.backend.spring import manage
from ..util import FQDBError

MAX_RULES = 256
HIGH_PRIORITY = 8
NORMAL_PRIORITY = 1


def canonical_ip(value: str) -> str:
    if not isinstance(value, str) or "%" in value:
        raise FQDBError("Target must be an IPv4 or IPv6 address without a zone or port")
    try:
        address = ip_address(value.strip())
    except ValueError as exc:
        raise FQDBError("Target must be an IPv4 or IPv6 address, not a host name or network") from exc
    return str(getattr(address, "ipv4_mapped", None) or address)


def validate_rule(ip: str, level: str = "high", enabled: bool = True, note: str = "") -> dict:
    return manage("peers.priority_rule", {"ip": canonical_ip(ip), "level": level, "enabled": enabled, "note": note})


def normalize_rules(rules: Iterable[dict]) -> list[dict]:
    if not isinstance(rules, (list, tuple)):
        raise FQDBError(f"At most {MAX_RULES} IP priority rules are supported")
    canonical = [
        rule | {"ip": canonical_ip(rule["ip"])} if isinstance(rule, dict) and "ip" in rule else rule
        for rule in rules
    ]
    return manage("peers.priority_rules", {"rules": canonical})


class PriorityManager:
    """Own the FQDB peer-class IP mapping for one existing libtorrent session.

    The caller persists ``rules`` and owns the session, including its global
    upload limit. This object never changes that limit, forces disconnections,
    opens another session or applies per-IP rate caps.
    """

    def __init__(self, session, rules=(), upload_limit: int | None = None):
        normalized = normalize_rules(rules)
        if upload_limit is not None and (type(upload_limit) is not int or upload_limit < 0):
            raise FQDBError("Global upload limit must be a nonnegative integer")
        self.session = session
        self.rules: list[dict] = []
        self.requested_upload_limit = upload_limit
        self._assignments: dict[tuple, str] = {}
        self._levels = {}
        self._high_class = int(session.create_peer_class("fqdb-high-upload"))
        if self._high_class >= 32:
            session.delete_peer_class(self._high_class)
            raise FQDBError("No peer-class bit available for IP mapping; libtorrent supports IDs 0–31")
        info = session.get_peer_class(self._high_class)
        info["upload_priority"] = HIGH_PRIORITY
        info["download_priority"] = NORMAL_PRIORITY
        info["upload_limit"] = 0
        info["download_limit"] = 0
        self.session.set_peer_class(self._high_class, info)
        self._filter = None
        self._apply(normalized, upload_limit)

    @property
    def class_id(self):
        return self._high_class

    @staticmethod
    def validate_rule(ip, level="high", enabled=True, note=""):
        return validate_rule(ip, level, enabled, note)

    @staticmethod
    def normalize_rules(rules):
        return normalize_rules(rules)

    def _level(self, ip):
        return self._levels.get(ip, "normal")

    def _peers(self, handles=None):
        if handles is None:
            handles = self.session.get_torrents()
        elif isinstance(handles, dict):
            handles = handles.values()
        peers = []
        for handle in list(handles):
            if not handle.is_valid():
                continue
            try:
                identity = str(handle.info_hashes().v1)
                for peer in handle.get_peer_info():
                    if peer.flags & (lt.peer_info.connecting | lt.peer_info.handshake):
                        continue
                    ip = canonical_ip(peer.ip[0])
                    endpoint = tuple(peer.ip)
                    # 2.0 exposes a tuple; 2.1 exposes the same endpoint via a method.
                    local_endpoint = peer.local_endpoint
                    local = tuple(local_endpoint() if callable(local_endpoint) else local_endpoint)
                    key = (identity, endpoint, local, str(peer.pid))
                    peers.append((key, ip, peer))
            except (RuntimeError, ValueError):
                # A handle may be removed asynchronously between validity and read.
                continue
        return peers

    def apply(self, rules, upload_limit=None):
        normalized = normalize_rules(rules)
        if upload_limit is not None and (type(upload_limit) is not int or upload_limit < 0):
            raise FQDBError("Global upload limit must be a nonnegative integer")
        return self._apply(normalized, upload_limit)

    def _apply(self, normalized, upload_limit):
        previous = self._levels
        # Observe current assignments before changing the filter. Native filter
        # updates do not retroactively reclassify these connections.
        for key, ip, _ in self._peers():
            self._assignments.setdefault(key, self._level(ip))
        self.rules = normalized
        self._levels = manage("peers.priority_levels", {"rules": self.rules})
        if upload_limit is not None:
            self.requested_upload_limit = upload_limit
        mapping = lt.ip_filter()
        # Keep every connection under the user's original global limiter. Do
        # not exempt private/loopback addresses or modify the TCP type filter.
        global_mask = 1 << int(self.session.global_peer_class_id)
        mapping.add_rule("0.0.0.0", "255.255.255.255", global_mask)
        mapping.add_rule("::", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", global_mask)
        for rule in normalized:
            if rule["enabled"] and rule["level"] == "high":
                mapping.add_rule(rule["ip"], rule["ip"], global_mask | (1 << self._high_class))
        self.session.set_peer_class_filter(mapping)
        self._filter = mapping
        # A synchronous barrier also covers connections that raced the filter
        # update; conservatively retain their old assignment until reconnect.
        self.session.get_settings()
        for key, ip, _ in self._peers():
            self._assignments.setdefault(key, previous.get(ip, "normal"))
        return self.status()

    def status(self, handles=None):
        peers = self._peers(handles)
        # A caller may show only selected torrents. Do not forget the previous
        # class of another still-connected torrent while filtering the view.
        live = {key for key, _, _ in (self._peers() if handles is not None else peers)}
        self._assignments = {key: level for key, level in self._assignments.items() if key in live}
        connections = []
        for key, ip, peer in peers:
            assigned = self._assignments.setdefault(key, self._level(ip))
            connections.append({
                "ip": ip,
                "endpoint": list(peer.ip),
                "assigned_level": assigned,
                "upload_rate": int(peer.payload_up_speed),
                "uploaded": int(peer.total_upload),
            })
        native = self.session.get_settings()
        upload_limit = int(native.get("upload_rate_limit", 0))
        local_bypass = bool(native.get("ignore_limits_on_local_network", False))
        rules = []
        for rule in self.rules:
            local_exception = local_bypass and (
                ip_address(rule["ip"]).is_private or ip_address(rule["ip"]).is_loopback
            )
            rules.append(
                rule
                | {
                    "local_exception": local_exception,
                    "class_id": self._high_class
                    if rule["level"] == "high"
                    else int(self.session.global_peer_class_id),
                    "class_mask": int(self._filter.access(rule["ip"])),
                    "native_upload_priority": self.session.get_peer_class(self._high_class)["upload_priority"]
                    if rule["level"] == "high"
                    else self.session.get_peer_class(self.session.global_peer_class_id)["upload_priority"],
                }
            )
        projection = manage("peers.priority_view", {
            "active": True, "rules": rules, "connections": connections, "global_upload_limit": upload_limit,
        })
        return projection | {
            "high_class_id": self._high_class,
            "high_upload_priority": int(self.session.get_peer_class(self._high_class)["upload_priority"]),
            "normal_upload_priority": int(
                self.session.get_peer_class(self.session.global_peer_class_id)["upload_priority"]
            ),
            "note": "Relative native scheduling only under rate limiting; no guaranteed speed or ratio. IP is not identity.",
        }
