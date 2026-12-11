"""Normalize peer addresses and submit share rules to the Spring policy."""

from ipaddress import ip_address
from typing import Iterable

from fqdb.backend.spring import manage
from ..util import FQDBError


MAX_RULES = 256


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
