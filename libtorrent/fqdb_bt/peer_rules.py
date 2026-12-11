"""Normalize peer addresses and submit share rules to the Spring policy."""

from typing import Iterable

from fqdb.backend.spring import manage


MAX_RULES = 256


def canonical_ip(value: str) -> str:
    return manage("peers.ip", {"ip": value})


def validate_rule(ip: str, level: str = "high", enabled: bool = True, note: str = "") -> dict:
    return manage("peers.priority_rule", {"ip": ip, "level": level, "enabled": enabled, "note": note})


def normalize_rules(rules: Iterable[dict]) -> list[dict]:
    return manage("peers.priority_rules", {"rules": rules})
