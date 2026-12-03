"""Translate the user-facing BT bind address to libtorrent interfaces."""

from ipaddress import IPv4Address, IPv6Address
import re

from ..util import FQDBError


def normalize_listen(value):
    message = "BT listen address must be IPv4:PORT or [IPv6]:PORT, with a port from 0 to 65535"
    if not isinstance(value, str):
        raise FQDBError(message)
    match = re.fullmatch(r"(?:([0-9.]+)|\[([0-9a-fA-F:.]+)\]):([0-9]{1,5})", value)
    if match is None or int(match[3]) > 65535:
        raise FQDBError(message)
    port = int(match[3])
    try:
        if match[1] is not None:
            return f"{IPv4Address(match[1])}:{port}"
        return f"[{IPv6Address(match[2])}]:{port}"
    except ValueError as exc:
        raise FQDBError(message) from exc


def native_listen_interfaces(address, discovery):
    """Expand the default wildcard for public discovery; preserve specific binds."""
    host, _, port = address.rpartition(":")
    if discovery and host == "0.0.0.0":
        return f"{address},[::]:{port}"
    return address
