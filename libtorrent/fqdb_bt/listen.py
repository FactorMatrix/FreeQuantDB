"""Translate the user-facing BT bind address to libtorrent interfaces."""

from ipaddress import IPv4Address, IPv6Address, ip_address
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


def discovery_settings(enabled, listen):
    """Map listening ports only when the session permits native discovery."""
    from fqdb.backend.spring import manage

    hosts = (endpoint.rsplit(":", 1)[0].strip("[]") for endpoint in listen.split(",") if endpoint)
    return manage("bt.discovery", {"enabled": enabled, "non_loopback": enabled and any(
        not ip_address(host).is_loopback for host in hosts
    )})


def overlay_listen(address):
    """One concrete virtual address; libtorrent must let the kernel choose the port."""
    try:
        if not isinstance(address, str) or "%" in address:
            raise ValueError
        ip = ip_address(address)
        if ip.is_unspecified or ip.is_multicast or getattr(ip, "ipv4_mapped", None) is not None:
            raise ValueError
    except ValueError as exc:
        raise FQDBError("An overlay listener requires a concrete unicast IP address") from exc
    return f"{ip}:0" if ip.version == 4 else f"[{ip}]:0"
