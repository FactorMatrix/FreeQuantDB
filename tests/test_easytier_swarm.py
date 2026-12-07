from ipaddress import IPv4Address, IPv4Network

import pytest

from fqdb.easytier_swarm import _route_endpoints
from fqdb.util import FQDBError


SUBNET = IPv4Network("10.189.0.0/16")
LOCAL = IPv4Address("10.189.0.2")


def _route(ip, hostname="fqdb-bt-v1-35173", path_len=1):
    return {"ipv4": ip, "hostname": hostname, "path_len": path_len}


def test_discovery_accepts_only_valid_bt_announcements_on_the_overlay():
    routes = [
        _route("10.189.0.2/16", path_len=0),
        _route("10.189.0.3/16", path_len=2),
        _route("10.189.0.4/16", "fqdb-bt-v1-47200"),
        _route("10.189.0.4/16", "fqdb-bt-v1-12345", path_len=2),
        _route("10.189.0.5/16", "fqdb-bt-v1-65536"),
        _route("10.189.0.6/16", "fqdb-bt-v1-0"),
        _route("10.189.0.7/16", "ordinary-host"),
        _route("10.189.0.8/24"),
        _route("10.189.255.255/16"),
        _route("127.0.0.1/16"),
        _route("fd01::2/16"),
        _route("not-a-route"),
        None,
    ]
    assert _route_endpoints(routes, SUBNET, LOCAL) == (("10.189.0.4", 47200), ("10.189.0.3", 35173))


def test_public_peer_count_is_bounded_and_local_address_collision_stops_the_instance():
    routes = [_route(f"10.189.1.{i}/16") for i in range(1, 101)]
    assert len(_route_endpoints(routes, SUBNET, LOCAL)) == 32
    routes.append(_route("10.189.0.2/16", "other-host"))
    with pytest.raises(FQDBError, match="collision"):
        _route_endpoints(routes, SUBNET, LOCAL)


def test_own_previous_dhcp_route_is_ignored_during_handover():
    earlier = "fqdb-join-1234567890abcdef"
    routes = [_route("10.189.0.2/16", earlier, path_len=2), _route("10.189.0.3/16")]
    assert _route_endpoints(routes, SUBNET, LOCAL, earlier) == (("10.189.0.3", 35173),)
