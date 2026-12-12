from ipaddress import IPv4Network
from pathlib import Path
import tomllib

import pytest

from easytier_probes import _client_config as _core_config


@pytest.fixture
def hosted_profile():
    return {
        "network_name": "synthetic-local",
        "network_secret": "synthetic-sample-key",
        "auth_mode": "credential",
        "virtual_ip": "10.54.88.2/24",
        "bootstrap": ["tcp://bootstrap.example.invalid:11010"],
    }


def test_native_seed_config_exposes_only_its_bounded_destination_and_port(hosted_profile):
    subnet = IPv4Network("10.54.88.0/24")
    credential_file = Path("synthetic-credentials.json")
    document = tomllib.loads(_core_config(hosted_profile, subnet, "synthetic-host", None,
                                         seed_port=31234, credential_file=credential_file))
    assert document["network_identity"]["network_secret"] == hosted_profile["network_secret"]
    assert document["credential_file"] == str(credential_file)
    assert document["secure_mode"] == {"enabled": True}
    assert document["flags"]["no_tun"] and not document["flags"]["enable_exit_node"]
    assert document["listeners"] == [] and "socks5_proxy" not in document
    inbound, outbound, forward = document["acl"]["acl_v1"]["chains"]
    assert [chain["default_action"] for chain in (inbound, outbound, forward)] == [2, 2, 2]
    (rule,) = inbound["rules"]
    assert rule["action"] == rule["protocol"] == 1
    assert rule["destination_ips"] == ["10.54.88.2/32"]
    assert rule["source_ips"] == [str(subnet)] and rule["ports"] == ["31234"]
    assert "rules" not in forward

    idle = tomllib.loads(_core_config(hosted_profile, subnet, "synthetic-host", None,
                                     credential_file=credential_file))
    assert all(chain["default_action"] == 2 and "rules" not in chain for chain in idle["acl"]["acl_v1"]["chains"])
