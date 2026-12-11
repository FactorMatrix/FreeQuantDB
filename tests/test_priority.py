"""Public priority rule validation and persistence."""

import pytest

from fqdb.backend.services.core import Owner
from fqdb.config import Config
from fqdb.bt.peer_rules import MAX_RULES, canonical_ip, normalize_rules
from fqdb.util import FQDBError


@pytest.mark.parametrize("value", ["host.example", "127.0.0.1:42", "192.0.2.0/24", "fe80::1%eth0", "", None])
def test_priority_rejects_non_ip(value):
    with pytest.raises(FQDBError):
        canonical_ip(value)


def test_priority_rule_validation_and_ipv6():
    assert canonical_ip(" 2001:0db8::1 ") == "2001:db8::1"
    assert canonical_ip("::ffff:192.0.2.1") == "192.0.2.1"
    for rules in (
        [{"ip": "192.0.2.1", "level": "urgent"}],
        [{"ip": "192.0.2.1", "enabled": "false"}],
        [{"ip": "192.0.2.1", "note": "x" * 241}],
        [{"ip": "192.0.2.1", "unknown": True}],
        [{}],
        [{"ip": "192.0.2.1"}, {"ip": "::ffff:192.0.2.1"}],
        [{"ip": f"2001:db8::{i:x}"} for i in range(MAX_RULES + 1)],
    ):
        with pytest.raises(FQDBError):
            normalize_rules(rules)


def test_priority_persistence_round_trip_and_rejected_edit_is_atomic(data_root):
    owner = Owner(Config(data_root))
    owner.config.update(listen="127.0.0.1:0", discovery=False, upload_limit=123456)
    first = owner.peers.set_priority("2001:db8::2", enabled=False, note="synthetic")
    assert first["rules"][0]["state"] == "inactive"
    owner.peers.set_priority("192.0.2.3")
    baseline = owner.config.read()["priority_rules"]
    with pytest.raises(FQDBError):
        owner.peers.set_priority("example.org")
    assert owner.config.read()["priority_rules"] == baseline
    assert Owner(Config(data_root)).config.read()["priority_rules"] == baseline
    try:
        status = owner.engine.priority.status()
        assert status["global_upload_limit"] == 123456
        rules = {rule["ip"]: rule for rule in status["rules"]}
        assert rules["2001:db8::2"]["state"] == "disabled"
        assert rules["192.0.2.3"]["state"] == "waiting_connection"
        assert rules["192.0.2.3"]["native_upload_priority"] == 8
        first_class = status["high_class_id"]
        for index in range(1, 41):
            status = owner.engine.priority.apply([{"ip": f"2001:db8::{index:x}"}])
            assert status["high_class_id"] == first_class
        assert owner.engine.priority.apply([])["rules"] == []
    finally:
        owner.close()
