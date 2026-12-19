"""Public priority rule validation and persistence."""

import pytest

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
