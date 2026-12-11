"""Catalog magnet identities are parsed in one Java batch."""
from datetime import date, timedelta
import base64
from urllib.parse import quote

import libtorrent as lt
import pytest

from fqdb.catalog.magnet_manifest import package_input, validate_packages
from fqdb.bt.torrents import magnet_hash
from bt_peer_fixtures import parse_magnet
from fqdb.util import FQDBError


def test_large_catalog_validates_magnets_without_python_native_parsing(monkeypatch):
    def unexpected_python_parse(*args, **kwargs):
        raise AssertionError("Catalog magnet parsing must stay in the Java batch")

    monkeypatch.setattr(lt, "parse_magnet_uri", unexpected_python_parse)
    items = []
    for index in range(10_000):
        current = date(2000, 1, 1) + timedelta(days=index)
        day = current.isoformat()
        path = current.strftime("cn/stock/base/1d/%Y/%m/%Y%m%d.parquet.json")
        body = {"start_date": day, "end_date": day, "rows": 1, "instruments": 1,
                "trading_days": 1, "size_bytes": 1, "daily_rows": {day: 1},
                "magnet": f"magnet:?xt=urn:btih:{index + 1:040x}"}
        items.append(package_input(path, body, required=True))
    results = validate_packages(items)
    assert len(results) == 10_000
    assert all(error is None and row["info_hash"] == f"{index + 1:040x}"
               for index, (row, error) in enumerate(results))


def test_java_magnet_parser_accepts_equivalent_topics_and_rejects_conflicts():
    identity = "ab" * 20
    encoded = base64.b32encode(bytes.fromhex(identity)).decode("ascii")
    source = f" \nMAGNET:?xt={quote('urn:btih:' + identity)}&tr=udp%3A%2F%2F127.0.0.1%3A9001&xt.1=URN:BTIH:{encoded}"
    assert magnet_hash(source) == identity
    assert str(parse_magnet(source).info_hashes.v1) == identity
    with pytest.raises(FQDBError, match="unambiguous"):
        magnet_hash(source + "&xt.2=urn:btih:" + "cd" * 20)
    with pytest.raises(FQDBError, match="v1"):
        magnet_hash(source + "&xt=urn:btmh:1220" + "ab" * 32)
