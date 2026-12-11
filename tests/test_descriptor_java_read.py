"""Read an independently defined, verified catalog describes a native Java Parquet query."""

import csv
from io import StringIO
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from fqdb.backend.services.core import Owner
from fqdb.catalog.magnet_manifest import package_path
from fqdb.util import sha256
from gateway_helpers import loopback_config
from test_magnet_web import _description, _index, _open


def test_descriptor_java_page_uses_local_time_and_preserves_projected_value_types(data_root):
    owner = Owner(loopback_config(data_root / "SYNTHETIC-descriptor-java"))
    client = _open(owner)
    try:
        dataset, frequency = "xx/research/events", "by-event"
        scope = f"{dataset}/{frequency}"
        date, period = "2026-11-18", "20261118"
        package = owner.store.root / "data" / package_path(scope, period).removesuffix(".json")
        package.parent.mkdir(parents=True)
        fields = {
            "code": pa.array(["SYNTH-A", "SYNTH-B", "SYNTH-A"], type=pa.large_string()),
            "reported": pa.array(
                [datetime(2026, 11, 18, 0, i, tzinfo=ZoneInfo("Asia/Tokyo")) for i in (1, 2, 3)],
                type=pa.timestamp("us", tz="Asia/Tokyo"),
            ),
            "amount": pa.array([Decimal("1.20"), None, Decimal("-1.20")], type=pa.decimal128(14, 2)),
            "integer": pa.array([2**53, 1, 2], type=pa.int64()),
            "attachments": pa.array([[b"\x00\x01", None], None, []], type=pa.list_(pa.binary())),
            "metadata": pa.array([{"reviewed": True}, None, {"reviewed": False}],
                                 type=pa.struct([("reviewed", pa.bool_())])),
        }
        pq.write_table(pa.table(fields), package, row_group_size=2)
        catalog = owner.catalogs.catalog
        catalog.write_dataset(scope, _index(scope, list(fields), "code", "reported") | {"kind": "event"})
        catalog.write_package(scope, period, _description(size=package.stat().st_size, rows=3) |
                              {"sha256": sha256(package), "instruments": 2})
        query = {"dataset": dataset, "frequency": frequency, "start_date": date, "end_date": date,
                 "start_time": "2026-11-17T15:01:00Z", "end_time": "2026-11-17T15:03:00Z",
                 "instruments": ["SYNTH-A"], "limit": 1,
                 "fields": ["reported", "integer", "attachments", "amount", "metadata"]}
        details = client.get("/api/console/dataset", params={"dataset": dataset, "frequency": frequency})
        assert details.status_code == 200, details.text
        assert details.json()["schema"]["fields"] == {name: str(values.type) for name, values in fields.items()}
        first = client.post("/api/query", json=query)
        assert first.status_code == 200, first.text
        assert first.json()["records"] == [{
            "reported": "2026-11-18T00:01:00+09:00", "integer": str(2**53), "attachments": ["base64:AAE=", None],
            "amount": "1.20", "metadata": {"reviewed": True},
        }]
        assert first.json()["next_offset"] == 1
        second = client.post("/api/query", json=query | {"offset": 1})
        assert second.status_code == 200, second.text
        assert second.json()["records"] == [{
            "reported": "2026-11-18T00:03:00+09:00", "integer": 2, "attachments": [],
            "amount": "-1.20", "metadata": {"reviewed": False},
        }]
        assert second.json()["next_offset"] is None
        exported = client.post("/api/query", json=query | {"export": True})
        assert exported.status_code == 200, exported.text
        header, row = list(csv.reader(StringIO(exported.text)))
        assert header == query["fields"]
        assert row == ["2026-11-18T00:01:00+09:00", str(2**53), '["base64:AAE=", null]', "1.20", '{"reviewed": true}']

    finally:
        client.close()
        owner.close()


def test_descriptor_schema_reads_plain_parquet_without_arrow_metadata(data_root):
    owner = Owner(loopback_config(data_root / "SYNTHETIC-plain-parquet"))
    client = _open(owner)
    try:
        dataset, frequency = "xx/research/events", "by-event"
        scope = f"{dataset}/{frequency}"
        period = "20261118"
        package = owner.store.root / "data" / package_path(scope, period).removesuffix(".json")
        package.parent.mkdir(parents=True)
        table = pa.table({
            "code": ["SYNTH-A"],
            "reported": pa.array([datetime(2026, 11, 18, tzinfo=ZoneInfo("UTC"))], type=pa.timestamp("us", tz="UTC")),
            "score": pa.array([4], type=pa.int32()),
        })
        pq.write_table(table, package, store_schema=False)
        assert b"ARROW:schema" not in (pq.read_metadata(package).metadata or {})
        catalog = owner.catalogs.catalog
        catalog.write_dataset(scope, _index(scope, table.column_names, "code", "reported") | {"kind": "event"})
        catalog.write_package(scope, period, _description(size=package.stat().st_size) | {"sha256": sha256(package)})
        result = client.get("/api/console/dataset", params={"dataset": dataset, "frequency": frequency})
        assert result.status_code == 200, result.text
        schema = result.json()["schema"]
        assert schema["query_supported"] and schema["time_filter_supported"] and schema["timezone"] == "UTC"
        assert schema["fields"] == {field.name: str(field.type) for field in table.schema}
    finally:
        client.close()
        owner.close()
