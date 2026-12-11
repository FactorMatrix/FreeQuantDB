from dataclasses import replace
from datetime import date
from pathlib import Path
from shutil import copyfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.backend.repositories import descriptor_query
from fqdb.catalog.magnet_manifest import package_path
from fqdb.demo import market_frame, market_schema
from fqdb.publish.publisher import Publisher
from fqdb.schema.registry import base_dataset
from fqdb.backend.services.core import Owner
from fqdb.util import sha256
from gateway_helpers import loopback_config
from test_magnet_minute_queries import DATASET, SYMBOL, _activate, _published
from test_magnet_web import _description, _index, _open


def _suggestions(client, dataset, frequency):
    response = client.get("/api/console/instruments", params={"dataset": dataset, "frequency": frequency})
    assert response.status_code == 200, response.text
    return response.json()


def test_lists_complete_native_symbols_without_scanning_rows(data_root, monkeypatch):
    owner = Owner(loopback_config(data_root / "SYNTHETIC-native"))
    client = _open(owner)
    try:
        days = ["2026-11-13"]
        codes = [f"{index:06d}.SZ" for index in range(1, 126)]
        schema = market_schema(days=days, symbols=codes)
        owner.store.register(schema)
        frame = market_frame(days=days, symbols=codes)
        published = Publisher(owner.store).publish(schema.id, "1d", frame)
        (entry,) = published["entries"]

        def reject_row_read(*args, **kwargs):
            pytest.fail("Native instrument metadata should not scan Parquet rows")

        with monkeypatch.context() as scoped:
            scoped.setattr(pq.ParquetFile, "iter_batches", reject_row_read)
            assert _suggestions(client, schema.id, "1d") == {"symbols": codes}
            default = client.get("/api/console/dataset", params={"dataset": schema.id, "frequency": "1d"})
            assert default.json()["symbols"] == codes[:100]

        original = owner.store.entries_by_hash

        def without_stored_symbols(identities):
            return {key: replace(value, symbols=[]) for key, value in original(identities).items()}

        monkeypatch.setattr(owner.store, "entries_by_hash", without_stored_symbols)
        assert _suggestions(client, schema.id, "1d") == {"symbols": codes}
        (owner.store.root / entry["file"]).unlink()
        assert _suggestions(client, schema.id, "1d") == {"symbols": []}
    finally:
        client.close()
        owner.close()


def test_lists_symbols_from_a_sparse_native_package_and_excludes_an_old_revision(data_root, monkeypatch):
    producer, rich = _published(data_root / "SYNTHETIC-author")
    owner = Owner(loopback_config(data_root / "SYNTHETIC-reader"))
    client = _open(owner)
    try:
        owner.store.register(base_dataset("future"))
        catalog = owner.catalogs.catalog
        catalog.import_local(producer.root / "catalog")
        source = owner.store.root / ".state/staging" / Path(rich.file).name
        copyfile(producer.root / rich.file, source)
        sparse = _activate(owner.store, source)
        assert sparse.info_hash == rich.info_hash and sparse.symbols is None

        scan = descriptor_query.wait_native_job
        scans = []

        def native_instrument_scan(operation, args):
            if operation == "descriptor.parquet_instruments":
                scans.append(args["descriptor"]["instrument"])
            return scan(operation, args)

        monkeypatch.setattr(descriptor_query, "wait_native_job", native_instrument_scan)
        assert _suggestions(client, DATASET, "1m") == {"symbols": [SYMBOL]}
        assert scans == ["instrument"]
        path = package_path(f"{DATASET}/1m", rich.period)
        payload = catalog.package_descriptor(path)
        descriptor = {
            field: payload[field]
            for field in ("start_date", "end_date", "rows", "instruments", "trading_days", "size_bytes", "daily_rows")
        }
        catalog.write_package(f"{DATASET}/1m", rich.period, descriptor | {"magnet": "magnet:?xt=urn:btih:" + "a" * 40})
        assert _suggestions(client, DATASET, "1m") == {"symbols": []}
    finally:
        client.close()
        owner.close()


def test_lists_symbols_from_a_direct_custom_copy_only_when_its_digest_matches(data_root):
    owner = Owner(loopback_config(data_root / "SYNTHETIC-direct"))
    client = _open(owner)
    try:
        dataset, frequency = "xx/asset/events", "by-event"
        scope = f"{dataset}/{frequency}"
        period = "20261118"
        local_file = owner.store.root / "data" / package_path(scope, period).removesuffix(".json")
        local_file.parent.mkdir(parents=True)
        pq.write_table(pa.table({
            "code": pa.array(["GEN-B", "GEN-A", "GEN-B"], type=pa.large_string()),
            "date": [date(2026, 11, 18)] * 3,
        }), local_file)
        catalog = owner.catalogs.catalog
        catalog.write_dataset(scope, _index(scope, ["code", "date"], "code", "date") | {"kind": "event"})
        descriptor = _description(size=local_file.stat().st_size, rows=3) | {"instruments": 2}
        catalog.write_package(scope, period, descriptor)
        assert _suggestions(client, dataset, frequency) == {"symbols": []}
        catalog.write_package(scope, period, descriptor | {"sha256": sha256(local_file)})
        assert _suggestions(client, dataset, frequency) == {"symbols": ["GEN-A", "GEN-B"]}
        catalog.write_package(scope, period, descriptor | {"sha256": "0" * 64})
        assert _suggestions(client, dataset, frequency) == {"symbols": []}
    finally:
        client.close()
        owner.close()
