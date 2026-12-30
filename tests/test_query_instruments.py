from database_helpers import database_connection
from datetime import date
from pathlib import Path
from shutil import copyfile

import pyarrow as pa
import pyarrow.parquet as pq

from fqdb.catalog.magnet_manifest import package_path
from fqdb.demo import market_frame, market_schema
from fqdb.publish.publisher import Publisher
from fqdb.schema.registry import base_dataset
from workbench_http import Resident
from fqdb.util import sha256
from gateway_helpers import loopback_config
from test_magnet_minute_queries import DATASET, SYMBOL, _activate, _published
from test_magnet_web import _description, _index, _open


def _suggestions(client, dataset, frequency):
    from fqdb.backend.spring import wait_native_job
    from fqdb.catalog.magnet import default_catalog_source
    from fqdb.catalog.remote import source_root

    # Measure direct scan count before the HTTP request populates the persistent cache.
    direct = wait_native_job("workbench.instruments", {
        "root": str(client.test_root), "readonly": True, "authorized": [],
        "primary": source_root(default_catalog_source()), "scope": f"{dataset}/{frequency}",
    })
    response = client.get("/api/console/instruments", params={"scope": f"{dataset}/{frequency}"})
    assert response.status_code == 200, response.text
    assert direct["value"] == response.json()
    client.scan_counts.append(direct["rowsScannedFiles"])
    return response.json()


def test_lists_complete_native_symbols_without_scanning_rows(data_root, monkeypatch):
    owner = Resident(loopback_config(data_root / "SYNTHETIC-native"))
    client = _open(owner)
    client.test_root = owner.store.root
    client.scan_counts = []
    try:
        days = ["2026-11-13"]
        codes = [f"{index:06d}.SZ" for index in range(1, 126)]
        schema = market_schema(days=days, symbols=codes)
        owner.store.register(schema)
        frame = market_frame(days=days, symbols=codes)
        published = Publisher(owner.store).publish(f"{schema.id}/1d", frame)
        (entry,) = published["entries"]

        scans = client.scan_counts
        assert _suggestions(client, schema.id, "1d") == {"symbols": codes}
        assert scans == [0]
        default = client.get("/api/console/dataset", params={"scope": f"{schema.id}/1d"})
        assert default.json()["symbols"] == codes[:100]

        with database_connection(owner.store) as db:
            db.execute("UPDATE entries SET body=json_set(body,'$.symbols',json('[]')) WHERE hash=?", (entry["info_hash"],))
        assert _suggestions(client, schema.id, "1d") == {"symbols": codes}
        assert scans == [0, 1]
        (owner.store.root / entry["file"]).unlink()
        assert _suggestions(client, schema.id, "1d") == {"symbols": []}
    finally:
        client.close()
        owner.close()


def test_lists_symbols_from_a_sparse_native_package_and_excludes_an_old_revision(data_root, monkeypatch):
    producer, rich = _published(data_root / "SYNTHETIC-author")
    owner = Resident(loopback_config(data_root / "SYNTHETIC-reader"))
    client = _open(owner)
    client.test_root = owner.store.root
    client.scan_counts = []
    try:
        owner.store.register(base_dataset("future"))
        catalog = owner.catalog
        catalog.import_local(producer.root / "catalog")
        source = owner.store.root / ".state/staging" / Path(rich.file).name
        copyfile(producer.root / rich.file, source)
        sparse = _activate(owner.store, source)
        assert sparse.info_hash == rich.info_hash and sparse.symbols is None

        scans = client.scan_counts
        assert _suggestions(client, DATASET, "1m") == {"symbols": [SYMBOL]}
        assert scans == [1]
        path = package_path(f"{DATASET}/1m", rich.period)
        payload = catalog.package_descriptor(path)
        descriptor = {
            field: payload[field]
            for field in ("start_date", "end_date", "rows", "instruments", "data_days", "size_bytes", "daily_rows")
        }
        catalog.write_package(f"{DATASET}/1m", rich.period, descriptor | {"magnet": "magnet:?xt=urn:btih:" + "a" * 40})
        assert _suggestions(client, DATASET, "1m") == {"symbols": []}
    finally:
        client.close()
        owner.close()


def test_lists_symbols_from_a_direct_custom_copy_only_when_its_digest_matches(data_root):
    owner = Resident(loopback_config(data_root / "SYNTHETIC-direct"))
    client = _open(owner)
    client.test_root = owner.store.root
    client.scan_counts = []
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
        catalog = owner.catalog
        catalog.write_dataset(scope, _index(scope, ["code", "date"], "code", "date") | {"kind": "event"})
        descriptor = _description(size=local_file.stat().st_size, rows=3) | {"instruments": 2}
        catalog.write_package(scope, period, descriptor)
        assert _suggestions(client, dataset, frequency) == {"symbols": []}
        client.post("/api/action/catalog_check", json={}).raise_for_status()
        catalog.write_package(scope, period, descriptor | {"sha256": sha256(local_file)})
        assert _suggestions(client, dataset, frequency) == {"symbols": ["GEN-A", "GEN-B"]}
        client.post("/api/action/catalog_check", json={}).raise_for_status()
        catalog.write_package(scope, period, descriptor | {"sha256": "0" * 64})
        assert _suggestions(client, dataset, frequency) == {"symbols": []}
    finally:
        client.close()
        owner.close()
