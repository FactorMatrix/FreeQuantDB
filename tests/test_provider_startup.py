"""Explicit one-click sharing prepares actual, isolated synthetic local packages."""

import time

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import fqdb
from fqdb.bt.torrents import create_metadata, torrent_cache_path
from bt_peer_fixtures import validate_daily
from fqdb.catalog.magnet import SCHEMA_VERSION, MagnetCatalog
from fqdb.config import Config
from fqdb.demo import market_frame, market_schema
from fqdb.publish.paths import immutable_file
from fqdb.schema.market import arrow_schema
from workbench_http import Resident
from fqdb.service.client import Client
from fqdb.backend.repositories.metadata import Store


def wait_for(predicate, timeout=15):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(0.1)
    raise AssertionError("Synthetic provider transition timed out")


def test_python_empty_root_releases_provider_without_stopping_workbench(data_root):
    fqdb.init(data_root)
    result = fqdb.provider.run()
    assert result["provider"] is False
    assert result["provision"]["status"] == "no_data"
    client = Client(data_root)
    try:
        status = client.get("/api/status")
        assert not status["transfers"] and not status["provider_parent_pid"]
    finally:
        client.call("shutdown")


def raw_parquet(root, *, frequency="1d", confirmed=True):
    config = Config(root).ensure()
    store = Store(config.root)
    schema = market_schema("future" if frequency == "1m" else "stock", days=["2026-11-13"])
    schema.units_confirmed = confirmed
    store.register(schema)
    frame = market_frame(schema.asset, frequency, days=["2026-11-13"])
    frame = frame.sort_values(["instrument", "trading_date" if frequency == "1d" else "datetime"])
    path = root / "data" / schema.id / frequency / "2026/11/20261113.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.Table.from_pandas(frame, schema=arrow_schema(schema, frequency), preserve_index=False),
        path,
        compression="zstd",
    )
    return store, schema, path


def describe_package(root, schema, path, *, frequency="1d", magnet=None):
    concrete = schema.for_frequency(frequency)
    instrument, time_column = concrete.primary_key
    content = pq.read_table(path, columns=[instrument])
    package = {
        "start_date": "2026-11-13",
        "end_date": "2026-11-13",
        "rows": len(content),
        "instruments": len(content[instrument].unique()),
        "trading_days": 1,
        "size_bytes": path.stat().st_size,
        "daily_rows": {"2026-11-13": len(content)},
    }
    if magnet:
        package["magnet"] = magnet
    MagnetCatalog(root).write_publication(
        f"{schema.id}/{frequency}",
        {
            "schema_version": SCHEMA_VERSION,
            "name": schema.id,
            "fields": list(concrete.fields),
            "instrument_column": instrument,
            "time_column": time_column,
        },
        path.stem,
        package,
    )


def test_canonical_daily_bytes_with_catalog_magnet_can_join_its_swarm(data_root):
    store, schema, path = raw_parquet(data_root)
    identity, _ = create_metadata(path)
    describe_package(data_root, schema, path, magnet=f"magnet:?xt=urn:btih:{identity}")
    original = path.read_bytes()
    owner = Resident(Config(data_root))
    try:
        result = owner.client.call("provider_start", {})
        assert result["provider"] is True
        assert result["provision"]["eligible"] == result["provision"]["prepared"] == 1
        assert path.read_bytes() == original
        entry = store.active()[0][0]
        assert entry.info_hash == identity and entry.sha256 is None
        assert immutable_file(data_root, entry).read_bytes() == original
        validate_daily(torrent_cache_path(data_root, entry).read_bytes(), entry, data_root)
    finally:
        owner.close()


@pytest.mark.parametrize(
    "frequency,confirmed",
    [
        ("1d", False),
        ("1m", True),
    ],
)
def test_local_catalog_without_magnet_stays_local_only(data_root, frequency, confirmed):
    store, schema, path = raw_parquet(data_root, frequency=frequency, confirmed=confirmed)
    describe_package(data_root, schema, path, frequency=frequency)
    original = path.read_bytes()
    owner = Resident(Config(data_root))
    try:
        result = owner.client.call("provider_start", {})
        assert result["provider"] is False and result["provision"]["status"] == "no_data"
        assert MagnetCatalog(data_root).scan()["packages"][0]["magnet_status"] == "missing"
        assert store.entries() == [] and path.read_bytes() == original
    finally:
        owner.close()


def test_unknown_non_zstd_data_is_not_silently_repacked(data_root):
    store, _, path = raw_parquet(data_root)
    table = pq.read_table(path)
    pq.write_table(table, path, compression="snappy")
    original = path.read_bytes()
    owner = Resident(Config(data_root))
    try:
        result = owner.client.call("provider_start", {})
        assert result["provider"] is False and result["provision"]["status"] == "no_data"
        assert store.entries() == [] and path.read_bytes() == original
    finally:
        owner.close()


def test_missing_foreign_piece_parameters_never_create_a_replacement_swarm(data_root):
    store, schema, path = raw_parquet(data_root)
    identity, _ = create_metadata(path, piece_size=64 * 1024)
    assert identity != create_metadata(path)[0]
    describe_package(data_root, schema, path, magnet=f"magnet:?xt=urn:btih:{identity}")
    original = path.read_bytes()
    owner = Resident(Config(data_root))
    try:
        result = owner.client.call("provider_start", {})
        assert result["provider"] is False
        assert any(i["reason"] == "missing_torrent_metadata" for i in result["provision"]["issues"])
        assert store.entries() == [] and path.read_bytes() == original
        assert not list((data_root / ".state").rglob("*.torrent"))
    finally:
        owner.close()
