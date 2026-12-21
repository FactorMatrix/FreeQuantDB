from database_helpers import database_connection
import csv
from datetime import datetime
from io import StringIO
import json
from pathlib import Path
import shutil

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.bt.torrents import create_metadata, torrent_cache_path
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.catalog.models import Entry
from fqdb.demo import market_frame, market_schema
from fqdb.publish.publisher import Publisher
from fqdb.schema.market import arrow_schema, market_fields
from fqdb.backend.repositories.metadata import Store
from workbench_http import Resident, accept_fixture
from fqdb.util import atomic_bytes
from gateway_helpers import loopback_config
from fqdb.catalog import magnet
from test_magnet_web import _index, _open


SYMBOLS = ["000100.SZ", "600000.SH"]
DATASET = "cn/stock/base"


@pytest.fixture
def query_client(data_root):
    owner = Resident(loopback_config(data_root / "SYNTHETIC-query"))
    client = _open(owner)
    try:
        yield client, owner
    finally:
        client.close()
        owner.close()


def request(client, **query):
    response = client.post("/api/query", json={"dataset": DATASET, "frequency": "1d"} | query)
    assert response.status_code == 200, response.text
    return response


def test_blank_instrument_request_reads_only_the_projected_page(query_client, monkeypatch):
    client, owner = query_client
    days = ["2026-11-12", "2026-11-13", "2026-11-16"]
    schema = market_schema(days=days, symbols=SYMBOLS)
    owner.store.register(schema)
    Publisher(owner.store).publish(DATASET, "1d", market_frame(days=days, symbols=SYMBOLS))

    native_request = magnet.wait_native_job

    def no_python_query(operation, args):
        assert operation != "workbench.query", "HTTP queries must stay in Spring"
        return native_request(operation, args)

    monkeypatch.setattr(magnet, "wait_native_job", no_python_query)

    def checked_page(**options):
        page = request(client, **options).json()
        direct = native_request("workbench.query", {
            "root": str(owner.store.root), "readonly": True, "authorized": [],
            "primary": magnet.source_root(magnet.default_catalog_source()),
            "query": {"dataset": DATASET, "frequency": "1d", "offset": 0, "export": False} | options,
        })
        assert direct["value"] == page
        assert (direct["projection"], direct["rowsRead"], direct["groupsRead"]) == (fields, 2, 1)
        return page

    fields = ["close", "trading_date"]
    options = {"start_date": days[0], "end_date": days[-1], "fields": fields, "limit": 1}
    first = checked_page(**options)
    assert first["next_offset"] == 1 and len(first["records"]) == 1
    assert list(first["records"][0]) == fields
    assert first["records"][0]["trading_date"].startswith(days[0])
    assert len(first["metadata"]["selected_sources"]) == len(days)
    assert first["metadata"]["record_audit"] == "not_run" and "record_gaps" not in first["metadata"]

    last = checked_page(**options, instruments=[], offset=5)
    assert last["next_offset"] is None and len(last["records"]) == 1
    assert last["records"][0]["trading_date"].startswith(days[-1])

    selected = request(client, **options, instruments=[SYMBOLS[0]]).json()
    assert selected["records"] == first["records"]
    assert selected["metadata"]["record_gaps"] == [] and "record_audit" not in selected["metadata"]


def test_blank_minute_request_applies_timezone_bounds_across_pages_and_csv(query_client):
    client, owner = query_client
    [day] = days = ["2026-11-13"]
    schema = market_schema(days=days, frequency="1m", symbols=SYMBOLS, rows_per_day=3)
    owner.store.register(schema)
    Publisher(owner.store).publish(
        DATASET, "1m", market_frame(frequency="1m", days=days, symbols=SYMBOLS, n=3),
    )
    options = {
        "frequency": "1m", "start_date": day, "end_date": day, "instruments": None,
        "fields": ["close", "instrument"], "limit": 1,
        "start_time": "2026-11-13T01:31:00.000000001Z", "end_time": "2026-11-13T03:32:00+02:00",
    }
    first = request(client, **options).json()
    assert first["records"] == [{"close": 10.501, "instrument": SYMBOLS[0]}]
    assert first["next_offset"] == 1
    last = request(client, **options, offset=first["next_offset"]).json()
    assert last["records"] == [{"close": 10.501, "instrument": SYMBOLS[1]}]
    assert last["next_offset"] is None
    export = request(client, **options, offset=1, export=True)
    assert export.headers["content-disposition"] == 'attachment; filename="data.csv"'
    direct = magnet.wait_native_job("workbench.query", {
        "root": str(owner.store.root), "readonly": True, "authorized": [],
        "primary": magnet.source_root(magnet.default_catalog_source()),
        "query": options | {"dataset": DATASET, "offset": 1, "export": True},
    })
    assert direct["value"] == export.text
    assert list(csv.reader(StringIO(export.text))) == [["close", "instrument"], ["10.501", SYMBOLS[1]]]


def _prepare_legacy_stock_reader(data_root):
    days = ["2026-11-13", "2026-11-17"]
    daily_fields = market_fields("1d", price_limits=True)
    schema = market_schema(days=days, symbols=SYMBOLS).with_catalog_fields("1d", list(daily_fields))
    producer = Store(loopback_config(data_root / "SYNTHETIC-producer").root)
    producer.register(schema)
    config = loopback_config(data_root / "SYNTHETIC-legacy-reader")
    receiver = Store(config.root)
    payloads = {
        "1d": market_frame(days=days, symbols=SYMBOLS).assign(limit_up=11.0, limit_down=9.0),
        "1m": market_frame(frequency="1m", days=days, symbols=SYMBOLS),
    }
    for frequency, frame in payloads.items():
        result = Publisher(producer).publish(DATASET, frequency, frame, granularity="month", period="202611")
        source = Entry(**result["entries"][0])
        incoming = receiver.root / ".state/staging" / frequency / Path(source.file).name
        incoming.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(producer.root / source.file, incoming)
        identity, metadata = create_metadata(incoming)
        assert identity == source.info_hash
        entry = Entry.from_magnet(DATASET, frequency, "202611", "magnet:?xt=urn:btih:" + identity)
        atomic_bytes(torrent_cache_path(receiver.root, entry), metadata)
        assert accept_fixture(receiver, entry, incoming).sparse
    MagnetCatalog(receiver.root).import_local(producer.root / "catalog")

    # The receiver already has current packages and a customized legacy registry before startup.
    old_body = schema.to_dict()
    old_body["frequency_fields"]["1m"] = {
        "trading_time" if key == "datetime" else key: value for key, value in schema.fields_for("1m").items()
    }
    with database_connection(receiver) as database:
        database.execute("INSERT INTO datasets VALUES (?, ?)", (DATASET, json.dumps(old_body)))
    return config, schema, days[-1]


def test_workbench_reads_current_minute_packages_with_a_customized_legacy_registry(data_root):
    config, schema, day = _prepare_legacy_stock_reader(data_root)
    owner = Resident(config)
    client = _open(owner)
    try:
        scope = {"dataset": DATASET, "frequency": "1m"}
        dataset = client.get("/api/console/dataset", params=scope)
        assert dataset.status_code == 200, dataset.text
        details = dataset.json()
        assert details["summary"]["latest_local"] == day
        assert details["schema"]["query_supported"] and details["schema"]["time_filter_supported"]
        assert details["schema"]["timezone"] == "Asia/Shanghai"
        assert details["schema"]["time_column"] == "datetime"
        assert details["schema"]["field_order"] == list(schema.fields_for("1m"))
        instruments = client.get("/api/console/instruments", params=scope)
        assert instruments.status_code == 200, instruments.text
        assert instruments.json()["symbols"] == SYMBOLS

        fields = ["instrument", "datetime", "close"]
        options = {"frequency": "1m", "start_date": day, "end_date": day, "fields": fields, "limit": 1}
        first = request(client, **options, instruments=[]).json()
        assert first["next_offset"] == 1
        last = request(client, **options, instruments=[], offset=first["next_offset"]).json()
        assert last["next_offset"] is None
        selected = request(client, **options, instruments=[SYMBOLS[1]]).json()
        assert selected["records"] == last["records"]
        expected = datetime.fromisoformat(f"{day}T09:31:00+08:00")
        for result, instrument in zip((first, last), SYMBOLS):
            [record] = result["records"]
            assert list(record) == fields and record["instrument"] == instrument and record["close"] == 10.5
            assert datetime.fromisoformat(record["datetime"]) == expected

        exported = request(client, **options, instruments=[], offset=1, export=True)
        header, row = list(csv.reader(StringIO(exported.text)))
        assert header == fields and row[0] == SYMBOLS[1] and row[2] == "10.5"
        assert datetime.fromisoformat(row[1]) == expected

        daily = client.get("/api/console/dataset", params={"dataset": DATASET, "frequency": "1d"})
        assert daily.status_code == 200, daily.text
        assert daily.json()["schema"]["time_column"] == "trading_date"
        assert daily.json()["schema"]["field_order"] == list(schema.fields_for("1d"))
        report = request(client, start_date=day, end_date=day, instruments=[SYMBOLS[1]], fields=["limit_up"])
        assert report.json()["records"] == [{"limit_up": 11.0}]
        persisted = owner.store.dataset(DATASET)
        assert (persisted.source, persisted.license, persisted.calendars, persisted.instruments) == (
            schema.source, schema.license, schema.calendars, schema.instruments,
        )
    finally:
        client.close()
        owner.close()


def test_blank_sparse_daily_request_filters_mixed_groups_before_applying_offset(query_client):
    client, owner = query_client
    days = ["2026-11-12", "2026-11-13", "2026-11-16"]
    schema = market_schema(days=days, symbols=SYMBOLS)
    owner.store.register(schema)
    period, scope = "202611", f"{DATASET}/1d"
    source = owner.store.root / ".state/staging" / f"{period}.parquet"
    market = market_frame(days=days, symbols=SYMBOLS)
    table = pa.Table.from_pandas(market, schema=arrow_schema(schema), preserve_index=False)
    pq.write_table(table, source, row_group_size=3)
    identity, native = create_metadata(source)
    magnet = "magnet:?xt=urn:btih:" + identity
    entry = Entry.from_magnet(DATASET, "1d", period, magnet)
    atomic_bytes(torrent_cache_path(owner.store.root, entry), native)
    accept_fixture(owner.store, entry, source)
    catalog = owner.catalog
    catalog.write_dataset(scope, _index(scope, list(schema.fields), "instrument", "trading_date"))
    catalog.write_package(scope, period, {
        "start_date": "2026-11-01", "end_date": "2026-11-30", "rows": len(market), "instruments": len(SYMBOLS),
        "data_days": len(days), "size_bytes": Path(owner.store.root / entry.file).stat().st_size,
        "daily_rows": dict.fromkeys(days, len(SYMBOLS)), "magnet": magnet,
    })

    options = {"start_date": days[0], "end_date": days[-1], "fields": ["instrument", "trading_date"], "limit": 2}
    middle = request(client, **options, instruments=[], offset=2).json()
    assert [row["instrument"] for row in middle["records"]] == SYMBOLS
    assert all(row["trading_date"].startswith(days[1]) for row in middle["records"])
    assert middle["next_offset"] == 4
    last = request(client, **options, instruments=[], offset=middle["next_offset"]).json()
    assert [row["instrument"] for row in last["records"]] == SYMBOLS
    assert all(row["trading_date"].startswith(days[-1]) for row in last["records"])
    assert last["next_offset"] is None


def test_workbench_keeps_a_registered_external_market_symbol_contract(query_client, monkeypatch):
    import re
    from dataclasses import replace

    from fqdb.schema.assets import AssetContract, MarketContract, MARKET_CONTRACTS
    from fqdb.schema.registry import base_dataset

    client, owner = query_client
    rules = AssetContract(("XNYS",), re.compile(r"[A-Z]+"), ("shares",), ("USD",))
    monkeypatch.setitem(MARKET_CONTRACTS, "test", MarketContract("America/New_York", ("USD",), {"stock": rules}))
    registered = replace(base_dataset("stock", market="test"), synthetic=True, units_confirmed=True)
    owner.store.register(registered)
    day = "2026-11-13"
    frame = market_frame(days=[day], symbols=SYMBOLS).assign(instrument=["ALFA.XNYS", "BETA.XNYS"])
    Publisher(owner.store).publish(registered.id, "1d", frame)
    options = {"dataset": registered.id, "start_date": day, "end_date": day, "fields": ["instrument"]}
    assert request(client, **options, instruments="ALFA.XNYS").json()["records"] == [{"instrument": "ALFA.XNYS"}]
    rejected = client.post("/api/query", json=options | {"frequency": "1d", "instruments": "12345.XNYS"})
    assert rejected.status_code == 400 and "instrument" in rejected.text
