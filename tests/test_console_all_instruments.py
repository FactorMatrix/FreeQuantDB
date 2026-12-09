import csv
from io import StringIO
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.bt.torrents import create_metadata, torrent_cache_path
from fqdb.catalog.models import Entry
from fqdb.demo import market_frame, market_schema
from fqdb.publish.publisher import Publisher
from fqdb.schema.market import arrow_schema
from fqdb.backend.services.core import Owner
from fqdb.util import atomic_bytes
from gateway_helpers import loopback_config
from test_magnet_web import _index, _open


SYMBOLS = ["000100.SZ", "600000.SH"]
DATASET = "cn/stock/base"


@pytest.fixture
def query_client(data_root):
    owner = Owner(loopback_config(data_root / "SYNTHETIC-query"))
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

    reads = []
    batches = pq.ParquetFile.iter_batches

    def track(self, *args, **kwargs):
        for batch in batches(self, *args, **kwargs):
            reads.append((kwargs["columns"], batch.num_rows))
            yield batch

    monkeypatch.setattr(pq.ParquetFile, "iter_batches", track)
    fields = ["close", "trading_date"]
    options = {"start_date": days[0], "end_date": days[-1], "fields": fields, "limit": 1}
    first = request(client, **options).json()
    assert reads == [(fields, 2)]
    assert first["next_offset"] == 1 and len(first["records"]) == 1
    assert list(first["records"][0]) == fields
    assert first["records"][0]["trading_date"].startswith(days[0])
    assert len(first["metadata"]["selected_sources"]) == len(days)
    assert first["metadata"]["record_audit"] == "not_run" and "record_gaps" not in first["metadata"]

    reads.clear()
    last = request(client, **options, instruments=[], offset=5).json()
    assert reads == [(fields, 2)]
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
    assert list(csv.reader(StringIO(export.text))) == [["close", "instrument"], ["10.501", SYMBOLS[1]]]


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
    entry = owner.store.add_magnet(Entry.from_magnet(DATASET, "1d", period, magnet))
    atomic_bytes(torrent_cache_path(owner.store.root, entry), native)
    owner.store.activate_bt(entry, source, source.stat().st_size)
    catalog = owner.catalogs.catalog
    catalog.write_dataset(scope, _index(scope, list(schema.fields), "instrument", "trading_date"))
    catalog.write_package(scope, period, {
        "start_date": days[0], "end_date": days[-1], "rows": len(market), "instruments": len(SYMBOLS),
        "trading_days": len(days), "size_bytes": Path(owner.store.root / entry.file).stat().st_size,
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
