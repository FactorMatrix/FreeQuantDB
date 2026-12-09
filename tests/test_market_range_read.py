"""Local trading-day selection underneath the dataset-path SDK."""

import pyarrow.parquet as pq
import pytest

from fqdb.backend.repositories.market import get_market_price, validate_market_query
from fqdb.backend.repositories.query import MissingDataError, MissingPackageError
from fqdb.backend.repositories.metadata import Store
from fqdb.config import Config
from fqdb.demo import market_frame, market_schema
from fqdb.publish.publisher import Publisher
from fqdb.util import FQDBError


DAYS = ["2005-01-04", "2005-11-18"]
SYMBOLS = ["000100.SZ", "600000.SH"]


def test_selected_minute_archive_reuses_reader_and_skips_other_instrument_groups(data_root, monkeypatch):
    schema = market_schema(frequency="1m", days=DAYS, symbols=SYMBOLS)
    store = Store(Config(data_root).ensure().root)
    store.register(schema)
    source = market_frame(frequency="1m", days=DAYS, symbols=SYMBOLS)
    [entry] = Publisher(store).publish(schema.id, "1m", source, granularity="year", period="2005")["entries"]
    opens, groups_read = [], []
    real_open, real_read = pq.ParquetFile.__init__, pq.ParquetFile.iter_batches

    def count_open(self, source, *args, **kwargs):
        opens.append(source)
        return real_open(self, source, *args, **kwargs)

    def count_rows(self, *args, **kwargs):
        groups_read.extend(kwargs["row_groups"])
        return real_read(self, *args, **kwargs)

    monkeypatch.setattr(pq.ParquetFile, "__init__", count_open)
    monkeypatch.setattr(pq.ParquetFile, "iter_batches", count_rows)
    result = get_market_price(
        store, schema.id, SYMBOLS[0], DAYS[0], DAYS[-1], frequency="1m", fields=["instrument", "datetime"],
        published_days=DAYS, source_hashes=dict.fromkeys(DAYS, entry["info_hash"]),
    )
    assert result.instrument.tolist() == [SYMBOLS[0], SYMBOLS[0]]
    assert len(opens) == 1
    assert len(groups_read) == 2


def test_confirmed_dates_override_archive_extent_and_distinguish_unknown_instrument(data_root):
    schema = market_schema(days=DAYS, symbols=SYMBOLS)
    store = Store(Config(data_root).ensure().root)
    store.register(schema)
    [entry] = Publisher(store).publish(
        schema.id, "1d", market_frame(days=DAYS, symbols=SYMBOLS), granularity="year", period="2005",
    )["entries"]
    query = (store, schema.id, SYMBOLS[0], DAYS[0], DAYS[-1])
    frame = get_market_price(*query, published_days=DAYS[-1:], source_hashes={DAYS[-1]: entry["info_hash"]})
    assert frame.trading_date.astype(str).tolist() == DAYS[-1:]
    with pytest.raises(MissingPackageError):
        get_market_price(*query, published_days=DAYS, source_hashes={DAYS[-1]: "f" * 40})
    partial = get_market_price(
        *query, published_days=DAYS, source_hashes={DAYS[-1]: "f" * 40}, allow_partial=True,
    )
    assert partial.trading_date.astype(str).tolist() == DAYS[:1]
    assert DAYS[-1] in partial.attrs["missing"] + partial.attrs["stale"]
    with pytest.raises(MissingDataError, match="no local records") as record_error:
        get_market_price(store, schema.id, "000888.SZ", *DAYS, published_days=DAYS)
    assert not isinstance(record_error.value, MissingPackageError)


def test_instruments_that_start_trading_mid_range_return_their_actual_dates(data_root):
    schema = market_schema(days=DAYS, symbols=SYMBOLS)
    schema.instruments[DAYS[0]].pop(SYMBOLS[1])
    store = Store(Config(data_root).ensure().root)
    store.register(schema)
    publisher = Publisher(store)
    publisher.publish(schema.id, "1d", market_frame(days=DAYS[:1], symbols=SYMBOLS[:1]))
    publisher.publish(schema.id, "1d", market_frame(days=DAYS[-1:], symbols=SYMBOLS))
    all_rows = get_market_price(store, schema.id, None, *DAYS, all_instruments=True)
    assert all_rows.instrument.value_counts().to_dict() == {SYMBOLS[0]: 2, SYMBOLS[1]: 1}
    listed_later = get_market_price(store, schema.id, SYMBOLS[1], *DAYS)
    assert listed_later.trading_date.astype(str).tolist() == DAYS[-1:]


def test_empty_publication_preserves_fields_and_types_without_local_files(data_root):
    schema = market_schema(days=DAYS, frequency="1m")
    store = Store(Config(data_root).ensure().root)
    result = get_market_price(
        store, schema.id, None, *DAYS, descriptor=schema, published_days=[], frequency="1m",
        fields=["datetime", "close"], all_instruments=True,
    )
    assert result.empty and result.columns.tolist() == ["datetime", "close"]
    assert str(result.datetime.dtype) == "datetime64[us, Asia/Shanghai]"
    assert result.close.dtype == "float64" and result.attrs["selected_sources"] == {}


@pytest.mark.parametrize("values", [
    {"instruments": []}, {"instruments": [""]}, {"instruments": [1]}, {"instruments": "000010.XX"},
    {"fields": ["close", "close"]}, {"fields": ["amount_missing"]}, {"adjust_type": "pre"},
    {"start_time": "2005-01-04 10:00:00"},
    {"start_time": "2005-01-06T10:00:00Z", "end_time": "2005-01-05T10:00:00Z"},
])
def test_market_selection_rejects_invalid_arguments_before_reading_packages(values):
    options = dict(instruments=None, fields=None, adjust_type="none", start_time=None, end_time=None) | values
    with pytest.raises(FQDBError):
        validate_market_query(market_schema(days=DAYS), "1m", **options)


@pytest.mark.parametrize("ordered", [True, False])
def test_sparse_daily_archive_reads_mixed_groups_without_repeated_decodes(data_root, monkeypatch, ordered):
    import pyarrow as pa

    from fqdb.bt.torrents import create_metadata, torrent_cache_path
    from fqdb.catalog.models import Entry
    from fqdb.schema.market import arrow_schema
    from fqdb.util import atomic_bytes

    store = Store(Config(data_root).ensure().root)
    days = ["2005-01-04", "2005-01-05", "2005-01-06", "2005-01-07"]
    schema = market_schema(days=days, symbols=SYMBOLS)
    store.register(schema)
    frame = market_frame(days=days if ordered else list(reversed(days)), symbols=SYMBOLS)
    local_file = store.root / ".state/staging/2005.parquet"
    table = pa.Table.from_pandas(frame, schema=arrow_schema(schema, "1d"), preserve_index=False)
    pq.write_table(table, local_file, row_group_size=5)
    identity, native = create_metadata(local_file)
    entry = store.add_magnet(Entry.from_magnet(schema.id, "1d", "2005", "magnet:?xt=urn:btih:" + identity))
    atomic_bytes(torrent_cache_path(store.root, entry), native)
    store.activate_bt(entry, local_file, local_file.stat().st_size)
    real_read = pq.ParquetFile.iter_batches
    group_reads = []

    def track(self, *args, **kwargs):
        group_reads.extend(kwargs["row_groups"])
        # Exercise both a date split across decode batches and a date split across groups.
        kwargs["batch_size"] = 3
        return real_read(self, *args, **kwargs)

    monkeypatch.setattr(pq.ParquetFile, "iter_batches", track)
    result = get_market_price(
        store, schema.id, SYMBOLS[1], days[0], days[-1], fields=["trading_date"],
        published_days=days, source_hashes=dict.fromkeys(days, identity),
    )
    assert result.trading_date.astype(str).tolist() == days
    if ordered:
        assert group_reads == [0, 1]
