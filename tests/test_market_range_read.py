"""Local trading-day selection underneath the dataset-path SDK."""


from fqdb.query import load
from fqdb.backend.repositories.metadata import Store
from fqdb.config import Config
from fqdb.demo import market_frame, market_schema
from fqdb.publish.publisher import Publisher


DAYS = ["2005-01-04", "2005-11-18"]
SYMBOLS = ["000100.SZ", "600000.SH"]


def test_minute_archive_can_be_selected_across_months(data_root):
    schema = market_schema(frequency="1m", days=DAYS, symbols=SYMBOLS)
    store = Store(Config(data_root).ensure().root)
    store.register(schema)
    source = market_frame(frequency="1m", days=DAYS, symbols=SYMBOLS)
    Publisher(store).publish(f"{schema.id}/1m", source, granularity="year", period="2005")
    result = load(schema.id + "/1m", *DAYS, instruments=SYMBOLS[0],
                  fields=["instrument", "datetime"], data_dir=data_root, auto_download=False)
    assert result.instrument.tolist() == [SYMBOLS[0], SYMBOLS[0]]
    assert result.datetime.dt.strftime("%Y-%m-%d").tolist() == DAYS


def test_instruments_that_start_trading_mid_range_return_their_actual_dates(data_root):
    schema = market_schema(days=DAYS, symbols=SYMBOLS)
    schema.instruments[DAYS[0]].pop(SYMBOLS[1])
    store = Store(Config(data_root).ensure().root)
    store.register(schema)
    publisher = Publisher(store)
    publisher.publish(f"{schema.id}/1d", market_frame(days=DAYS[:1], symbols=SYMBOLS[:1]))
    publisher.publish(f"{schema.id}/1d", market_frame(days=DAYS[-1:], symbols=SYMBOLS))
    all_rows = load(schema.id + "/1d", *DAYS, data_dir=data_root, auto_download=False)
    assert all_rows.instrument.value_counts().to_dict() == {SYMBOLS[0]: 2, SYMBOLS[1]: 1}
    listed_later = load(schema.id + "/1d", *DAYS, instruments=SYMBOLS[1], data_dir=data_root, auto_download=False)
    assert listed_later.trading_date.astype(str).tolist() == DAYS[-1:]
