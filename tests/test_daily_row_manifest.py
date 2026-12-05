"""Discovery can count rows for a selected interval using only the public descriptor."""

from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.catalog.magnet import MagnetCatalog
from fqdb.catalog.magnet_manifest import dataset_path, json_object, package_path, parse_dataset, parse_package
from fqdb.catalog.models import Entry
from fqdb.config import Config
from fqdb.demo import market_frame, market_schema
from fqdb.publish.catalog import export_public_catalog, write_publication
from fqdb.publish.describe import describe_public_package
from fqdb.publish.publisher import Publisher
from fqdb.storage.metadata import Store
from fqdb.util import FQDBError, sha256


SCOPE = "cn/stock/base/1d"
FIRST, MIDDLE, LAST = "2024-02-27", "2024-02-28", "2024-02-29"
BODY = {
    "rows": 5,
    "instruments": 1,
    "trading_days": 2,
    "size_bytes": 123,
    "start_date": FIRST,
    "end_date": LAST,
}


def test_daily_rows_accepts_legacy_and_out_of_order_contiguous_zero_expansion():
    path = package_path(SCOPE, "202402")
    assert "daily_rows" not in parse_package(path, BODY)
    values = {LAST: 2, "2024-02-26": 0, MIDDLE: 0, FIRST: 3}
    assert parse_package(path, BODY | {"daily_rows": values})["daily_rows"] == values
    sparse = {LAST: 2, FIRST: 3}
    assert parse_package(path, BODY | {"daily_rows": sparse})["daily_rows"] == sparse


def test_day_package_has_exactly_one_positive_count_matching_its_rows():
    path = package_path(SCOPE, "20240227")
    body = BODY | {"end_date": FIRST, "trading_days": 1}
    assert parse_package(path, body | {"daily_rows": {FIRST: 5}})["daily_rows"] == {FIRST: 5}
    for values in ({}, {FIRST: 0}, {FIRST: 4}, {MIDDLE: 5}, {FIRST: 5, MIDDLE: 0}):
        with pytest.raises(FQDBError, match="daily_rows"):
            parse_package(path, body | {"daily_rows": values})


@pytest.mark.parametrize(
    "values",
    [
        None,
        [],
        {},
        {FIRST: 3, MIDDLE: 0, LAST: 1},
        {FIRST: 2, MIDDLE: 1, LAST: 2},
        {FIRST: 4, MIDDLE: 0, LAST: True},
        {FIRST: 4, MIDDLE: 0, LAST: 1.0},
        {FIRST: 4, MIDDLE: -1, LAST: 2},
        {FIRST: 2, MIDDLE: 3, LAST: 0},
        {FIRST: 0, MIDDLE: 3, LAST: 2},
        {FIRST: 3, MIDDLE: 0, LAST: 2, "2024-03-01": 0},
        {FIRST: 3, "20240228": 0, LAST: 2},
    ],
)
def test_daily_rows_rejects_ambiguous_counts_ranges_and_statistics(values):
    with pytest.raises(FQDBError, match="daily_rows"):
        parse_package(package_path(SCOPE, "202402"), BODY | {"daily_rows": values})


@pytest.mark.parametrize(("asset", "frequency"), [("stock", "1d"), ("future", "1m")])
def test_publish_counts_partial_then_seal_same_hash_and_export_without_payload_scan(
    data_root, asset, frequency, monkeypatch
):
    store = Store(Config(data_root).ensure().root)
    dates = [FIRST, LAST]
    rows_per_symbol = 1 if frequency == "1d" else 2
    schema = market_schema(asset, days=dates, frequency=frequency, rows_per_day=rows_per_symbol)
    schema.calendars[frequency] = ["2023-12-29", *dates, "2025-01-03"]
    store.register(schema)
    pub = Publisher(store)
    children = pub.publish(
        schema.id,
        frequency,
        market_frame(asset, frequency, days=dates, n=rows_per_symbol, night=asset == "future"),
    )["entries"]
    scope = f"{schema.id}/{frequency}"
    catalog = MagnetCatalog(data_root)
    relative = dataset_path(scope)
    index = json_object((data_root / "catalog" / relative).read_bytes())
    provided = {"start_date": "2024-02-25", "end_date": "2024-03-03"}
    states = {MIDDLE: "non_session", "2024-02-25": "not_provided", "2024-03-02": "not_provided"}
    index.update(provided_range=provided, period_states=states)
    assert parse_dataset(relative, index)["period_states"] == states
    catalog.write_dataset(scope, index)
    for raw in children:
        day = catalog.package_descriptor(package_path(scope, raw["period"]))
        assert day["daily_rows"] == {raw["start_date"]: raw["rows"]}

    path = package_path(scope, "202402")
    first = Entry(**pub.aggregate(schema.id, frequency, "month", "202402")["entries"][0])
    counts = {FIRST: children[0]["rows"], MIDDLE: 0, LAST: children[1]["rows"]}
    assert catalog.package_descriptor(path)["daily_rows"] == counts
    baseline = sha256(data_root / first.file)
    sealed = Entry(**pub.aggregate(schema.id, frequency, "month", "202402", complete=True)["entries"][0])
    assert sealed.info_hash == first.info_hash and sha256(data_root / sealed.file) == baseline
    expected = {"2024-02-26": 0, **counts}
    assert catalog.package_descriptor(path)["daily_rows"] == expected
    annual = Entry(**pub.aggregate(schema.id, frequency, "year", "2024", complete=True)["entries"][0])
    annual_path = package_path(scope, "2024")
    expected |= {"2024-03-01": 0, "2024-03-03": 0}
    assert catalog.package_descriptor(annual_path)["daily_rows"] == expected
    assert sum(expected.values()) == annual.rows

    def no_parquet(*_args, **_kwargs):
        raise AssertionError("Daily counts were already attested during publication")

    monkeypatch.setattr(pq, "read_metadata", no_parquet)
    mirror = data_root / "mirror"
    export_public_catalog(store, mirror)
    assert json_object((mirror / annual_path).read_bytes())["daily_rows"] == expected
    index["provided_range"] = {"start_date": FIRST, "end_date": LAST}
    catalog.write_dataset(scope, index)
    export_public_catalog(store, mirror)
    assert json_object((mirror / annual_path).read_bytes())["daily_rows"] == counts
    # A v5 package stored before per-date counts remains eligible for export.
    legacy = json_object((data_root / "catalog" / annual_path).read_bytes())
    legacy.pop("daily_rows")
    catalog.write_package(scope, "2024", legacy)
    export_public_catalog(store, mirror)
    assert "daily_rows" not in json_object((mirror / annual_path).read_bytes())


def test_unavailable_days_remain_undeclared_on_republish_and_export(data_root):
    first, last = "2024-02-26", "2024-02-29"
    dates = [first, last]
    store = Store(Config(data_root).ensure().root)
    schema = market_schema(days=dates)
    store.register(schema)
    pub = Publisher(store)
    pub.publish(schema.id, "1d", market_frame(days=dates))
    entry = Entry(**pub.aggregate(schema.id, "1d", "month", "202402")["entries"][0])
    catalog = MagnetCatalog(data_root)
    path = package_path(SCOPE, "202402")
    fresh = catalog.package_descriptor(path)["daily_rows"]
    assert set(fresh) == {first, last}
    index = json_object((data_root / "catalog" / dataset_path(SCOPE)).read_bytes())
    catalog.write_dataset(SCOPE, index | {"period_states": {"2024-02-27": "empty", "2024-02-28": "non_session"}})
    pub.aggregate(schema.id, "1d", "month", "202402")
    original = catalog.package_descriptor(path)["daily_rows"]
    assert original["2024-02-27"] == original["2024-02-28"] == 0
    catalog.write_dataset(SCOPE, index)
    write_publication(store, entry)
    assert catalog.package_descriptor(path)["daily_rows"] == original
    states = {"2024-02-27": "unpublished", "2024-02-28": "not_provided"}
    catalog.write_dataset(SCOPE, index | {"period_states": states})
    expected = {first: original[first], last: original[last]}
    mirror = data_root / "mirror"
    export_public_catalog(store, mirror)
    assert json_object((mirror / path).read_bytes())["daily_rows"] == expected
    revised = Entry(**pub.aggregate(schema.id, "1d", "month", "202402")["entries"][0])
    assert revised.info_hash == entry.info_hash and catalog.package_descriptor(path)["daily_rows"] == expected
    # Simply re-emitting saved evidence does not fill the holes after the declarations are removed.
    catalog.write_dataset(SCOPE, index)
    write_publication(store, entry)
    assert catalog.package_descriptor(path)["daily_rows"] == expected


@pytest.mark.parametrize("state", [None, "empty", "non_session", "not_provided", "unpublished"])
def test_authored_event_counts_local_dates_in_time_zone_and_fills_only_observed_span(data_root, state):
    store = Store(Config(data_root).ensure().root)
    scope = "xx/stock/event/1d"
    catalog = MagnetCatalog(data_root)
    catalog.write_dataset(
        scope,
        {
            "schema_version": 5,
            "name": "Synthetic events",
            "kind": "event",
            "fields": ["instrument", "time"],
            "instrument_column": "instrument",
            "time_column": "time",
            "period_states": {MIDDLE: state} if state else {},
        },
    )
    source = data_root / "events.parquet"
    pq.write_table(
        pa.table(
            {
                "instrument": ["SYN-1", "SYN-2", "SYN-2"],
                "time": pa.array(
                    [
                        datetime(2024, 2, 26, 17, tzinfo=timezone.utc),
                        datetime(2024, 2, 26, 20, tzinfo=timezone.utc),
                        datetime(2024, 2, 29, 4, tzinfo=timezone.utc),
                    ],
                    type=pa.timestamp("us", tz="Asia/Shanghai"),
                ),
            }
        ),
        source,
        row_group_size=1,
    )
    relative = package_path(scope, "202402")
    row = describe_public_package(store, relative, source)["package"]
    expected = {FIRST: 2, LAST: 1}
    if state in ("empty", "non_session"):
        expected[MIDDLE] = 0
    assert row["daily_rows"] == expected
    out = data_root / "event-mirror"
    export_public_catalog(store, out)
    assert json_object((out / relative).read_bytes())["daily_rows"] == row["daily_rows"]
