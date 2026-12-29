"""Publication recipes select verified nonoverlapping inputs and require evidence to seal."""


import pytest

from database_helpers import revisions
from fqdb.backend.spring import manage

from fqdb.catalog.magnet import MagnetCatalog
from fqdb.catalog.magnet_manifest import dataset_path, json_object, package_path
from fqdb.catalog.models import Entry
from fqdb.config import Config
from fqdb.demo import market_frame, market_schema
from fqdb.publish.catalog import export_public_catalog
from fqdb.publish.publisher import Publisher
from fqdb.backend.repositories.metadata import Store
from fqdb.util import FQDBError


def package(store, period):
    return MagnetCatalog(store.root).package_descriptor(package_path("cn/stock/base/1d", period))


def setup_store(root, dates, *, calendar):
    store = Store(Config(root).ensure().root)
    schema = market_schema(days=dates)
    schema.calendars["1d"] = calendar
    store.register(schema)
    return store, schema.id, Publisher(store)


def test_year_prefers_sealed_month_then_uses_updated_days_after_correction(data_root):
    dates = ["2010-01-04", "2010-01-08", "2010-02-08"]
    store, dataset, pub = setup_store(data_root, dates, calendar=["2009-12-31", *dates, "2011-01-03"])
    pub.publish(f"{dataset}/1d", market_frame(days=dates))
    old_month = Entry(**pub.aggregate(f"{dataset}/1d", "month", "201001")["entries"][0])
    again = Entry(**pub.aggregate(f"{dataset}/1d", "month", "201001", complete=True)["entries"][0])
    assert again.info_hash == old_month.info_hash
    assert len(revisions(store, old_month.key)) == 1
    mirror = data_root / "mirror"
    export_public_catalog(store, mirror)
    scope = dataset + "/1d"
    assert json_object((mirror / "index.json").read_bytes())["packages"] == [
        package_path(scope, p) for p in ["201001", "20100208"]
    ]
    first_year = Entry(**pub.aggregate(f"{dataset}/1d", "year", "2010", complete=True)["entries"][0])
    row = package(store, "2010")
    assert [child["period"] for child in row["rollup"]["inputs"]] == ["201001", "20100208"]
    assert row["sha256"] == first_year.sha256
    corrected = Entry(**pub.publish(f"{dataset}/1d", market_frame(days=dates[:1], correction=1))["entries"][0])
    updated = Entry(**pub.aggregate(f"{dataset}/1d", "year", "2010", complete=True)["entries"][0])
    children = package(store, "2010")["rollup"]["inputs"]
    assert [child["period"] for child in children] == ["20100104", "20100108", "20100208"]
    assert children[0] == {
        "period": corrected.period,
        "sha256": corrected.sha256,
        "info_hash": corrected.info_hash,
    }
    assert updated.info_hash != first_year.info_hash and updated.daily_sources == {
        entry.trading_date: entry.daily_sources[entry.trading_date]
        for entry in store.entries(f"{dataset}/1d")
        if entry.period_kind == "day"
    }


def test_seal_respects_confirmed_empty_dates_and_refuses_gaps(data_root):
    dates = ["2010-01-04", "2010-01-05", "2010-01-06"]
    store, dataset, pub = setup_store(data_root, dates, calendar=["2009-12-31", *dates, "2010-02-02"])
    pub.publish(f"{dataset}/1d", market_frame(days=dates[:1]))
    scope = dataset + "/1d"
    index = json_object((data_root / "catalog" / dataset_path(scope)).read_bytes())
    catalog = MagnetCatalog(data_root)
    with pytest.raises(FQDBError, match="missing-day"):
        pub.aggregate(f"{dataset}/1d", "month", "201001", complete=True)
    states = {dates[1].replace("-", ""): 0}
    catalog.write_dataset(scope, index | {"period_states": states})
    with pytest.raises(FQDBError, match="missing-day"):
        pub.aggregate(f"{dataset}/1d", "month", "201001", complete=True)
    states[dates[2].replace("-", "")] = 0
    catalog.write_dataset(scope, index | {"period_states": states})
    result = pub.aggregate(f"{dataset}/1d", "month", "201001", complete=True)
    assert result["entries"][0]["complete"] and package(store, "201001")["rollup"]
    states[dates[0].replace("-", "")] = 0
    catalog.write_dataset(scope, index | {"period_states": states})
    with pytest.raises(FQDBError, match="conflict"):
        pub.aggregate(f"{dataset}/1d", "month", "201001", complete=True)


def test_uncertified_writer_exports_one_archive_without_reconstruction_recipe(data_root, monkeypatch):
    dates = ["2010-01-04", "2010-01-06"]
    store, dataset, pub = setup_store(data_root, dates, calendar=["2009-12-31", *dates, "2010-02-02"])
    pub.publish(f"{dataset}/1d", market_frame(days=dates))
    import pyarrow as pa

    monkeypatch.setattr(pa, "cpp_version", "unsupported-test-version")
    pub.aggregate(f"{dataset}/1d", "month", "201001", complete=True)
    assert "rollup" not in package(store, "201001")
    mirror = data_root / "uncertified-mirror"
    export_public_catalog(store, mirror)
    assert json_object((mirror / "index.json").read_bytes())["packages"] == [package_path(dataset + "/1d", "201001")]


def test_new_daily_revision_during_publication_does_not_seal_stale_inputs(data_root):
    dates = ["2010-01-04", "2010-01-06"]
    store, dataset, pub = setup_store(data_root, dates, calendar=["2009-12-31", *dates, "2010-02-02"])
    pub.publish(f"{dataset}/1d", market_frame(days=dates))

    def revise(completed, *_):
        if completed == 1:
            pub.publish(f"{dataset}/1d", market_frame(days=dates[1:], correction=5))

    with pytest.raises(FQDBError, match="revised during aggregation"):
        pub.aggregate(f"{dataset}/1d", "month", "201001", complete=True, progress=revise)
    assert all(entry.period_kind == "day" for entry, _ in store.active())


def test_completed_archives_with_a_newly_published_day_revert_to_current_daily_inputs(data_root):
    initial, new = "2010-01-04", "2010-01-05"
    bounds = ["2009-12-31", "2011-01-03"]
    store, dataset, pub = setup_store(data_root, [initial, new], calendar=[bounds[0], initial, bounds[1]])
    pub.publish(f"{dataset}/1d", market_frame(days=[initial]))
    month = Entry(**pub.aggregate(f"{dataset}/1d", "month", "201001", complete=True)["entries"][0])
    annual = Entry(**pub.aggregate(f"{dataset}/1d", "year", "2010", complete=True)["entries"][0])
    assert [child["period"] for child in package(store, "2010")["rollup"]["inputs"]] == ["201001"]
    schema = store.dataset(f"{dataset}/1d")
    schema.calendars["1d"] = [bounds[0], initial, new, bounds[1]]
    store.register(schema)
    pub.publish(f"{dataset}/1d", market_frame(days=[new]))
    children = store._storage("inventory.day_facts", scope=f"{dataset}/1d", spans=[[initial, new]])
    assert len(children) == 2
    for archive in (month, annual):
        assert manage("inventory.stale", {"kind": archive.period_kind, "sparse": archive.sparse,
                                          "sources": archive.daily_sources,
                                          "children": [dict(fact, kind="day") for fact in children]})
    mirror = data_root / "updated-catalog"
    export_public_catalog(store, mirror)
    assert json_object((mirror / "index.json").read_bytes())["packages"] == [
        package_path(dataset + "/1d", day) for day in ["20100104", "20100105"]
    ]
    rebuilt = Entry(**pub.aggregate(f"{dataset}/1d", "year", "2010", complete=True)["entries"][0])
    assert rebuilt.info_hash != annual.info_hash
    assert [child["period"] for child in package(store, "2010")["rollup"]["inputs"]] == [
        "20100104",
        "20100105",
    ]


def test_provider_declared_date_range_and_absences_cover_expected_days_without_trading_calendar(data_root):
    dates = ["2010-01-04", "2010-01-05", "2010-01-06"]
    store, dataset, pub = setup_store(data_root, dates, calendar=[])
    pub.publish(f"{dataset}/1d", market_frame(days=dates[:1]))
    scope = dataset + "/1d"
    index = json_object((data_root / "catalog" / dataset_path(scope)).read_bytes())
    index["provided_range"] = {"start_date": dates[0], "end_date": dates[-1]}
    index["period_states"] = {dates[1].replace("-", ""): 0}
    catalog = MagnetCatalog(data_root)
    catalog.write_dataset(scope, index)
    with pytest.raises(FQDBError, match="missing-day"):
        pub.aggregate(f"{dataset}/1d", "month", "201001", complete=True)
    index["period_states"][dates[-1].replace("-", "")] = 0
    catalog.write_dataset(scope, index)
    assert pub.aggregate(f"{dataset}/1d", "month", "201001", complete=True)["entries"][0]["complete"]
