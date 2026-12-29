"""Public SDK calls against an isolated catalog and real loopback BT peers."""

import pytest

import fqdb
from fqdb.backend.repositories.metadata import Store
from fqdb.query import MissingDataError
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.demo import market_frame, market_schema
from fqdb.publish.publisher import Publisher
from fqdb.service.client import Client
from gateway_helpers import loopback_config
from magnet_helpers import mirror
from gateway_helpers import wait_for


def shutdown(client):
    client.call("shutdown")
    wait_for(lambda: client.endpoint() is None)


def test_load_fetches_only_uncached_dates_and_requested_frequency(data_root, monkeypatch):
    dates = ["2026-11-10", "2026-11-11", "2026-11-12"]
    instruments = ["000100.SZ", "600000.SH", "430047.BJ"]
    source = Client(loopback_config(data_root / "SYNTHETIC-publisher").root)
    reader = Client(loopback_config(data_root / "SYNTHETIC-reader").root)
    default_root = loopback_config(data_root / "SYNTHETIC-default").root
    fqdb.init(default_root)

    store = Store(source.config.root)
    schema = market_schema(days=dates, symbols=instruments)
    store.register(schema)
    entries = {}
    for frequency in ("1m", "1d"):
        frame = market_frame(frequency=frequency, days=dates, symbols=instruments)
        published = Publisher(store).publish(f"{schema.id}/{frequency}", frame)
        entries[frequency] = {e["trading_date"]: e["info_hash"] for e in published["entries"]}
    catalog = mirror(source.config.root)
    monkeypatch.setenv("FQDB_DEFAULT_CATALOG_SOURCE", str(catalog))
    reader_store = Store(reader.config.root)
    minute = schema.id + "/1m"
    try:
        with pytest.raises(MissingDataError):
            fqdb.load(minute, start_date=dates[1], end_date=dates[1], data_dir=reader.config.root, auto_download=False)
        assert not reader_store.tasks()
        state = source.call("provider_start", {"scopes": [schema.id + "/1d", minute]})
        reader.call("peers_add", {"ip": "127.0.0.1", "port": state["listen_port"]})
        assert not list((reader.config.root / "catalog").rglob("*.parquet.json"))

        single = fqdb.load(
            minute, start_date=dates[1], end_date=dates[1], instruments=instruments[0], fields="volume",
            data_dir=reader.config.root, timeout=45,
        )
        assert not Store(default_root).tasks()
        assert not list((default_root / "catalog").rglob("*.parquet.json"))
        fqdb.init(reader.config.root)
        assert single.instrument.tolist() == [instruments[0]]
        assert single.datetime.dt.date.astype(str).tolist() == [dates[1]]
        assert single.columns.tolist() == ["instrument", "datetime", "volume"]
        tasks = reader_store.tasks()
        assert len(tasks) == 1 and tasks[0]["id"] == entries["1m"][dates[1]]
        assert tasks[0]["status"] == "complete" and tasks[0]["metrics"]["downloaded"] > 0

        # Omitted end_date must reach the latest published day, even with a local cache hit on the first day.
        several = fqdb.load(minute, start_date=dates[1], instruments=instruments[:2], timeout=45)
        assert set(several.instrument) == set(instruments[:2])
        assert set(several.datetime.dt.date.astype(str)) == set(dates[1:]) and len(several) == 4
        assert {t["id"] for t in reader_store.tasks()} == {entries["1m"][d] for d in dates[1:]}

        daily_scope = schema.id + "/1d"
        daily = fqdb.download(daily_scope, start_date=dates[-1], instruments=instruments[0], timeout=30)
        assert daily["status"] == "complete" and daily["task_ids"] == [entries["1d"][dates[-1]]]
        shutdown(source)
        shutdown(reader)

        # Reading completely cached days, including all instruments of the same package, is offline.
        def unexpected_transfer(*args, **kwargs):
            pytest.fail("A complete local range must not refresh the catalog or start a transfer")

        monkeypatch.setattr(Client, "ensure", unexpected_transfer)
        monkeypatch.setattr(MagnetCatalog, "sync", unexpected_transfer)
        all_minutes = fqdb.load(minute, start_date=dates[1], end_date=dates[-1])
        assert len(all_minutes) == 6 and set(all_minutes.instrument) == set(instruments)
        assert all_minutes.columns.tolist() == list(schema.fields_for("1m"))
        all_daily = fqdb.load(daily_scope, start_date=dates[-1], end_date=dates[-1])
        assert len(all_daily) == 3 and set(all_daily.instrument) == set(instruments)
        offline_latest = fqdb.load(daily_scope, start_date=dates[-1], auto_download=False)
        assert offline_latest.equals(all_daily)
        assert "trading_date" in all_daily and reader.endpoint() is None
        assert {t["id"] for t in reader_store.tasks()} == {
            entries["1m"][dates[1]], entries["1m"][dates[-1]], entries["1d"][dates[-1]],
        }
    finally:
        for client in (source, reader):
            if client.endpoint():
                shutdown(client)


@pytest.mark.parametrize(("frequency", "time_key"), [("1d", "trading_date"), ("1m", "datetime")])
def test_load_fields_keeps_keys_and_requested_column_order(data_root, frequency, time_key):
    date = "2005-01-04"
    store = Store(data_root)
    schema = market_schema(days=[date], frequency=frequency)
    store.register(schema)
    Publisher(store).publish(f"{schema.id}/{frequency}", market_frame(days=[date], frequency=frequency))
    scope = f"{schema.id}/{frequency}"
    options = {"start_date": date, "end_date": date, "data_dir": data_root, "auto_download": False}
    full = fqdb.load(scope, **options)
    assert not full.empty and full.columns.tolist() == list(schema.fields_for(frequency))
    keys = ["instrument", time_key]
    for fields, expected in [
        ("close", [*keys, "close"]),
        (["volume", time_key, "close", "instrument", "volume"], [*keys, "volume", "close"]),
        ([], keys),
    ]:
        selected = fqdb.load(scope, fields=fields, **options)
        assert selected.equals(full[expected])
    with pytest.raises(TypeError, match="factos"):
        fqdb.load(scope, factos="close", **options)


@pytest.mark.parametrize("selection", [
    {"fields": ""},
    {"fields": ["volume", ""]},
    {"fields": ["volume", 42]},
    {"fields": 42},
    {"fields": "prev_close"},  # Daily-only field.
])
def test_invalid_fields_fails_before_download(data_root, monkeypatch, selection):
    def unexpected(*args, **kwargs):
        pytest.fail("Invalid field selection reached catalog sync or the download service")

    monkeypatch.setattr(Client, "call", unexpected)
    monkeypatch.setattr(MagnetCatalog, "sync", unexpected)
    with pytest.raises(ValueError):
        fqdb.load("cn/stock/base/1m", start_date="2005-01-04", end_date="2005-01-04", data_dir=data_root, **selection)


@pytest.mark.parametrize("operation", [fqdb.load, fqdb.download])
@pytest.mark.parametrize("kwargs", [
    {"instruments": []},
    {"instruments": "000001.INVALID"},
    {"start_date": "2026-01-03", "end_date": "2026-01-01"},
])
def test_invalid_range_request_never_contacts_catalog_or_worker(data_root, monkeypatch, operation, kwargs):
    def unexpected(*args, **kwargs):
        pytest.fail("A malformed SDK request reached the transfer service")

    monkeypatch.setattr(Client, "call", unexpected)
    with pytest.raises(ValueError):
        operation("cn/stock/base/1m", data_dir=data_root, **kwargs)


@pytest.mark.parametrize("status", ["timeout", "failed"])
def test_load_propagates_unsuccessful_transfers(data_root, monkeypatch, status):
    def transfer(_self, action, args, **kwargs):
        assert action == "sdk_download" and args["require_complete"]
        return {"status": "queued" if status == "timeout" else "failed", "task_ids": ["synthetic-task"]}

    monkeypatch.setattr(Client, "call", transfer)
    with pytest.raises(MissingDataError, match=f"Download {status}.*synthetic-task"):
        fqdb.load("cn/stock/base/1d", start_date="2026-01-04", end_date="2026-01-04", data_dir=data_root, timeout=0)


@pytest.mark.parametrize(("operation", "option"), [
    (fqdb.load, {"auto_download": 1}), (fqdb.load, {"allow_partial": "true"}),
    (fqdb.download, {"background": None}), (fqdb.download, {"timeout": True}),
    (fqdb.load, {"timeout": float("nan")}), (fqdb.download, {"timeout": float("inf")}),
    (fqdb.download, {"timeout": -0.1}), (fqdb.load, {"timeout": "3"}),
])
def test_invalid_sdk_options_fail_before_opening_root(monkeypatch, operation, option):
    monkeypatch.setattr("fqdb.query._store", lambda *a: pytest.fail("opened a data root for invalid input"))
    with pytest.raises(ValueError, match="boolean|nonnegative"):
        operation("cn/stock/base/1d", **option)


def test_background_download_returns_without_polling(data_root, monkeypatch):
    submitted = {"status": "queued", "task_ids": ["synthetic-unpersisted"]}

    def transfer(_self, action, args, **kwargs):
        assert action == "sdk_download" and not args["require_complete"]
        return submitted

    monkeypatch.setattr(Client, "call", transfer)
    assert fqdb.download("cn/stock/base/1d", start_date="2026-01-04", end_date="2026-01-04",
                         data_dir=data_root, background=True, timeout=0) == submitted
