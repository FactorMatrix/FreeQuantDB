from concurrent.futures import ThreadPoolExecutor
from datetime import date
from threading import Event

from fqdb.backend.dashboard.coverage_index import CoverageIndex, CoverageSnapshot
from fqdb.backend.spring import CoreProcess


def test_calendar_observations_join_and_ignore_invalidated_scan():
    index = CoverageIndex()
    started, release = Event(), Event()
    loads = []

    def load():
        loads.append(len(loads) + 1)
        started.set()
        assert release.wait(5)
        return loads[-1]

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(index.read, "scope", load) for _ in range(4)]
        assert started.wait(5)
        index.invalidate()
        release.set()
        assert [f.result(timeout=5) for f in futures] == [2] * 4
        assert loads == [1, 2]

    with index.overview_scan() as publish:
        publish({"scope": 3})
    assert index.read("scope", load) == 3
    assert loads == [1, 2]


def test_spring_reuses_snapshot_updates_activity_and_recovers_exited_child(tmp_path):
    identity = "a" * 40
    row = {
        "path": "20250101.parquet.json", "period": "20250101", "period_kind": "day",
        "start_date": "2025-01-01", "end_date": "2025-01-01", "daily_rows": {"2025-01-01": 8},
        "local_status": "missing", "magnet_status": "available", "status": "missing", "info_hash": identity,
    }
    snapshot = CoverageSnapshot.build(tmp_path, {"scope": "xx/stock/base/1d"}, [row])
    core = CoreProcess()
    today = date(2025, 1, 2)
    try:
        missing = core.coverage(snapshot, today, {})
        assert missing["days"][0]["download_status"] == "missing"
        worker = core._channel.process
        receiving = snapshot.activity(["other", identity])
        assert core.coverage(snapshot, today, {}, receiving)["days"][0]["download_status"] == "downloading"
        assert core.coverage(snapshot, today, {}, frozenset()) == missing
        assert core._channel.process is worker
        worker.kill()
        worker.wait(timeout=10)
        assert core.coverage(snapshot, today, {}) == missing
    finally:
        core.close()


def test_overview_and_popup_share_one_catalog_scan(data_root, monkeypatch):
    from fqdb.backend.dashboard.catalog import CatalogViews
    from fqdb.backend.services.core import Owner
    from gateway_helpers import loopback_config
    from test_magnet_web import _index

    owner = Owner(loopback_config(data_root))
    scope = "xx/stock/base/1d"
    owner.catalogs.catalog.write_dataset(scope, _index(scope, ["symbol", "date"], "symbol", "date"))
    owner.catalogs.catalog.write_package(scope, "20250101", {
        "start_date": "2025-01-01", "end_date": "2025-01-01", "size_bytes": 123,
        "rows": 8, "instruments": 1, "trading_days": 1, "daily_rows": {"2025-01-01": 8},
        "magnet": "magnet:?xt=urn:btih:" + "a" * 40,
    })
    inspect = owner.catalogs.inspect
    scans = []

    def count(**options):
        scans.append(options.get("scope"))
        return inspect(**options)

    monkeypatch.setattr(owner.catalogs, "inspect", count)
    views = CatalogViews(owner, cache_coverage=True)
    try:
        views.summary(lambda: {}, "false")
        jan = views.coverage("xx/stock/base", "1d", year=2025, month=1)
        assert jan["days"][0]["rows"] == 8
        assert views.coverage("xx/stock/base", "1d", year=2025, month=2)["month"] == "02"
        assert views.browse("xx/stock/base", "1d", year="2025")["items"][0]["period"] == "20250101"
        assert scans == [None]
        views.coverage_index.invalidate()
        views.coverage("xx/stock/base", "1d", year=2025, month=1)
        assert scans == [None, scope]
    finally:
        owner.close()


def test_concurrent_full_and_scoped_scans_join_each_package_read(data_root, monkeypatch):
    from fqdb.backend.services.core import Owner
    from fqdb.catalog import magnet
    from gateway_helpers import loopback_config
    from test_magnet_web import _description, _index

    owner = Owner(loopback_config(data_root))
    catalog = owner.catalogs.catalog
    for name in ("a", "b"):
        scope = f"xx/{name}/base/1d"
        catalog.write_dataset(scope, _index(scope, ["symbol", "date"], "symbol", "date"))
        catalog.write_package(scope, "20261118", _description())
    entered, release = Event(), Event()
    inspect, calls = magnet.inspect_package, []

    def inspect_once(root, state, index, package, **kwargs):
        calls.append(index["scope"])
        if index["scope"] == "xx/a/base/1d":
            entered.set()
            assert release.wait(5)
        return inspect(root, state, index, package, **kwargs)

    monkeypatch.setattr(magnet, "inspect_package", inspect_once)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            whole = pool.submit(catalog.scan, readonly=True)
            assert entered.wait(5)
            clicked = pool.submit(catalog.scan, scope="xx/b/base/1d", readonly=True)
            assert clicked.result(timeout=5)["packages"][0]["scope"] == "xx/b/base/1d"
            release.set()
            assert len(whole.result(timeout=5)["packages"]) == 2
        assert calls.count("xx/b/base/1d") == 1
        catalog.scan(scope="xx/b/base/1d", readonly=True)
        assert calls.count("xx/b/base/1d") == 2
    finally:
        release.set()
        owner.close()
