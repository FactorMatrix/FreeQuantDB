from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from threading import Event

import pytest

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


def test_overview_and_package_browsing_share_one_catalog_scan(data_root, monkeypatch):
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
        assert views.browse("xx/stock/base", "1d", year="2025", month="01")["items"][0]["rows"] == 8
        assert views.browse("xx/stock/base", "1d", year="2025", month="02")["items"] == []
        assert views.browse("xx/stock/base", "1d", year="2025")["items"][0]["period"] == "20250101"
        assert scans == [None]
        views.coverage_index.invalidate()
        views.browse("xx/stock/base", "1d", year="2025", month="01")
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


def test_activity_overlay_matches_a_fresh_snapshot_for_overlapping_archives(tmp_path, monkeypatch):
    def package(kind, period, first, last, identity, local, receiving):
        dates = {(first + timedelta(days=i)).isoformat(): i % 4 for i in range((last - first).days + 1) }
        return {
            "path": f"SYNTHETIC/{period}.parquet.json", "period": period, "period_kind": kind,
            "start_date": first.isoformat(), "end_date": last.isoformat(), "daily_rows": dates,
            "rows": sum(dates.values()), "instruments": 1, "info_hash": identity * 40,
            "local_status": local, "magnet_status": "available",
            "status": "downloading" if receiving else "revision" if local == "new_version" else "missing",
            "task": {"status": "downloading"} if receiving else None,
        }

    year = package("year", "2024", date(2024, 1, 1), date(2024, 12, 31), "a", "new_version", False)
    february = package("month", "202402", date(2024, 2, 1), date(2024, 2, 29), "b", "new_version", True)
    day = package("day", "20240203", date(2024, 2, 3), date(2024, 2, 3), "c", "missing", False)
    day["daily_rows"]["2024-02-03"] = day["rows"] = 105
    index = {"scope": "xx/synthetic/base/1d", "provided_range": {
        "start_date": "2024-01-01", "end_date": "2024-12-31",
    }}
    before = CoverageSnapshot.build(tmp_path, index, [year, february, day])
    active = frozenset((year["info_hash"], day["info_hash"]))
    after = CoverageSnapshot.build(tmp_path, index, [
        year | {"status": "downloading", "task": {"status": "downloading"}},
        february | {"status": "revision", "task": None},
        day | {"status": "downloading", "task": {"status": "downloading"}},
    ])
    query = {"firstYear": 2023, "lastYear": 2025, "year": 2024, "month": 2}
    today = date(2025, 4, 7)
    process = CoreProcess()
    large_packets = []
    try:
        connection = process.warm()
        send = connection.request

        def observe(payload):
            if "packages" in payload:
                large_packets.append(payload["generation"])
            return send(payload)

        monkeypatch.setattr(connection, "request", observe)
        original = process.coverage(before, today, query)
        revised = process.coverage(before, today, query, active)
        assert process.coverage(before, today, query) == original
        assert large_packets == [before.generation]
        assert revised == process.coverage(after, today, query)
        assert revised["years"][1]["archive_status"] == "downloading"
        assert revised["months"][1]["archive_status"] == "revision"
        assert revised["days"][2]["download_status"] == "downloading"
        assert revised["years"][1]["revision_paths"] == [february["path"]]

        for operation in ("timeline", "scope", "stats", "browse"):
            options = {"operation": operation}
            if operation == "browse":
                options["filters"] = {"status": "downloading", "offset": 0, "limit": 2}
            assert process.coverage(before, today, options, active) == process.coverage(after, today, options)
    finally:
        process.close()


def test_large_missing_scope_checks_one_directory_without_hiding_escaping_links(data_root, monkeypatch):
    import json

    from fqdb.catalog import verification
    from fqdb.backend.services.core import Owner
    from gateway_helpers import loopback_config
    from test_magnet_web import _description, _index

    owner = Owner(loopback_config(data_root / "SYNTHETIC-client"))
    root = owner.store.root
    scope = "xx/synthetic/base/1d"
    catalog = owner.catalogs.catalog
    catalog.write_dataset(scope, _index(scope, ["symbol", "date"], "symbol", "date"))
    export = root / "catalog" / scope / "2024"
    for offset in range(128):
        day = date(2024, 1, 1) + timedelta(days=offset)
        path = export / f"{day.month:02d}" / (day.strftime("%Y%m%d") + ".parquet.json")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(_description(first=day.isoformat())), encoding="utf-8")
    outside = data_root / "SYNTHETIC-unrelated"
    outside.mkdir()
    resolved = []
    safe_path = verification.safe_path

    def count(root, relative, **kwargs):
        resolved.append(relative)
        return safe_path(root, relative, **kwargs)

    monkeypatch.setattr(verification, "safe_path", count)
    try:
        snapshot = catalog.scan(scope=scope, readonly=True)
        assert len(snapshot["packages"]) == 128
        assert {package["local_status"] for package in snapshot["packages"]} == {"missing"}
        assert not resolved

        visible = root / "data" / scope
        visible.mkdir(parents=True, exist_ok=True)
        assert catalog.scan(scope=scope, readonly=True) == snapshot
        assert not resolved
        try:
            (visible / "2024").symlink_to(outside, target_is_directory=True)
        except (NotImplementedError, OSError):
            pytest.skip("This platform does not permit creating symlinks.")
        escaped = catalog.scan(scope=scope, readonly=True)
        assert len(resolved) == len(escaped["packages"]) == 128
        assert {package["local_status"] for package in escaped["packages"]} == {"invalid"}
        assert len(list(outside.iterdir())) == 0
    finally:
        owner.close()
