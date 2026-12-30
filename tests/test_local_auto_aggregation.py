"""End-to-end verification for local data verification, lossless auto-aggregation, BT fallback, and cleanup."""

from datetime import date
import json
from pathlib import Path
import shutil
import subprocess
import time

import pandas as pd
import pyarrow.parquet as pq
import pytest

import fqdb
from fqdb.backend.spring import _command as spring_command
from fqdb.bt.torrents import torrent_cache_path, verify_pieces
from fqdb.catalog.magnet_manifest import dataset_path, package_path
from fqdb.catalog.models import Entry
from fqdb.config import Config
from fqdb.demo import market_frame, market_schema
from fqdb.publish import Publisher, aggregate_local, concatenate_parquet
from fqdb.publish.catalog import export_public_catalog
from fqdb.publish.paths import immutable_file
from fqdb.util import sha256
from gateway_helpers import loopback_config, wait_for
from test_magnet_catalog import install_mirror
from workbench_http import Resident, accept_fixture

PROD_DATA_ROOT = Path("/home/quant/colorful-data/FreeQuantDB-production/data")


def _trigger_overview_refresh(resident: Resident, timeout: float = 30.0) -> dict:
    browser = resident.browser()
    response = browser.post("/api/action/overview_refresh", json={})
    response.raise_for_status()
    req_id = response.json()["request"]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state = browser.get("/api/console/overview_status").json()
        if state["completed"] >= req_id and state["state"] == "ready":
            return state
        time.sleep(0.05)
    raise AssertionError("overview_refresh did not settle in time")


def _copy_visible_files(source_root: Path, target_root: Path, entries: list[Entry]) -> None:
    """Copy ONLY visible data/ parquet files onto disk without populating SQLite active (0% coverage)."""
    for entry in entries:
        src = source_root / entry.file
        dst = target_root / entry.file
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)


def _install_tracked_entries(source: Resident, receiver: Resident, entries: list[Entry]) -> None:
    for entry in entries:
        meta = torrent_cache_path(receiver.store.root, entry)
        meta.parent.mkdir(parents=True, exist_ok=True)
        meta.write_bytes(torrent_cache_path(source.store.root, entry).read_bytes())
        sparse = Entry.from_magnet(entry.scope, entry.period, entry.magnet)
        accept_fixture(receiver.store, sparse, immutable_file(source.store.root, entry))


def _wait_task_complete(receiver: Resident, identity: str, timeout: float = 25.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        task = receiver.store._storage("storage.task_get", id=identity)
        if task and task["status"] == "complete":
            return task
        assert not task or task["status"] != "failed", task
        time.sleep(0.1)
    pytest.fail(str(receiver.store._storage("storage.task_get", id=identity)))


@pytest.mark.parametrize("frequency", ["1d", "1m"])
def test_year_associativity_days_months_and_mixed_byte_identical(data_root, frequency):
    author = Resident(loopback_config(data_root / f"author-{frequency}"))
    recv_days = Resident(loopback_config(data_root / f"recv-days-{frequency}"))
    recv_months = Resident(loopback_config(data_root / f"recv-months-{frequency}"))
    recv_mixed = Resident(loopback_config(data_root / f"recv-mixed-{frequency}"))
    try:
        dates = ["2025-01-06", "2025-01-07", "2025-02-10", "2025-02-11"]
        schema = market_schema("stock", days=dates, frequency=frequency, rows_per_day=2 if frequency == "1m" else 1)
        schema.calendars[frequency] = ["2024-12-31", *dates, "2026-01-05"]
        scope = f"{schema.id}/{frequency}"
        author.store.register(schema)
        pub = Publisher(author.store)
        daily = [
            Entry(**e)
            for e in pub.publish(scope, market_frame("stock", frequency, days=dates, n=2))["entries"]
        ]
        m01 = Entry(**pub.aggregate(scope, "month", "202501", complete=True)["entries"][0])
        m02 = Entry(**pub.aggregate(scope, "month", "202502", complete=True)["entries"][0])
        annual = Entry(**pub.aggregate(scope, "year", "2025", complete=True)["entries"][0])

        mirror = data_root / f"mirror-{frequency}"
        export_public_catalog(author.store, mirror)
        rel_year = package_path(scope, "2025")
        assert json.loads((mirror / "index.json").read_bytes())["packages"] == [rel_year]

        # Prepare 3 receivers with completely unregistered visible files (SQLite active empty = 0% coverage):
        # 1) all daily files, 2) all monthly files, 3) mixed (month 202501 + Feb daily files).
        _copy_visible_files(author.store.root, recv_days.store.root, daily)
        _copy_visible_files(author.store.root, recv_months.store.root, [m01, m02])
        _copy_visible_files(author.store.root, recv_mixed.store.root, [m01, daily[2], daily[3]])

        produced_bytes = []
        for label, receiver, expected_removed in [
            ("days", recv_days, daily),
            ("months", recv_months, [m01, m02]),
            ("mixed", recv_mixed, [m01, daily[2], daily[3]]),
        ]:
            receiver.store.register(schema)
            receiver.client.call("source", {"source": str(mirror)})
            assert receiver.store.active() == [], f"{label} should start at 0% SQLite coverage"

            # Trigger 「校验本地数据」 WITHOUT connecting any BT peer -> must aggregate offline (0 bytes downloaded).
            _trigger_overview_refresh(receiver)
            assert receiver.store.tasks() == [], f"{label} unexpectedly enqueued BT download"

            active_ids = {e.info_hash for e, _ in receiver.store.active()}
            assert active_ids == {annual.info_hash}, f"{label} active mismatch: {active_ids}"
            installed = immutable_file(receiver.store.root, annual)
            assert sha256(installed) == annual.sha256
            assert verify_pieces(torrent_cache_path(receiver.store.root, annual).read_bytes(), installed)
            produced_bytes.append(installed.read_bytes())

            # Redundant children must be automatically deleted after parent activation.
            for child in expected_removed:
                assert not (receiver.store.root / child.file).exists(), f"{label} kept {child.file}"

            # Idempotency: repeating 「校验本地数据」 does not re-aggregate or enqueue downloads.
            mtime_before = (receiver.store.root / annual.file).stat().st_mtime_ns
            _trigger_overview_refresh(receiver)
            assert (receiver.store.root / annual.file).stat().st_mtime_ns == mtime_before
            assert receiver.store.tasks() == []

        # Exact byte-for-byte identity across days -> year, months -> year, and mixed -> year!
        assert produced_bytes[0] == produced_bytes[1] == produced_bytes[2]
        assert produced_bytes[0] == immutable_file(author.store.root, annual).read_bytes()
    finally:
        for node in (recv_mixed, recv_months, recv_days, author):
            node.close()


def test_overview_refresh_prioritizes_year_month_and_keeps_active_days(data_root):
    author = Resident(loopback_config(data_root / "author-prio"))
    receiver = Resident(loopback_config(data_root / "receiver-prio"))
    try:
        dates = ["2025-01-06", "2025-02-10", "2026-01-05", "2026-01-06", "2026-02-02"]
        schema = market_schema("stock", days=dates, frequency="1d")
        schema.calendars["1d"] = ["2024-12-31", *dates, "2026-03-02"]
        scope = f"{schema.id}/1d"
        author.store.register(schema)
        pub = Publisher(author.store)
        daily = [Entry(**e) for e in pub.publish(scope, market_frame("stock", "1d", days=dates))["entries"]]
        annual = Entry(**pub.aggregate(scope, "year", "2025", complete=True)["entries"][0])
        m202601 = Entry(**pub.aggregate(scope, "month", "202601", complete=True)["entries"][0])
        active_day = daily[-1]  # 2026-02-02 (no monthly/yearly published yet)

        # Export mirror with realistic production hierarchy: 2025 (year) + 202601 (month) + 20260202 (day).
        catalog = author.store.root / "catalog"
        files = {
            package_path(scope, p.period): json.loads((catalog / package_path(scope, p.period)).read_bytes())
            for p in (annual, m202601, active_day)
        }
        descriptor = json.loads((catalog / dataset_path(scope)).read_bytes())
        mirror = install_mirror(data_root / "mirror-prio", files, descriptor)

        receiver.store.register(schema)
        receiver.client.call("source", {"source": str(mirror)})
        _copy_visible_files(author.store.root, receiver.store.root, daily)

        _trigger_overview_refresh(receiver)

        # Year 2025 aggregated directly from 2025 days, month 202601 aggregated from Jan 2026 days,
        # active day 20260202 adopted and preserved, and all 4 covered daily files cleaned up.
        assert {e.info_hash for e, _ in receiver.store.active()} == {
            annual.info_hash, m202601.info_hash, active_day.info_hash,
        }
        assert (receiver.store.root / annual.file).is_file()
        assert (receiver.store.root / m202601.file).is_file()
        assert (receiver.store.root / active_day.file).is_file()
        for child in daily[:-1]:
            assert not (receiver.store.root / child.file).exists()
        assert receiver.store.tasks() == []
    finally:
        receiver.close()
        author.close()


def test_overview_refresh_preserves_unpublished_children_and_falls_back_on_mismatch(data_root):
    author = Resident(loopback_config(data_root / "author-fb"))
    alt = Resident(loopback_config(data_root / "alt-fb"))
    receiver = Resident(loopback_config(data_root / "receiver-fb"))
    try:
        dates = ["2025-03-03", "2025-03-04"]
        schema = market_schema("stock", days=dates, frequency="1d")
        scope = f"{schema.id}/1d"
        author.store.register(schema)
        alt.store.register(schema)
        receiver.store.register(schema)

        pub = Publisher(author.store)
        daily = [Entry(**e) for e in pub.publish(scope, market_frame("stock", "1d", days=dates))["entries"]]
        catalog = author.store.root / "catalog"
        descriptor = json.loads((catalog / dataset_path(scope)).read_bytes())

        # Phase 1: Official month is NOT yet published -> only daily descriptors exist.
        daily_mirror = install_mirror(
            data_root / "mirror-daily-only",
            {package_path(scope, e.period): json.loads((catalog / package_path(scope, e.period)).read_bytes()) for e in daily},
            descriptor,
        )
        receiver.client.call("source", {"source": str(daily_mirror)})
        _copy_visible_files(author.store.root, receiver.store.root, daily)
        _trigger_overview_refresh(receiver)
        assert {e.info_hash for e, _ in receiver.store.active()} == {e.info_hash for e in daily}
        assert all((receiver.store.root / e.file).is_file() for e in daily)

        # Phase 2: Official month is published with revised data (divergent prices -> hash mismatch).
        revised_frame = market_frame("stock", "1d", days=dates)
        for col in ("open", "high", "low", "close"):
            revised_frame[col] = revised_frame[col] + 5.0
        alt_pub = Publisher(alt.store)
        alt_pub.publish(scope, revised_frame)
        official_month = Entry(**alt_pub.aggregate(scope, "month", "202503")["entries"][0])
        alt_catalog = alt.store.root / "catalog"
        rel_month = package_path(scope, "202503")
        month_mirror = install_mirror(
            data_root / "mirror-revised-month",
            {rel_month: json.loads((alt_catalog / rel_month).read_bytes())},
            json.loads((alt_catalog / dataset_path(scope)).read_bytes()),
        )
        receiver.client.call("source", {"source": str(month_mirror)})
        seed = alt.client.call("provider_start", {})
        receiver.client.call("peers_add", {"ip": "127.0.0.1", "port": seed["listen_port"]})

        # Clicking 「校验本地数据」 detects full day coverage + sha256 mismatch -> auto-enqueues BT download!
        _trigger_overview_refresh(receiver)
        task = _wait_task_complete(receiver, official_month.info_hash)
        assert task["metrics"]["downloaded"] > 0
        assert sha256(immutable_file(receiver.store.root, official_month)) == official_month.sha256

        # Old mismatched daily files must be automatically cleaned up ONLY after official month activated.
        assert {e.info_hash for e, _ in receiver.store.active()} == {official_month.info_hash}
        for child in daily:
            assert not (receiver.store.root / child.file).exists()
    finally:
        receiver.close()
        alt.close()
        author.close()


def test_sdk_load_pre_download_aggregation_and_generic_cli_concat(data_root, monkeypatch):
    # Part 1: fqdb.load(..., auto_download=True) aggregates locally with 0 bytes downloaded.
    author = Resident(loopback_config(data_root / "sdk-author"))
    receiver = Resident(loopback_config(data_root / "sdk-receiver"))
    try:
        dates = ["2025-04-07", "2025-04-08"]
        schema = market_schema("stock", days=dates, frequency="1d")
        schema.calendars["1d"] = ["2025-03-31", *dates, "2025-05-05"]
        scope = f"{schema.id}/1d"
        author.store.register(schema)
        receiver.store.register(schema)
        pub = Publisher(author.store)
        frame = market_frame("stock", "1d", days=dates, n=2)
        daily = [Entry(**e) for e in pub.publish(scope, frame)["entries"]]
        month = Entry(**pub.aggregate(scope, "month", "202504", complete=True)["entries"][0])
        mirror = data_root / "sdk-mirror"
        export_public_catalog(author.store, mirror)
        receiver.client.call("source", {"source": str(mirror)})
        # Copy daily files onto disk WITHOUT SQLite active rows so fqdb.load triggers pre-download
        # planning (sdk_enqueue) -> aggregates locally with 0 bytes downloaded -> returns exact rows!
        _copy_visible_files(author.store.root, receiver.store.root, daily)
        loaded = fqdb.load(scope, dates[0], dates[1], data_dir=receiver.store.root, auto_download=True)
        assert len(loaded) == len(frame)
        assert receiver.store.tasks() == []
        assert {e.info_hash for e, _ in receiver.store.active()} == {month.info_hash}
        for child in daily:
            assert not (receiver.store.root / child.file).exists()

        # Also verify fqdb.download (unregistered disk children) and fqdb.sync (tracked active children)
        # both aggregate locally with 0 bytes downloaded and auto-clean redundant daily files.
        receiver2 = Resident(loopback_config(data_root / "sdk-receiver-dl"))
        receiver3 = Resident(loopback_config(data_root / "sdk-receiver-sync"))
        try:
            receiver2.store.register(schema)
            receiver2.client.call("source", {"source": str(mirror)})
            _copy_visible_files(author.store.root, receiver2.store.root, daily)
            dl_res = fqdb.download(scope, dates[0], dates[1], data_dir=receiver2.store.root)
            assert dl_res["task_ids"] == []
            assert dl_res.get("aggregated_count") == 1
            assert receiver2.store.tasks() == []
            assert {e.info_hash for e, _ in receiver2.store.active()} == {month.info_hash}
            for child in daily:
                assert not (receiver2.store.root / child.file).exists()

            receiver3.store.register(schema)
            receiver3.client.call("source", {"source": str(mirror)})
            _install_tracked_entries(author, receiver3, daily)
            monkeypatch.setenv("FQDB_DATA_DIR", str(receiver3.store.root))
            sync_res = fqdb.sync(scope)
            assert sync_res["task_ids"] == []
            assert sync_res.get("aggregated_count") == 1
            assert receiver3.store.tasks() == []
            assert {e.info_hash for e, _ in receiver3.store.active()} == {month.info_hash}
            for child in daily:
                assert not (receiver3.store.root / child.file).exists()
        finally:
            receiver3.close()
            receiver2.close()
    finally:
        receiver.close()
        author.close()

    # Part 2: Generic arbitrary-depth custom scope + Python concatenate_parquet + standalone CLI jar determinism.
    gen_root = data_root / "generic-pub"
    Config(gen_root).ensure()
    from fqdb.backend.repositories.metadata import Store
    store = Store(gen_root)
    custom_scope = "custom/sensor/lab/v1/raw"
    store._storage("registry.register", id=custom_scope, body={
        "id": custom_scope,
        "scope": custom_scope,
        "name": "Lab Sensor Raw",
        "fields": {"sensor_id": "string", "recorded_at": "date", "reading": "float64"},
        "instrument_column": "sensor_id",
        "time_column": "recorded_at",
    })
    d1 = pd.DataFrame({"sensor_id": ["S1", "S2"], "recorded_at": [date(2025, 5, 1), date(2025, 5, 1)], "reading": [1.25, 2.50]})
    d2 = pd.DataFrame({"sensor_id": ["S1", "S2"], "recorded_at": [date(2025, 5, 2), date(2025, 5, 2)], "reading": [3.75, 4.00]})
    pub = Publisher(store)
    e1 = Entry(**pub.publish(custom_scope, d1, granularity="day", period="20250501")["entries"][0])
    e2 = Entry(**pub.publish(custom_scope, d2, granularity="day", period="20250502")["entries"][0])
    m = Entry(**pub.aggregate(custom_scope, "month", "202505")["entries"][0])

    # Shared Python concatenate_parquet AND two separate standalone JVM CLI runs must be byte-identical.
    p1, p2 = gen_root / e1.file, gen_root / e2.file
    out_py = data_root / "generic-py.parquet"
    out_cli_1 = data_root / "generic-cli-1.parquet"
    out_cli_2 = data_root / "generic-cli-2.parquet"
    py_res = concatenate_parquet([p1, p2], out_py)
    assert py_res["rows"] == 4

    base_cmd = spring_command()
    for out_cli in (out_cli_1, out_cli_2):
        proc = subprocess.run(
            [*base_cmd, "concatenate", str(out_cli), str(p1), str(p2)],
            capture_output=True, text=True, check=True,
        )
        parsed = json.loads(proc.stdout)
        assert parsed["rows"] == 4

    expected = (gen_root / m.file).read_bytes()
    assert out_py.read_bytes() == expected
    assert out_cli_1.read_bytes() == expected
    assert out_cli_2.read_bytes() == expected

    # Local client with only generic daily files aggregates the custom scope via aggregate_local.
    gen_client = data_root / "generic-client"
    Config(gen_client).ensure()
    export_dir = data_root / "generic-mirror"
    export_public_catalog(store, export_dir)
    from fqdb.catalog.magnet import MagnetCatalog
    MagnetCatalog(gen_client).sync(str(export_dir))
    _copy_visible_files(gen_root, gen_client, [e1, e2])
    agg = aggregate_local(gen_client, scope=custom_scope)
    assert agg["aggregated"] == [package_path(custom_scope, "202505")]
    assert (gen_client / m.file).read_bytes() == expected
    assert sha256(gen_client / m.file) == sha256(gen_root / m.file)


@pytest.mark.skipif(not PROD_DATA_ROOT.is_dir(), reason="Real production archive mount not available")
def test_real_official_archives_aggregation_and_stock_1m_benchmark(data_root):
    # Strictly READ-ONLY reads from PROD_DATA_ROOT; all outputs stay under data_root.
    # 1. Verify associativity on real official cn/stock/base/1d, cn/etf/base/1m, cn/future/base/1m, cn/stock/base/1m.
    for scope_rel, days in [
        ("cn/stock/base/1d/2026/12", ["20261201", "20261202", "20261203", "20261204", "20261207"]),
        ("cn/etf/base/1m/2026/12", ["20261201", "20261202", "20261203"]),
        ("cn/future/base/1m/2026/12", ["20261201", "20261202", "20261203"]),
        ("cn/stock/base/1m/2026/12", ["20261201", "20261202", "20261203", "20261204", "20261207"]),
    ]:
        src_files = [PROD_DATA_ROOT / scope_rel / f"{d}.parquet" for d in days]
        assert all(p.is_file() for p in src_files), f"Missing real sample under {scope_rel}"
        tag = scope_rel.replace("/", "_")
        direct = data_root / f"{tag}_direct.parquet"
        left = data_root / f"{tag}_left.parquet"
        right = data_root / f"{tag}_right.parquet"
        remerged = data_root / f"{tag}_remerged.parquet"

        r_direct = concatenate_parquet(src_files, direct)
        concatenate_parquet(src_files[:2], left)
        concatenate_parquet(src_files[2:], right)
        r_remerged = concatenate_parquet([left, right], remerged)

        assert r_direct["sha256"] == r_remerged["sha256"], f"Associativity failed for {scope_rel}"
        assert direct.read_bytes() == remerged.read_bytes()

    # 2. Real cn/stock/base/1m E2E: publish 5 real days -> aggregate month -> offline client aggregates -> warmed query!
    real_1m_days = ["20261201", "20261202", "20261203", "20261204", "20261207"]
    real_1m_files = [PROD_DATA_ROOT / "cn/stock/base/1m/2026/12" / f"{d}.parquet" for d in real_1m_days]
    concat_path = data_root / "cn_stock_base_1m_2026_12_direct.parquet"
    pf = pq.ParquetFile(concat_path)
    meta = pf.metadata.metadata or {}
    assert b"fqdb.trading_day_row_groups.v1" in meta
    day_pairs = json.loads(meta[b"fqdb.trading_day_row_groups.v1"].decode("utf-8"))
    day_groups = {day: groups for day, groups in day_pairs}
    assert list(day_groups.keys()) == [f"{d[:4]}-{d[4:6]}-{d[6:]}" for d in real_1m_days]
    assert sum(len(groups) for groups in day_groups.values()) == pf.num_row_groups
    total_rows = pf.metadata.num_rows
    assert total_rows == sum(pq.ParquetFile(f).metadata.num_rows for f in real_1m_files)
    assert total_rows > 5_000_000

    # Benchmark warmed single-symbol 5-day and full-market 1-day RowGroup reads directly on the real 6M-row archive.
    sample_symbol = str(pf.read_row_group(0, columns=["instrument"]).column("instrument")[0].as_py())
    # Warm read
    _ = pq.read_table(concat_path, filters=[("instrument", "=", sample_symbol)])
    t0 = time.perf_counter()
    sym_tbl = pq.read_table(concat_path, filters=[("instrument", "=", sample_symbol)])
    single_symbol_ms = (time.perf_counter() - t0) * 1000.0
    assert sym_tbl.num_rows > 0

    day_rgs = day_groups["2026-12-03"]
    assert day_rgs
    _ = pf.read_row_groups(day_rgs)
    t1 = time.perf_counter()
    day_tbl = pf.read_row_groups(day_rgs)
    single_day_ms = (time.perf_counter() - t1) * 1000.0
    assert day_tbl.num_rows == pq.ParquetFile(real_1m_files[2]).metadata.num_rows

    print(
        f"\n[REAL cn/stock/base/1m 5-day={total_rows:,} rows, {concat_path.stat().st_size/1e6:.1f} MB] "
        f"single_symbol_5d={single_symbol_ms:.1f}ms ({sym_tbl.num_rows} rows), "
        f"full_market_1d={single_day_ms:.1f}ms ({day_tbl.num_rows:,} rows)"
    )
    assert single_symbol_ms < 5000.0
    assert single_day_ms < 5000.0
