"""End-to-end generic scope & contract-driven architecture regression tests."""

from dataclasses import fields as dataclass_fields
from datetime import date
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import fqdb
from fqdb.backend.repositories.metadata import Store
from fqdb.catalog.magnet import MagnetCatalog, package_path
from fqdb.catalog.models import Entry
from fqdb.util import FQDBError, sha256
from gateway_helpers import loopback_config


def _write_dataset_and_package(root, scope, table, index_body, period="20261224", day="2026-12-24"):
    from fqdb.catalog.models import period_bounds

    rel_data = package_path(scope, period).removesuffix(".json")
    data_path = root / "data" / rel_data
    data_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, data_path)
    digest = sha256(data_path)
    catalog = MagnetCatalog(root)
    catalog.write_dataset(scope, {"schema_version": 6, **index_body})
    kind = "year" if len(period) == 4 else "month" if len(period) == 6 else "day"
    start_date, end_date = period_bounds(kind, period)
    payload = {
        "start_date": start_date,
        "end_date": end_date,
        "rows": len(table),
        "data_days": 1,
        "size_bytes": data_path.stat().st_size,
        "sha256": digest,
        "daily_rows": {day: len(table)},
    }
    if index_body.get("instrument_column"):
        payload["instruments"] = len(set(table[index_body["instrument_column"]].to_pylist()))
    catalog.write_package(scope, period, payload)
    return data_path, digest


def test_entry_model_uses_only_canonical_scope_identity():
    names = {f.name for f in dataclass_fields(Entry)}
    assert "scope" in names
    assert "dataset" not in names
    assert "frequency" not in names
    assert "local_hash" in names


def test_generic_datasets_no_frequency_no_instrument_no_time_and_deep_scopes(data_root):
    root = loopback_config(data_root / "SYNTHETIC-generic").root
    day = "2026-12-24"

    # 1. Macro series: 3-level scope, no frequency, no instrument_column
    macro_scope = "cn/macro/gdp"
    _, macro_sha = _write_dataset_and_package(
        root,
        macro_scope,
        pa.table({"date": [date.fromisoformat(day)], "gdp": [126.06]}),
        {"name": "China GDP", "time_column": "date", "fields": ["date", "gdp"]},
    )

    # 2. Static reference table: 1-level scope, no frequency, no instrument_column, no time_column
    #    with TWO snapshots across different years to prove timeless reads need NO start/end dates!
    static_scope = "taxonomy"
    _, static_sha = _write_dataset_and_package(
        root,
        static_scope,
        pa.table({"code": ["SW2021"], "label": ["Shenwan 2021"]}),
        {"name": "Taxonomy", "fields": ["code", "label"]},
        period="2025",
        day="2025-01-01",
    )
    _, static_sha_2 = _write_dataset_and_package(
        root,
        static_scope,
        pa.table({"code": ["CITICS2019"], "label": ["CITICS 2019"]}),
        {"name": "Taxonomy", "fields": ["code", "label"]},
        period="2026",
        day="2026-01-01",
    )

    # 3. Deep 6-level third-party dataset with numeric segment AND a scope ending in /1m
    #    that must NEVER trigger built-in financial market bar logic
    deep_scope = "vendor/lab/2000/site/sensor/readings"
    _, deep_sha = _write_dataset_and_package(
        root,
        deep_scope,
        pa.table({
            "node_id": ["NODE-1", "NODE-2"],
            "obs_day": [date.fromisoformat(day)] * 2,
            "reading": [42.5, 43.0],
        }),
        {
            "name": "Deep Sensor Readings",
            "instrument_column": "node_id",
            "time_column": "obs_day",
            "fields": ["node_id", "obs_day", "reading"],
        },
    )
    non_market_1m_scope = "thirdparty/iot/2000/1m"
    _, iot_sha = _write_dataset_and_package(
        root,
        non_market_1m_scope,
        pa.table({"date": [date.fromisoformat(day)], "celsius": [21.5]}),
        {"name": "IoT 1m Sensor", "time_column": "date", "fields": ["date", "celsius"]},
    )

    # Offline SDK loads with BT sharing off — auto-adopts via SHA-256 without forging BT info_hash
    macro_df = fqdb.load(macro_scope, day, day, data_dir=root, auto_download=False)
    assert macro_df.to_dict("records") == [{"date": date.fromisoformat(day), "gdp": 126.06}]

    # Timeless dataset MUST load cleanly WITHOUT passing start or end dates!
    static_df = fqdb.load(static_scope, data_dir=root, auto_download=False)
    assert static_df.to_dict("records") == [
        {"code": "SW2021", "label": "Shenwan 2021"},
        {"code": "CITICS2019", "label": "CITICS 2019"},
    ]

    deep_df = fqdb.load(
        deep_scope, day, day, instruments="NODE-2", fields=["reading"], data_dir=root, auto_download=False
    )
    assert deep_df.to_dict("records") == [{"node_id": "NODE-2", "obs_day": date.fromisoformat(day), "reading": 43.0}]

    iot_df = fqdb.load(non_market_1m_scope, day, day, data_dir=root, auto_download=False)
    assert iot_df.to_dict("records") == [{"date": date.fromisoformat(day), "celsius": 21.5}]

    # Verify non-BT SHA-256-only packages never forge 40-char BT info_hash
    store = Store(root)
    for scope, expected_sha in ((macro_scope, macro_sha), (deep_scope, deep_sha), (non_market_1m_scope, iot_sha)):
        [(entry, _)] = store.active(scope)
        assert entry.info_hash is None
        assert entry.local_hash == f"sha256-{expected_sha}"
        assert entry.storage_id == f"sha256-{expected_sha}"
        assert entry.local_hash != expected_sha[:40]
    static_entries = {e.local_hash for e, _ in store.active(static_scope)}
    assert static_entries == {f"sha256-{static_sha}", f"sha256-{static_sha_2}"}

    # Top-level SDK alias, list_datasets, dataset_schema, get_schema all work uniformly on scope
    fqdb.register_alias("deep_sensor", deep_scope, data_dir=root)
    assert fqdb.load("deep_sensor", day, day, instruments="NODE-1", fields=["reading"],
                     data_dir=root, auto_download=False)["reading"].tolist() == [42.5]
    available = fqdb.query.list_datasets(data_dir=root)
    assert {macro_scope, static_scope, deep_scope, non_market_1m_scope} <= set(available)
    assert fqdb.query.dataset_schema("deep_sensor", data_dir=root)["time_column"] == "obs_day"
    assert fqdb.get_schema(deep_scope, data_dir=root)["fields"]

    # Incomplete prefix scope must NEVER implicitly infer a child scope
    with pytest.raises(FQDBError):
        fqdb.load("vendor/lab/2000", day, day, data_dir=root, auto_download=False)
    with pytest.raises(FQDBError):
        fqdb.load("cn/stock/base", day, day, data_dir=root, auto_download=False)


def test_third_party_dataset_full_lifecycle_register_publish_bt_download_verify_and_load(data_root):
    import pandas as pd
    from fqdb.publish.catalog import export_public_catalog
    from fqdb.publish.publisher import Publisher
    from fqdb.service.client import Client
    from gateway_helpers import wait_for

    publisher_root = loopback_config(data_root / "SYNTHETIC-3p-pub").root
    consumer_root = loopback_config(data_root / "SYNTHETIC-3p-con").root
    mirror_dir = data_root / "SYNTHETIC-3p-mirror"

    # Numeric segment + timeless static reference dataset published via unified Publisher(store).publish(scope, ...)
    scope = "custom/constituent/2000/member"
    pub_client = Client(publisher_root)
    con_client = Client(consumer_root)
    try:
        pub_client.ensure()
        # Register generic third-party dataset via resident workbench HTTP register API (no market/frequency rules!)
        registered = pub_client.call("register", {
            "scope": scope,
            "name": "CSI 2000 Members",
            "fields": {"member_code": "string", "weight": "float64"},
            "instrument_column": "member_code",
            "time_column": None,
        })
        assert registered["scope"] == scope

        pub_store = Store(publisher_root)
        frame = pd.DataFrame({"member_code": ["A001", "A002"], "weight": [0.6, 0.4]})
        # Generic publication explicitly rejects unsupported market-only flags instead of ignoring them silently.
        with pytest.raises(FQDBError, match="custom version"):
            Publisher(pub_store).publish(scope, frame, version=2, granularity="year", period="2026")
        with pytest.raises(FQDBError, match="trading_dates"):
            Publisher(pub_store).publish(scope, frame, granularity="year", period="2026", trading_dates=["2026-01-01"])
        with pytest.raises(FQDBError, match="complete/as_of"):
            Publisher(pub_store).publish(scope, frame, granularity="year", period="2026", complete=True)
        with pytest.raises(FQDBError, match="complete/as_of"):
            Publisher(pub_store).publish(scope, frame, granularity="year", period="2026", as_of="2026-01-01")
        verified = []
        progress_events = []
        published = Publisher(pub_store, verify_seed=verified.append).publish(
            scope, frame, granularity="year", period="2026",
            progress=lambda done, total, msg: progress_events.append((done, total, msg)),
        )
        assert len(published["entries"]) == 1
        assert len(verified) == 1 and verified[0].scope == scope
        assert progress_events == [(1, 1, "published 2026")]
        entry_info = published["entries"][0]
        assert entry_info["scope"] == scope
        assert len(entry_info["info_hash"]) == 40

        export_public_catalog(pub_store, mirror_dir)
        seed = pub_client.call("provider_start", {"scopes": [scope]})
        wait_for(lambda: len(pub_client.get("/api/status")["transfers"]) == 1, timeout=20)
        port = pub_client.get("/api/status")["listen_port"]

        con_client.ensure()
        con_client.call("source", {"source": str(mirror_dir)})
        con_client.call("peers_add", {"ip": "127.0.0.1", "port": port})

        # Download & verify over real local BT, then read timeless dataset WITHOUT start/end dates!
        dl = fqdb.download(scope, data_dir=consumer_root, timeout=40)
        assert dl["status"] == "complete", dl
        loaded = fqdb.load(scope, data_dir=consumer_root, auto_download=False)
        assert loaded.to_dict("records") == [
            {"member_code": "A001", "weight": 0.6},
            {"member_code": "A002", "weight": 0.4},
        ]
        # Instrument filtering also works on the third-party dataset without dates
        one = fqdb.load(scope, instruments="A002", data_dir=consumer_root, auto_download=False)
        assert one.to_dict("records") == [{"member_code": "A002", "weight": 0.4}]
    finally:
        if pub_client.endpoint():
            pub_client.call("shutdown")
        if con_client.endpoint():
            con_client.call("shutdown")


def test_legacy_sqlite_rebuilds_cleanly_while_preserving_raw_data_adoption_and_seeding(data_root):
    import json
    import pandas as pd
    from fqdb.publish.paths import immutable_metadata
    from fqdb.publish.publisher import Publisher
    from fqdb.schema.registry import base_dataset
    from fqdb.service.client import Client
    from gateway_helpers import wait_for

    # 1. Publish a real local package with Parquet, v6 catalog descriptor, .btmeta, and a .fastresume file in .state/state.
    root = loopback_config(data_root / "SYNTHETIC-legacy-rebuild").root
    store = Store(root)
    scope = "custom/metrics/daily"
    store.register({
        "scope": scope,
        "name": "Custom Metrics",
        "fields": {"code": "string", "val": "float64"},
        "instrument_column": "code",
        "time_column": None,
    })
    frame = pd.DataFrame({"code": ["X1", "X2"], "val": [1.5, 2.5]})
    published = Publisher(store).publish(scope, frame, granularity="year", period="2026")
    entry_dict = published["entries"][0]
    entry_obj = Entry.from_dict(entry_dict)
    info_hash = entry_dict["info_hash"]
    parquet_path = root / entry_dict["file"]
    catalog_path = root / "catalog" / (entry_dict["file"].removeprefix("data/") + ".json")
    btmeta_path = immutable_metadata(root, entry_obj)
    fastresume_path = root / ".state/state" / f"{'f' * 40}.fastresume"
    fastresume_path.write_bytes(b"synthetic-fastresume-marker")

    parquet_bytes = parquet_path.read_bytes()
    catalog_bytes = catalog_path.read_bytes()
    btmeta_bytes = btmeta_path.read_bytes()
    fastresume_bytes = fastresume_path.read_bytes()

    # 2. Replace index.sqlite3 with an incompatible legacy v0.2.7/v0.2.8 SQLite database.
    db = root / ".state/state/index.sqlite3"
    for suffix in ("", "-wal", "-shm"):
        p = db.parent / (db.name + suffix)
        if p.exists():
            p.unlink()
    legacy_stock = base_dataset("stock")
    with sqlite3.connect(db) as conn:
        conn.executescript(f"""
            CREATE TABLE datasets(id TEXT PRIMARY KEY, body TEXT NOT NULL);
            CREATE TABLE entries(hash TEXT PRIMARY KEY, dataset TEXT, frequency TEXT, day TEXT,
                version INTEGER, body TEXT NOT NULL, UNIQUE(dataset, frequency, day, version));
            CREATE TABLE active(dataset TEXT, frequency TEXT, day TEXT, hash TEXT,
                verified_at TEXT, mtime_ns INTEGER, size INTEGER, PRIMARY KEY(dataset, frequency, day));
            CREATE TABLE subscriptions(id TEXT PRIMARY KEY, body TEXT, next_run REAL DEFAULT 0);
            CREATE TABLE tasks(id TEXT PRIMARY KEY, body TEXT NOT NULL, status TEXT);
            INSERT INTO entries VALUES('{info_hash}', 'cn/stock/base', '1d', '2025-01-02', 1,
                '{{"dataset":"cn/stock/base","frequency":"1d","info_hash":"{info_hash}"}}');
            INSERT INTO active VALUES('cn/stock/base', '1d', '2025-01-02', '{info_hash}', '2025-01-02T00:00:00Z', 100, 123);
            INSERT INTO subscriptions VALUES('cn/stock/base/1d', '{{"dataset":"cn/stock/base","frequency":"1d","download":true}}', 10);
            INSERT INTO tasks VALUES('{info_hash}', '{{"kind":"day","entry":{{"dataset":"cn/stock/base","frequency":"1d"}}}}', 'queued');
        """)
        conn.execute("INSERT INTO datasets VALUES(?, ?)", (legacy_stock.id, json.dumps(legacy_stock.to_dict())))

    # 3. Re-opening backs up legacy DB and rebuilds a clean v2 index without touching raw files or BT metadata.
    rebuilt = Store(root)
    backups = list(db.parent.glob("index.sqlite3.legacy-*.bak"))
    assert len(backups) == 1
    with sqlite3.connect(db) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 2
        entry_cols = {row[1] for row in conn.execute("PRAGMA table_info(entries)")}
        active_cols = {row[1] for row in conn.execute("PRAGMA table_info(active)")}
    assert "scope" in entry_cols and "dataset" not in entry_cols and "frequency" not in entry_cols
    assert "scope" in active_cols and "dataset" not in active_cols and "frequency" not in active_cols
    assert parquet_path.read_bytes() == parquet_bytes
    assert catalog_path.read_bytes() == catalog_bytes
    assert btmeta_path.read_bytes() == btmeta_bytes
    assert fastresume_path.read_bytes() == fastresume_bytes

    # 4. Existing local data is automatically re-indexed, verified, readable via fqdb.load, and resumes BT seeding!
    loaded = fqdb.load(scope, data_dir=root, auto_download=False)
    assert loaded.to_dict("records") == [{"code": "X1", "val": 1.5}, {"code": "X2", "val": 2.5}]
    assert [e.info_hash for e, _ in rebuilt.active(scope)] == [info_hash]

    client = Client(root)
    try:
        client.ensure()
        wait_for(lambda: any(t["id"] == info_hash for t in client.get("/api/status")["transfers"]), timeout=20)
        status = client.get("/api/status")
        assert status["provider"] is True
        assert status["settings"]["auto_seed"] is True
        assert status["settings"]["upload_limit"] == 0
        # Legacy parent frequencies registration and legacy dataset/frequency subscriptions are explicitly rejected.
        with pytest.raises(FQDBError):
            client.call("register", {"id": "custom/legacy", "frequencies": ["1d", "1m"], "fields": {"a": "string"}})
        with pytest.raises(FQDBError):
            client.call("subscribe", {"dataset": scope, "download": True})
    finally:
        if client.endpoint():
            client.call("shutdown")

    # 5. Entry.from_dict rejects legacy dataset/frequency fields cleanly.
    with pytest.raises(FQDBError, match="canonical scope"):
        Entry.from_dict({**entry_dict, "dataset": "custom/metrics", "frequency": "daily"})

    # 6. Newer SQLite schema versions (> 2) fail explicitly without moving or rebuilding the DB.
    future_root = data_root / "SYNTHETIC-future-db"
    future_db = future_root / ".state/state/index.sqlite3"
    future_db.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(future_db) as conn:
        conn.execute("PRAGMA user_version = 99")
        conn.execute("CREATE TABLE future_only(id INTEGER PRIMARY KEY)")
    with pytest.raises(FQDBError, match="Unsupported index.sqlite3 schema version 99"):
        Store(future_root)
    assert list(future_db.parent.glob("index.sqlite3.legacy-*.bak")) == []


def test_java_cli_help_uses_canonical_scope_without_dataset_frequency_syntax():
    import subprocess
    from fqdb.backend.spring import _command

    res = subprocess.run([*_command(), "--help"], capture_output=True, text=True, check=True, timeout=30)
    assert "DATASET[/FREQUENCY]" not in res.stdout
    assert "plan|download|sync SCOPE" in res.stdout
    assert "subscribe [SCOPE]" in res.stdout
