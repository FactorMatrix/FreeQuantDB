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
    assert deep_df.to_dict("records") == [{"reading": 43.0}]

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
        published = Publisher(pub_store).publish(scope, frame, granularity="year", period="2026")
        assert len(published["entries"]) == 1
        entry_info = published["entries"][0]
        assert entry_info["scope"] == scope
        assert len(entry_info["info_hash"]) == 40

        export_public_catalog(pub_store, mirror_dir)
        seed = pub_client.call("provider_start", {"datasets": [scope]})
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


def test_legacy_sqlite_migration_preserves_data_and_rolls_back_conflicts(data_root):
    import json
    from fqdb.schema.digest import contract_hash
    from fqdb.schema.registry import base_dataset

    # 1. Clean migration of legacy entries + active + legacy parent datasets row
    root = data_root / "SYNTHETIC-legacy-db"
    db = root / ".state/state/index.sqlite3"
    db.parent.mkdir(parents=True, exist_ok=True)
    h1, h2 = "a" * 40, "b" * 40
    legacy_stock = base_dataset("stock")
    legacy_hash = contract_hash(legacy_stock)
    with sqlite3.connect(db) as conn:
        conn.executescript(f"""
            CREATE TABLE datasets(id TEXT PRIMARY KEY, body TEXT NOT NULL);
            CREATE TABLE dataset_patterns(id TEXT PRIMARY KEY, rules TEXT NOT NULL);
            CREATE TABLE entries(hash TEXT PRIMARY KEY, dataset TEXT, frequency TEXT, day TEXT,
                version INTEGER, body TEXT NOT NULL, UNIQUE(dataset, frequency, day, version));
            CREATE TABLE active(dataset TEXT, frequency TEXT, day TEXT, hash TEXT,
                verified_at TEXT, mtime_ns INTEGER, size INTEGER, PRIMARY KEY(dataset, frequency, day));
            INSERT INTO entries VALUES('{h1}', 'cn/stock/base', '1d', '2025-01-02', 1,
                '{{"dataset":"cn/stock/base","frequency":"1d","trading_date":"2025-01-02","period":"20250102","period_kind":"day","start_date":"2025-01-02","end_date":"2025-01-02","version":1,"file":"data/cn/stock/base/1d/2025/01/20250102.parquet","size":123,"sha256":null,"info_hash":"{h1}","magnet":"magnet:?xt=urn:btih:{h1}","timezone":null,"source":null,"license":null,"synthetic":null,"published_at":null,"schema_version":2,"format_version":2}}');
            INSERT INTO active VALUES('cn/stock/base', '1d', '2025-01-02', '{h1}', '2025-01-02T00:00:00Z', 100, 123);
            INSERT INTO entries VALUES('{h2}', 'global', '', '2025-01-02', 1,
                '{{"dataset":"global","frequency":"","trading_date":"2025-01-02","period":"20250102","period_kind":"day","start_date":"2025-01-02","end_date":"2025-01-02","version":1,"file":"data/global/2025/01/20250102.parquet","size":456,"sha256":null,"info_hash":"{h2}","magnet":"magnet:?xt=urn:btih:{h2}","timezone":null,"source":null,"license":null,"synthetic":null,"published_at":null,"schema_version":2,"format_version":2}}');
            INSERT INTO active VALUES('global', '', '2025-01-02', '{h2}', '2025-01-02T00:00:00Z', 200, 456);
        """)
        conn.execute("INSERT INTO datasets VALUES(?, ?)", (legacy_stock.id, json.dumps(legacy_stock.to_dict())))
        conn.execute("INSERT INTO dataset_patterns VALUES(?, ?)", (legacy_stock.id, json.dumps({"SZ": "^[0-9]{6}\\.SZ$"})))
    store = Store(root)
    # Re-opening is strictly idempotent
    store = Store(root)
    with sqlite3.connect(db) as conn:
        entry_cols = {row[1] for row in conn.execute("PRAGMA table_info(entries)")}
        active_cols = {row[1] for row in conn.execute("PRAGMA table_info(active)")}
        dataset_ids = {row[0] for row in conn.execute("SELECT id FROM datasets")}
        pattern_ids = {row[0] for row in conn.execute("SELECT id FROM dataset_patterns")}
    assert "scope" in entry_cols and "dataset" not in entry_cols and "frequency" not in entry_cols
    assert "scope" in active_cols and "dataset" not in active_cols and "frequency" not in active_cols
    assert dataset_ids == {"cn/stock/base/1d", "cn/stock/base/1m"}
    assert pattern_ids == {"cn/stock/base/1d", "cn/stock/base/1m"}
    migrated_daily = store._storage("registry.dataset", id="cn/stock/base/1d")
    assert legacy_hash in migrated_daily["legacy_schema_hashes"]
    assert [e.info_hash for e in store.entries("cn/stock/base/1d")] == [h1]
    assert [e.info_hash for e in store.entries("global")] == [h2]
    assert store.active("cn/stock/base/1d")[0][0].magnet == f"magnet:?xt=urn:btih:{h1}"
    assert store.active("global")[0][0].magnet == f"magnet:?xt=urn:btih:{h2}"

    # 2. Conflicting normalized scopes in legacy entries MUST fail explicitly & roll back without losing rows
    conflict_root = data_root / "SYNTHETIC-conflict-db"
    conflict_db = conflict_root / ".state/state/index.sqlite3"
    conflict_db.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(conflict_db) as conn:
        conn.executescript(f"""
            CREATE TABLE entries(hash TEXT PRIMARY KEY, dataset TEXT, frequency TEXT, day TEXT,
                version INTEGER, body TEXT NOT NULL, UNIQUE(dataset, frequency, day, version));
            CREATE TABLE active(dataset TEXT, frequency TEXT, day TEXT, hash TEXT,
                verified_at TEXT, mtime_ns INTEGER, size INTEGER, PRIMARY KEY(dataset, frequency, day));
            INSERT INTO entries VALUES('{h1}', 'cn/stock/base', '1d', '2025-01-02', 1, '{{"magnet":"m1"}}');
            INSERT INTO entries VALUES('{h2}', 'cn/stock/base/1d', '', '2025-01-02', 1, '{{"magnet":"m2"}}');
        """)
    with pytest.raises(FQDBError, match="conflict"):
        Store(conflict_root)
    with sqlite3.connect(conflict_db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM entries").fetchone()[0] == 2


def test_java_cli_help_uses_canonical_scope_without_dataset_frequency_syntax():
    import subprocess
    from fqdb.backend.spring import _command

    res = subprocess.run([*_command(), "--help"], capture_output=True, text=True, check=True, timeout=30)
    assert "DATASET[/FREQUENCY]" not in res.stdout
    assert "plan|download|sync SCOPE" in res.stdout
    assert "subscribe [SCOPE]" in res.stdout
