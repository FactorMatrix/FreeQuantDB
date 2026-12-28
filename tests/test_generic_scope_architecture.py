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
    rel_data = package_path(scope, period).removesuffix(".json")
    data_path = root / "data" / rel_data
    data_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, data_path)
    digest = sha256(data_path)
    catalog = MagnetCatalog(root)
    catalog.write_dataset(scope, {"schema_version": 6, **index_body})
    payload = {
        "start_date": day,
        "end_date": day,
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
    static_scope = "taxonomy"
    _, static_sha = _write_dataset_and_package(
        root,
        static_scope,
        pa.table({"code": ["SW2021"], "label": ["Shenwan 2021"]}),
        {"name": "Taxonomy", "fields": ["code", "label"]},
    )

    # 3. Deep 6-level third-party dataset: no frequency, custom instrument/time columns
    deep_scope = "vendor/lab/region/site/sensor/readings"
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

    # Offline SDK loads with BT sharing off — auto-adopts via SHA-256 without forging BT info_hash
    macro_df = fqdb.load(macro_scope, day, day, data_dir=root, auto_download=False)
    assert macro_df.to_dict("records") == [{"date": date.fromisoformat(day), "gdp": 126.06}]

    static_df = fqdb.load(static_scope, day, day, data_dir=root, auto_download=False)
    assert static_df.to_dict("records") == [{"code": "SW2021", "label": "Shenwan 2021"}]

    deep_df = fqdb.load(
        deep_scope, day, day, instruments="NODE-2", fields=["reading"], data_dir=root, auto_download=False
    )
    assert deep_df.to_dict("records") == [{"reading": 43.0}]

    # Verify non-BT SHA-256-only packages never forge 40-char BT info_hash
    store = Store(root)
    for scope, expected_sha in ((macro_scope, macro_sha), (static_scope, static_sha), (deep_scope, deep_sha)):
        [(entry, _)] = store.active(scope)
        assert entry.info_hash is None
        assert entry.local_hash == f"sha256-{expected_sha}"
        assert entry.storage_id == f"sha256-{expected_sha}"
        assert entry.local_hash != expected_sha[:40]

    # Top-level SDK alias, list_datasets, dataset_schema, get_schema all work uniformly on scope
    fqdb.register_alias("deep_sensor", deep_scope, data_dir=root)
    assert fqdb.load("deep_sensor", day, day, instruments="NODE-1", fields=["reading"],
                     data_dir=root, auto_download=False)["reading"].tolist() == [42.5]
    available = fqdb.query.list_datasets(data_dir=root)
    assert {macro_scope, static_scope, deep_scope} <= set(available)
    assert fqdb.query.dataset_schema("deep_sensor", data_dir=root)["time_column"] == "obs_day"
    assert fqdb.get_schema(deep_scope, data_dir=root)["fields"]

    # Incomplete prefix scope must NEVER implicitly infer a child scope
    with pytest.raises(FQDBError):
        fqdb.load("vendor/lab/region", day, day, data_dir=root, auto_download=False)
    with pytest.raises(FQDBError):
        fqdb.load("cn/stock/base", day, day, data_dir=root, auto_download=False)


def test_legacy_sqlite_entries_and_active_migrate_cleanly_preserving_magnets(data_root):
    root = data_root / "SYNTHETIC-legacy-db"
    db = root / ".state/state/index.sqlite3"
    db.parent.mkdir(parents=True, exist_ok=True)
    h1, h2 = "a" * 40, "b" * 40
    with sqlite3.connect(db) as conn:
        conn.executescript(f"""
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
    store = Store(root)
    with sqlite3.connect(db) as conn:
        entry_cols = {row[1] for row in conn.execute("PRAGMA table_info(entries)")}
        active_cols = {row[1] for row in conn.execute("PRAGMA table_info(active)")}
    assert "scope" in entry_cols and "dataset" not in entry_cols and "frequency" not in entry_cols
    assert "scope" in active_cols and "dataset" not in active_cols and "frequency" not in active_cols
    assert [e.info_hash for e in store.entries("cn/stock/base/1d")] == [h1]
    assert [e.info_hash for e in store.entries("global")] == [h2]
    assert store.active("cn/stock/base/1d")[0][0].magnet == f"magnet:?xt=urn:btih:{h1}"
    assert store.active("global")[0][0].magnet == f"magnet:?xt=urn:btih:{h2}"
