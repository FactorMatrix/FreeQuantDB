"""Publish a synthetic Catalog v6 example with three independent datasets (flat, no-instrument, no-time)."""

import argparse
import os
from pathlib import Path
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", nargs="?", type=Path, help="New example directory, defaults to a temporary path")
    args = parser.parse_args()
    root = args.directory.resolve() if args.directory else Path(tempfile.mkdtemp(prefix="fqdb-v6-"))
    if args.directory:
        root.mkdir(parents=True, exist_ok=False)
    public = root / "public"
    os.environ.update(FQDB_AUTOSTART="0", FQDB_USER_CONFIG=str(root / "user.json"),
                      FQDB_DEFAULT_CATALOG_SOURCE=str(public))
    print(f"Example directory  {root}", flush=True)

    import pyarrow as pa
    import pyarrow.parquet as pq

    from fqdb.catalog.magnet_manifest import dataset_path, package_path, parse_dataset, parse_package, parse_root
    from fqdb.util import atomic_json, sha256

    def write_pkg(scope: str, period: str, table: pa.Table, daily_rows: dict, *, row_date_runs=None, instruments=None):
        rel = package_path(scope, period)
        pfile = public / rel.removesuffix(".json")
        pfile.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, pfile)
        digest = sha256(pfile)
        # Synthetic placeholder magnet for offline structure demonstration only (not a real BT seed).
        fake_btih = digest[:40]
        from fqdb.catalog.models import period_bounds
        kind = "year" if len(period) == 4 else "month" if len(period) == 6 else "day"
        start_date, end_date = period_bounds(kind, period)
        doc = {
            "start_date": start_date,
            "end_date": end_date,
            "rows": table.num_rows,
            "data_days": sum(1 for v in daily_rows.values() if v > 0),
            "size_bytes": pfile.stat().st_size,
            "sha256": digest,
            "magnet": f"magnet:?xt=urn:btih:{fake_btih}&dn={pfile.name}",
            "daily_rows": daily_rows,
        }
        if instruments is not None:
            doc["instruments"] = instruments
        if row_date_runs is not None:
            doc["row_date_runs"] = row_date_runs
        parse_package(rel, doc)
        atomic_json(public / rel, doc)
        return rel

    datasets = []
    packages = []

    # 1. Macro series without instrument_column
    s1 = "global/macro/indicator/monthly"
    d1 = {
        "schema_version": 6,
        "name": "Synthetic macro indicator",
        "fields": ["date", "value"],
        "time_column": "date",
        "kind": "indicator",
        "period_states": {"202610": 0},
    }
    parse_dataset(dataset_path(s1), d1)
    atomic_json(public / dataset_path(s1), d1)
    datasets.append(dataset_path(s1))
    packages.append(write_pkg(
        s1, "202611",
        pa.table({"date": [pa.scalar("2026-11-01")], "value": [101.5]}),
        {"2026-11-01": 1},
    ))

    # 2. Static multi-day snapshot without time_column (uses row_date_runs)
    s2 = "global/reference/region/snapshot"
    d2 = {
        "schema_version": 6,
        "name": "Synthetic region dictionary",
        "fields": ["code", "label"],
        "instrument_column": "code",
        "kind": "snapshot",
    }
    parse_dataset(dataset_path(s2), d2)
    atomic_json(public / dataset_path(s2), d2)
    datasets.append(dataset_path(s2))
    packages.append(write_pkg(
        s2, "202612",
        pa.table({"code": ["US", "CN", "US", "CN", "JP"], "label": ["USA", "China", "USA", "China", "Japan"]}),
        {"2026-12-01": 2, "2026-12-02": 0, "2026-12-03": 3},
        row_date_runs=[["2026-12-01", 2], ["2026-12-03", 3]],
        instruments=3,
    ))

    # 3. Custom third-party event scope with no labels/schema/state
    s3 = "demo/weather/rain/15m"
    d3 = {
        "schema_version": 6,
        "name": "Synthetic rain alerts",
        "fields": ["station", "event_date", "payload"],
        "instrument_column": "station",
        "time_column": "event_date",
        "kind": "alert",
        "period_states": {"2024": 0},
    }
    parse_dataset(dataset_path(s3), d3)
    atomic_json(public / dataset_path(s3), d3)
    datasets.append(dataset_path(s3))
    packages.append(write_pkg(
        s3, "20250303",
        pa.table({"station": ["east"], "event_date": [pa.scalar("2025-03-03")], "payload": ['{"mm":1.2}']}),
        {"2025-03-03": 1},
        instruments=1,
    ))

    root_doc = {"schema_version": 6, "datasets": datasets, "packages": packages}
    parse_root(root_doc)
    atomic_json(public / "index.json", root_doc)
    print(f"Validated v6 synthetic catalog at {public} ({len(datasets)} datasets, {len(packages)} packages)")


if __name__ == "__main__":
    main()
