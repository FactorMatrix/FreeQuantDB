"""Publish a synthetic V5 catalog and transfer unchanged Parquet through two loopback peers."""

import argparse
from datetime import datetime
import os
from pathlib import Path
import tempfile
from zoneinfo import ZoneInfo


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", nargs="?", type=Path, help="New example directory, defaults to a temporary path")
    args = parser.parse_args()
    root = args.directory.resolve() if args.directory else Path(tempfile.mkdtemp(prefix="fqdb-v5-"))
    if args.directory:
        root.mkdir(parents=True, exist_ok=False)
    public = root / "public"
    os.environ.update(FQDB_AUTOSTART="0", FQDB_USER_CONFIG=str(root / "user.json"),
                      FQDB_DEFAULT_CATALOG_SOURCE=str(public))
    print(f"Example directory  {root}", flush=True)

    import pyarrow as pa
    import pyarrow.parquet as pq

    import fqdb
    from fqdb.catalog.magnet import MagnetCatalog, package_path
    from fqdb.config import Config
    from fqdb.publish.catalog import export_public_catalog
    from fqdb.service.client import Client
    from fqdb.util import atomic_json, sha256

    def peer(name):
        config = Config(root / name).ensure()
        config.update(listen="127.0.0.1:0", discovery=False)
        return Client(config.root)

    scope = "demo/station/rainfall/by-observation"
    day = "2025-03-03"
    descriptor = package_path(scope, "20250303")
    table = pa.table({
        "station_id": ["east", "east"],
        "observed_at": [datetime(2025, 3, 3, 0, minute, tzinfo=ZoneInfo("Asia/Tokyo")) for minute in (10, 20)],
        "millimeters": [1.25, 2.5],
    })
    source = root / "sample.parquet"
    pq.write_table(table, source)
    author, reader, relay = (peer(name) for name in ("author", "reader", "relay"))
    try:
        MagnetCatalog(author.config.root).write_dataset(scope, {
            "schema_version": 5, "name": "Synthetic rainfall", "fields": table.column_names,
            "instrument_column": "station_id", "time_column": "observed_at", "kind": "event",
            "period_states": {"2025-03-04": "empty"},
        })
        atomic_json(author.config.root / "catalog/labels.json", {
            "market": {"demo": "演示"}, "asset": {"station": "测站"},
            "data_type": {"rainfall": "雨量"}, "frequency": {"by-observation": "按观测"},
        })
        receipt = author.call("catalog_describe", {"catalog_path": descriptor, "input_path": str(source)})
        export_public_catalog(author.config, public)
        expected = sha256(source)
        if receipt["package"]["sha256"] != expected:
            raise ValueError("Publication changed the Parquet bytes")
        print(f"Publish only  {public}")
        print(f"Info hash  {receipt['info_hash']}")

        for sender, receiver in ((author, reader), (reader, relay)):
            port = sender.call("provider_start", {"datasets": [scope]})["listen_port"]
            receiver.call("source", {"source": str(public / "index.json")})
            receiver.call("peers_add", {"ip": "127.0.0.1", "port": port})
            directory = receiver.config.root
            fqdb.download(scope, day, day, data_dir=directory, timeout=60)
            path = directory / "data" / descriptor.removesuffix(".json")
            if sha256(path) != expected:
                raise ValueError("Downloaded bytes differ from the original")
            print(f"{sender.config.root.name} 127.0.0.1:{port} -> {directory.name}  SHA-256 {expected}")
            sender.call("shutdown")

        frame = fqdb.load(scope, day, day, data_dir=relay.config.root, auto_download=False,
                          start_time=day + "T00:15:00+09:00", fields=["millimeters"])
        if frame["millimeters"].tolist() != [2.5]:
            raise ValueError("Unexpected projected rows")
        print(frame.to_string(index=False))
    finally:
        for client in (relay, reader, author):
            if client.endpoint():
                client.call("shutdown")


if __name__ == "__main__":
    main()
