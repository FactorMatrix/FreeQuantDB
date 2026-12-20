"""Exercise independent V5 publishers and a clean third peer, using loopback only."""

from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import fqdb
from fqdb.catalog.magnet import MagnetCatalog, package_path
from fqdb.publish.catalog import export_public_catalog
from fqdb.query import MissingDataError
from fqdb.service.client import Client
from fqdb.util import FQDBError, atomic_json, sha256
from gateway_helpers import loopback_config
from test_gateway_autoseed import download_magnet
from test_gateway_autosync import share_ready, subscription
from test_gateway_lifecycle import shutdown, wait_for
from test_magnet_catalog import http_mirror

SCOPE = "lab/sensors/humidity/per-sample"
DAY = "2025-03-03"


def test_independent_subscription_revision_read_and_relay(data_root, monkeypatch):
    author = Client(loopback_config(data_root / "author").root)
    reader = Client(loopback_config(data_root / "reader").root)
    public = data_root / "public"
    other = data_root / "other"
    other.mkdir()
    atomic_json(other / "index.json", {"schema_version": 5, "datasets": [], "packages": []})
    monkeypatch.setenv("FQDB_DEFAULT_CATALOG_SOURCE", str(other))
    descriptor = package_path(SCOPE, "20250303")
    local = reader.config.root / "data" / descriptor.removesuffix(".json")

    def publish(value):
        parquet = data_root / "measurements.parquet"
        pq.write_table(pa.table({
            "sensor": ["B", "A"], "sample_day": [date.fromisoformat(DAY)] * 2, "humidity": [32, value],
        }), parquet)
        receipt = author.call("catalog_describe", {"catalog_path": descriptor, "input_path": str(parquet)})
        export_public_catalog(author.config, public)
        assert receipt["package"]["sha256"] == sha256(parquet)
        seed = author.call("provider_start", {"datasets": [SCOPE]})
        return receipt, seed["listen_port"]

    try:
        MagnetCatalog(author.config.root).write_dataset(SCOPE, {
            "schema_version": 5, "name": "Synthetic measurements", "kind": "event",
            "fields": ["sensor", "sample_day", "humidity"], "instrument_column": "sensor",
            "time_column": "sample_day", "period_states": {"2025-03-04": "empty"},
        })
        atomic_json(author.config.root / "catalog/labels.json", {"asset": {"sensors": "传感器"}})
        first, port = publish(10)
        with http_mirror(public) as (url, requests):
            reader.call("source", {"source": url})
            reader.call("source", {"source": str(other)})
            reader.call("peers_add", {"ip": "127.0.0.1", "port": port})
            root = reader.config.root
            assert MagnetCatalog(root).dataset_descriptor(SCOPE)["labels"]["asset"] == "传感器"
            with pytest.raises(MissingDataError):
                fqdb.load(SCOPE, DAY, DAY, data_dir=root, auto_download=False)
            reader.call("subscribe", {"dataset": SCOPE.rsplit("/", 1)[0], "frequency": "per-sample",
                                      "download": True, "start_date": DAY, "end_date": DAY, "interval": 10})
            assert subscription(reader)["body"]["source"] == url.removesuffix("/index.json")
            wait_for(lambda: share_ready(reader, first["info_hash"]), timeout=45)
            assert sha256(local) == first["package"]["sha256"]
            assert fqdb.load(SCOPE, DAY, "2025-03-04", data_dir=root, auto_download=False)["humidity"].tolist() == [10, 32]
            dataset = SCOPE.rsplit("/", 1)[0]
            assert dataset in fqdb.query.list_datasets(data_dir=root)
            assert fqdb.query.dataset_schema(SCOPE, data_dir=root)["time_column"] == "sample_day"
            assert fqdb.download(dataset, DAY, DAY, data_dir=root)["status"] == "complete"
            fqdb.query.register_alias("humidity", dataset, "per-sample", data_dir=root)
            assert fqdb.load("humidity", DAY, DAY, data_dir=root, auto_download=False)["sensor"].tolist() == ["A", "B"]
            updated, _ = publish(12)
            assert updated["info_hash"] != first["info_hash"]
            wait_for(lambda: share_ready(reader, updated["info_hash"]), timeout=45)
            assert sha256(local) == updated["package"]["sha256"]
            assert len([path for path, _ in requests if path == "/index.json"]) >= 3
            reader.call("unsubscribe", {"id": SCOPE})
            shutdown(author)
            result = fqdb.load(SCOPE, DAY, DAY, instruments="A", fields=["humidity"], data_dir=root, auto_download=False)
            assert result.to_dict("records") == [{"humidity": 12}]
            transfer = download_magnet(data_root / "relay", updated["package"]["magnet"],
                                       reader.get("/api/status")["listen_port"], local.name)
            assert transfer == local.read_bytes()
    finally:
        shutdown(reader)
        shutdown(author)


def test_alias_selects_one_of_two_external_frequency_schemas(data_root):
    catalog = MagnetCatalog(data_root)
    dataset = "lab/sensors/humidity"
    for frequency, time_column in (("per-sample", "sample_day"), ("hourly", "observation_hour")):
        catalog.write_dataset(f"{dataset}/{frequency}", {
            "schema_version": 5, "name": "Synthetic measurements", "fields": ["sensor", time_column, "humidity"],
            "instrument_column": "sensor", "time_column": time_column,
        })
        fqdb.query.register_alias(frequency, dataset, frequency, data_dir=data_root)
    for alias, column in (("per-sample", "sample_day"), ("hourly", "observation_hour")):
        assert fqdb.query.dataset_schema(alias, data_dir=data_root)["time_column"] == column
    with pytest.raises(FQDBError, match="Multiple catalog frequencies"):
        fqdb.load(dataset, DAY, DAY, data_dir=data_root, auto_download=False)
