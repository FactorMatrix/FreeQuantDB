from datetime import date
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.catalog.magnet import SCHEMA_VERSION, MagnetCatalog, dataset_path, package_path
from fqdb.config import Config
from fqdb.publish.catalog import export_public_catalog
from fqdb.service.core import Owner
from fqdb.util import FQDBError, sha256


SCOPE = "xx/stock/forecast/1d"


def event_index():
    return {
        "schema_version": SCHEMA_VERSION,
        "name": "SYNTHETIC forecast events",
        "kind": "event",
        "fields": ["instrument", "event_date", "estimate"],
        "instrument_column": "instrument",
        "time_column": "event_date",
        "provided_range": {"start_date": "2025-03-01", "end_date": "2025-03-07"},
        "period_states": {"2025-03-04": "empty", "2025-03-07": "not_provided"},
    }


def event_file(path, observed):
    pq.write_table(pa.table({
        "instrument": ["SYNTHETIC-1", "SYNTHETIC-1"],
        "event_date": [date.fromisoformat(observed)] * 2,
        "estimate": [1.0, 2.0],
    }), path)


def test_publish_standardized_events_and_export_discovery(tmp_path):
    owner = Owner(Config(tmp_path / "author").ensure())
    try:
        index = event_index()
        MagnetCatalog(owner.store.root).write_dataset(SCOPE, index)
        source = tmp_path / "synthetic.parquet"
        descriptor = package_path(SCOPE, "20250303")
        event_file(source, "2025-03-03")
        result = owner.dispatch("catalog_describe", {"catalog_path": descriptor, "input_path": str(source)})
        package = result["package"]
        assert result["external_publication"] is False
        assert package["rows"] == 2 and package["instruments"] == 1 and package["trading_days"] == 1
        assert package["sha256"] == sha256(source)
        entry = owner.store.active()[0][0]
        assert sha256(owner.store.root / entry.file) == package["sha256"]
        mirror = tmp_path / "mirror"
        export_public_catalog(owner.store, mirror, dataset="xx/stock/forecast", frequency="1d")
        root_index = json.loads((mirror / "index.json").read_text())
        assert root_index["datasets"] == [dataset_path(SCOPE)] and root_index["packages"] == [descriptor]
        assert json.loads((mirror / dataset_path(SCOPE)).read_text()) == index
        assert json.loads((mirror / descriptor).read_text()) == package
        remote = MagnetCatalog(tmp_path / "consumer").import_local(mirror)
        assert remote["packages"][0]["info_hash"] == result["info_hash"]
        assert remote["packages"][0]["local_status"] == "missing"
        assert owner._engine is None
    finally:
        owner.close()


def test_export_declarations_without_fake_packages_and_reject_conflicting_rows(tmp_path):
    owner = Owner(Config(tmp_path / "author").ensure())
    try:
        index = event_index()
        MagnetCatalog(owner.store.root).write_dataset(SCOPE, index)
        source = tmp_path / "synthetic.parquet"
        event_file(source, "2025-03-04")
        with pytest.raises(FQDBError, match="declared date state"):
            owner.dispatch("catalog_describe", {"catalog_path": package_path(SCOPE, "20250304"), "input_path": str(source)})
        assert owner.store.active() == []
        mirror = tmp_path / "mirror"
        export_public_catalog(owner.store, mirror)
        remote = MagnetCatalog(tmp_path / "consumer").import_local(mirror)
        assert remote["packages"] == []
        assert remote["datasets"][0]["period_states"] == index["period_states"]
        assert remote["datasets"][0]["provided_range"] == index["provided_range"]
    finally:
        owner.close()
