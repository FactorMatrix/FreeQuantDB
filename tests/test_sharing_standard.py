from datetime import date, datetime
from decimal import Decimal
import json
from shutil import copyfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.catalog.magnet import SCHEMA_VERSION, MagnetCatalog, dataset_path, package_path
from fqdb.config import Config
from fqdb.publish.catalog import export_public_catalog
from fqdb.schema.trading_days import MINUTE_DAY_INDEX
from fqdb.backend.services.core import Owner
from fqdb.util import FQDBError, atomic_json, sha256
from workbench_http import Workbench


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
        "period_states": {"2025-03-04": "empty"},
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


def test_catalog_query_accepts_independent_verified_parquet_and_respects_finer_dates(tmp_path):
    scope = "synthetic/bond-like/observations/observed"
    index_path = dataset_path(scope)
    selected = {"dataset": "synthetic/bond-like/observations", "frequency": "observed"}
    labels = {"market": "合成市场", "asset": "样例品类", "data_type": "定期观测", "frequency": "分钟观测"}
    dictionary = {
        "market": {"synthetic": labels["market"]},
        "asset": {"bond-like": labels["asset"]},
        "data_type": {"observations": labels["data_type"]},
        "frequency": {"observed": labels["frequency"]},
    }
    index = {
        "schema_version": SCHEMA_VERSION,
        "name": "SYNTHETIC catalogue quotes",
        "labels": {"market": "旧索引名称"},
        "kind": "market",
        "fields": ["asset code", "observed at", "2", "decimal.value"],
        "instrument_column": "asset code",
        "time_column": "observed at",
    }
    author = Owner(Config(tmp_path / "author").ensure())
    reader = Owner(Config(tmp_path / "reader").ensure())
    copies = []
    try:
        MagnetCatalog(author.store.root).write_dataset(scope, index)
        for period, moments, sequence in (
            ("2025", ["2025-03-04T00:10+09:00", "2025-03-05T00:30+09:00", "2025-03-07T00:15+09:00"], [90, 5, 7]),
            ("202503", ["2025-03-04T00:10+09:00", "2025-03-04T00:20+09:00", "2025-03-06T00:30+09:00"],
             [9007199254740993, None, 6]),
        ):
            source = tmp_path / f"input-{period}.parquet"
            frame = pa.table({
                "asset code": ["LOCAL-KEY"] * len(moments),
                "observed at": pa.array([datetime.fromisoformat(value) for value in moments], type=pa.timestamp("us", "Asia/Tokyo")),
                "2": pa.array(sequence, type=pa.int64()),
                "decimal.value": pa.array([Decimal("0.100000000000000003")] * len(moments), type=pa.decimal128(24, 18)),
            }).replace_schema_metadata({MINUTE_DAY_INDEX: b"not a built-in market index"})
            pq.write_table(frame, source)
            relative = package_path(scope, period)
            result = author.dispatch("catalog_describe", {"catalog_path": relative, "input_path": str(source)})
            checked = author.dispatch("catalog_check", {"catalog_path": relative})
            assert checked["coverage_status"] == "verified"
            copies.append((relative, source, result["package"]))

        active_month = author.catalogs.inspect(operation="workbench.query", readonly=True, query=selected | {
            "start_date": "2025-03-04", "end_date": "2025-03-04", "fields": ["2"],
            "limit": 1, "offset": 0, "export": False,
        })
        assert active_month["records"] == [{"2": "9007199254740993"}]

        mirror = tmp_path / "mirror"
        export_public_catalog(author.store, mirror)
        assert (mirror / index_path).is_file()
        atomic_json(mirror / "labels.json", dictionary)
        relative, _, body = copies[1]
        body["daily_rows"]["2025-03-05"] = 0
        atomic_json(mirror / relative, body)
        MagnetCatalog(reader.store.root).import_local(mirror)
        for relative, source, _ in copies:
            destination = reader.store.root / "data" / relative.removesuffix(".json")
            destination.parent.mkdir(parents=True, exist_ok=True)
            copyfile(source, destination)
        assert reader.store.active() == []
        selection = {"dataset": selected["dataset"]}
        assert reader.dispatch("plan", selection)["frequency"] == selected["frequency"]
        assert reader.dispatch("subscribe", selection | {"enabled": False})["id"] == scope

        app = Workbench(reader, "test-catalog-query")
        with app.client(headers={"Authorization": "Bearer test-catalog-query"}) as client:
            assert client.post("/api/action/gateway_open", json={}).status_code == 200
            schema_response = client.get("/api/console/dataset", params=selected)
            assert schema_response.status_code == 200, schema_response.text
            assert schema_response.json()["summary"]["labels"] == labels
            summary = client.get("/api/console/summary", params={"include_runtime": "false"})
            assert summary.status_code == 200, summary.text
            assert summary.json()["datasets"][0]["labels"] == labels
            schema = schema_response.json()["schema"]
            assert schema["query_supported"] and schema["time_filter_supported"] and schema["instrument_optional"]
            assert schema["field_order"] == index["fields"] and schema["timezone"] == "Asia/Tokyo"
            args = selected | {"start_date": "2025-03-04", "end_date": "2025-03-07"}
            result = client.post("/api/query", json=args | {"limit": 1})
            assert result.status_code == 200, result.text
            page = result.json()
            assert page["next_offset"] == 1
            assert page["records"] == [{
                "asset code": "LOCAL-KEY", "observed at": "2025-03-04T00:10:00+09:00",
                "2": "9007199254740993", "decimal.value": "0.100000000000000003",
            }]
            assert client.post("/api/query", json=args | {"offset": page["next_offset"], "fields": ["2"]}).json()[
                "records"
            ] == [{"2": None}, {"2": 6}, {"2": 7}]
            assert client.post("/api/query", json=args | {
                "offset": 0, "fields": ["2"], "start_time": "2025-03-03T15:15:00+00:00",
                "end_time": "2025-03-03T15:25:00+00:00", "instruments": ["LOCAL-KEY"],
            }).json()["records"] == [{"2": None}]
            csv = client.post("/api/query", json=args | {"limit": 1, "export": True})
            assert csv.status_code == 200 and "9007199254740993" in csv.text
            assert csv.headers["content-disposition"] == 'attachment; filename="data.csv"'
            dates = {"start_date": "2025-03-04", "end_date": "2025-03-07", "limit": 1}
            inferred = client.post("/api/query", json=dates)
            assert inferred.status_code == 200 and inferred.json() == page
            MagnetCatalog(reader.store.root).write_dataset(f"{selected['dataset']}/hourly", index)
            ambiguous = client.post("/api/query", json=dates | {"dataset": selected["dataset"]})
            assert ambiguous.status_code == 400 and "请选择数据集和频率" in ambiguous.json()["error"]
            for action in ("plan", "subscribe"):
                with pytest.raises(FQDBError, match="请选择数据集和频率"):
                    reader.dispatch(action, selection)
            inferred = client.post("/api/query", json=dates | {"frequency": selected["frequency"]})
            assert inferred.status_code == 200 and inferred.json() == page
            relative, _, body = copies[1]
            atomic_json(reader.store.root / "catalog" / relative, body | {"sha256": "0" * 64})
            rejected = client.post("/api/query", json=args)
            assert rejected.status_code == 400 and "SHA-256" in rejected.json()["error"]
    finally:
        reader.close()
        author.close()
