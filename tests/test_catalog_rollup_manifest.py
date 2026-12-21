from copy import deepcopy

import pytest

from fqdb.catalog.magnet import MagnetCatalog
from fqdb.catalog.magnet_manifest import dataset_path, package_path, parse_dataset, parse_package
from fqdb.util import FQDBError

SCOPE = "xx/stock/financial/events"
DATASET = {
    "schema_version": 6, "name": "Synthetic statements", "fields": ["symbol", "date"],
    "instrument_column": "symbol", "time_column": "date",
}


def source(period, char):
    return {"period": period, "info_hash": char * 40, "sha256": char * 64}


def package(*inputs):
    return {
        "start_date": "2024-01-01", "end_date": "2024-12-31",
        "rows": 2, "instruments": 1, "data_days": 2, "size_bytes": 12,
        "daily_rows": {"2024-02-01": 1, "2024-04-30": 1},
        "sha256": "a" * 64, "magnet": "magnet:?xt=urn:btih:" + "b" * 40,
        "rollup": {
            "format": "fqdb-parquet-v1", "pyarrow": "26.0.1", "piece_size": 262144, "inputs": list(inputs),
        },
    }


def test_declared_days_survive_publication_and_recipe_inputs_stay_outside_discovery(tmp_path):
    catalog = MagnetCatalog(tmp_path)
    states = {"20250202": 0}
    bounds = {"start_date": "2024-01-01", "end_date": "2025-02-02"}
    catalog.write_dataset(SCOPE, DATASET | {"kind": "event", "period_states": states, "provided_range": bounds})
    body = package(source("202402", "1"), source("20240430", "2"))
    catalog.write_publication(SCOPE, DATASET, "2024", body)
    result = catalog.scan(readonly=True)
    assert result["datasets"][0]["period_states"] == states
    assert result["datasets"][0]["kind"] == "event"
    assert result["datasets"][0]["provided_range"] == bounds
    assert [p["period"] for p in result["packages"]] == ["2024"]
    assert result["packages"][0]["rollup"] == body["rollup"]
    assert result["packages"][0]["sha256"] == body["sha256"]
    legacy = parse_dataset(dataset_path(SCOPE), DATASET)
    assert "kind" not in legacy and "period_states" not in legacy


@pytest.mark.parametrize("changes", [
    {"kind": "invalid kind"}, {"period_states": []}, {"period_states": {"20240229": "empty"}},
    {"period_states": {"2023-02-29": "empty"}}, {"period_states": {"2024-02-29": "other"}},
    {"provided_range": []}, {"provided_range": {"start_date": "2024-01-01"}},
    {"provided_range": {"start_date": "2024-02-01", "end_date": "2024-01-01"}},
    {"provided_range": {"start_date": "20240201", "end_date": "2024-02-29"}},
    {"provided_range": {"start_date": "2024-02-01", "end_date": "2024-02-29"},
     "period_states": {"2024-03-01": "unpublished"}},
])
def test_invalid_scope_declarations(changes):
    with pytest.raises(FQDBError):
        parse_dataset(dataset_path(SCOPE), DATASET | changes)


@pytest.mark.parametrize("inputs", [
    [], [source("202402", "1"), source("20240229", "2")],
    [source("202404", "1"), source("202402", "2")], [source("2024", "1")],
    [source("20240230", "1")], [source("20250201", "1")], [source("20231231", "1")],
    [source("20240201", "1"), source("20240202", "1")], [source("20240201", "b")],
    [source("20240201", "1") | {"sha256": "abc"}], [source("20240201", "G")],
    [source("20240201", "1") | {"url": "unsupported"}],
])
def test_rollup_inputs_must_be_unambiguous(inputs):
    with pytest.raises(FQDBError):
        parse_package(package_path(SCOPE, "2024"), package(*inputs))


def test_rollup_targets_require_parent_magnet_sha_and_pinned_writer():
    path = package_path(SCOPE, "202402")
    body = package(source("20240201", "1"), source("20240229", "2")) | {
        "start_date": "2024-02-01", "end_date": "2024-02-29",
        "daily_rows": {"2024-02-01": 1, "2024-02-29": 1},
    }
    assert parse_package(path, body, require_magnet=True)["rollup"] == body["rollup"]
    for key in ("magnet", "sha256"):
        with pytest.raises(FQDBError):
            parse_package(path, {k: v for k, v in body.items() if k != key})
    for key, value in (("piece_size", 262144.0), ("pyarrow", "25"), ("format", 10), ("extra", None)):
        invalid = deepcopy(body)
        invalid["rollup"][key] = value
        with pytest.raises(FQDBError):
            parse_package(path, invalid)
