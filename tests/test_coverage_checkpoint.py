import json
import re

import pytest

from fqdb.backend.dashboard.coverage_index import CoverageSnapshot


def _sample(root, scope="cn/stock/base/1d"):
    identity = "a" * 40
    row = {
        "path": "cn/stock/base/1d/20250102.parquet.json",
        "period": "20250102",
        "period_kind": "day",
        "start_date": "2025-01-02",
        "end_date": "2025-01-02",
        "daily_rows": {"2025-01-02": 8},
        "status": "downloading",
        "local_status": "new_version",
        "magnet_status": "available",
        "info_hash": identity,
        "magnet": f"magnet:?xt=urn:btih:{identity}",
        "task": {"status": "downloading", "private_task_detail": "discarded"},
        "observed": {"end_date": "2025-01-02", "private_file_detail": "discarded"},
    }
    return CoverageSnapshot.build(root, {
        "scope": scope, "kind": "market", "fields": ["symbol", "date"],
        "provided_range": {"start_date": "2025-01-02", "end_date": "2025-01-03"},
        "period_states": {"2025-01-03": "empty"},
    }, [row])


def test_coverage_checkpoint_round_trip_only_includes_java_projection_and_overlay(tmp_path):
    directory = tmp_path / "checkpoints"
    root, scope = tmp_path / "data", "../synthetic:scope/1d"
    snapshot = _sample(root, scope)
    digest = snapshot.save(directory)
    assert digest
    path, = directory.iterdir()
    assert re.fullmatch(r"[a-f0-9]{64}\.json", path.name)
    raw = path.read_text()
    assert "\n" not in raw and "magnet:?" not in raw and "discarded" not in raw and '"fields"' not in raw
    restored = CoverageSnapshot.restore(directory, scope, digest, root)
    assert restored.payload == snapshot.payload
    assert restored.generation == snapshot.generation
    assert restored.index == {}
    assert restored.packages == []
    assert restored.activity(["a" * 40, "private-task"]) == snapshot.receiving
    assert restored.payload_for(frozenset()) == snapshot.payload_for(frozenset())
    assert restored.payload_for(frozenset())["packages"][0]["status"] == "revision"
    assert restored.version_for(frozenset()) == snapshot.version_for(frozenset())
    assert CoverageSnapshot.restore(directory, scope, "b" * 32, root) is None
    assert CoverageSnapshot.restore(directory, scope, digest, tmp_path / "other") is None
    assert CoverageSnapshot.restore(directory, "other/1d", digest, root) is None


@pytest.mark.parametrize("malformation", ["version", "json", "index", "range", "rows", "positions", "receiving"])
def test_coverage_checkpoint_bad_format_falls_back(tmp_path, malformation):
    directory = tmp_path / "checkpoints"
    snapshot = _sample(tmp_path)
    digest = snapshot.save(directory)
    assert digest
    path, = directory.iterdir()
    document = json.loads(path.read_bytes())
    if malformation == "version":
        document["version"] = True
    elif malformation == "index":
        document["index"]["scope"] = "local/other/1d"
    elif malformation == "range":
        document["index"]["provided_range"]["end_date"] = "2025-02-31"
    elif malformation == "rows":
        document["packages"][0]["daily_rows"]["2025-01-02"] = "8"
    elif malformation == "positions":
        document["positions"]["a" * 40] = [1]
    elif malformation == "receiving":
        document["receiving"] = []
    path.write_text("{" if malformation == "json" else json.dumps(document))
    assert CoverageSnapshot.restore(directory, snapshot.index["scope"], digest, tmp_path) is None


def test_coverage_checkpoint_write_failure_preserves_previous_bytes(tmp_path, monkeypatch):
    directory = tmp_path / "checkpoints"
    previous = _sample(tmp_path)
    assert previous.save(directory)
    path, = directory.iterdir()
    old = path.read_bytes()

    def failed_replace(*args):
        raise OSError("synthetic write failure")

    monkeypatch.setattr("fqdb.util.os.replace", failed_replace)
    assert not _sample(tmp_path).save(directory)
    assert list(directory.iterdir()) == [path]
    assert path.read_bytes() == old
