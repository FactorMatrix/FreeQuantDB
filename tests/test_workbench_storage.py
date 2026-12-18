from types import SimpleNamespace

import pytest

from fqdb.config import Config, default_data_root, saved_root
from fqdb.backend.services.core import Owner
from fqdb.util import FQDBError
from workbench_http import Workbench
from fqdb.backend.services.storage import switch_directory


def test_directory_selection_persists_only_after_destination_is_ready(tmp_path, monkeypatch):
    monkeypatch.setenv("FQDB_USER_CONFIG", str(tmp_path / "selection.json"))
    source = Config(tmp_path / "source").ensure()
    source.remember(select=True)
    owner = SimpleNamespace(config=source, lifetime=SimpleNamespace(background=True))
    target = tmp_path / "target"

    def fail_to_open(_self):
        raise FQDBError("Synthetic destination failed to start")

    monkeypatch.setattr("fqdb.backend.services.storage.Client.open_gateway", fail_to_open)
    with pytest.raises(FQDBError, match="destination failed"):
        switch_directory(owner, str(target))
    assert saved_root() == source.root
    assert switch_directory(owner, str(source.root)) == {"url": None, "data_dir": str(source.root)}
    with pytest.raises(FQDBError, match="独立"):
        switch_directory(owner, str(source.root / "data" / "nested"))
    assert not (source.root / "data" / "nested").exists()


def test_folder_actions_require_an_active_local_workbench(empty_data_root):
    owner = Owner(Config(empty_data_root))
    headers = {"Authorization": "Bearer test-token"}
    data = empty_data_root / "data"
    (data / "sample.parquet").touch()
    (data / "nested").mkdir()
    (empty_data_root / "outside.txt").touch()
    prefix = "/api/action/storage_"
    try:
        with Workbench(owner, "test-token").client() as client:
            assert client.post(prefix + "list", json={"path": str(data)}).status_code == 401
            assert client.post(prefix + "list", json={"path": str(data)}, headers=headers).status_code == 403
            assert client.post("/api/action/gateway_open", json={}, headers=headers).is_success
            assert client.get("/").is_success
            layout = client.get("/api/console/layout").json()
            assert layout["storage_can_switch"] and layout["default_data_dir"] == str(default_data_root())
            children = client.post(prefix + "list", json={"path": str(data)}).json()
            assert children["directories"] == ["nested"] and children["files"] == ["sample.parquet"]
            assert client.post(prefix + "list", json={"path": str(empty_data_root)}).json()["files"] == []
            rejected = client.post(
                prefix + "list", json={"path": str(data)}, headers={"Origin": "http://remote.invalid"}
            )
            assert rejected.status_code == 403
        with Workbench(owner, "test-token", container=True).client() as client:
            # The second listener has no claim on the first listener's session.
            assert client.get("/api/console/layout", headers=headers).status_code == 403
            assert client.post("/api/action/gateway_open", json={}, headers=headers).is_success
            layout = client.get("/api/console/layout", headers=headers)
            assert layout.is_success and not layout.json()["storage_can_switch"]
            assert (
                client.post(prefix + "switch", json={"path": str(data)}, headers=headers).status_code == 403
            )
    finally:
        owner.close()
