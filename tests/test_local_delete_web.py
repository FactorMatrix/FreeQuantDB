from database_helpers import database_connection
import os
from pathlib import Path

import pytest

from fqdb.catalog.magnet_manifest import package_path
from fqdb.config import Config
from fqdb.publish.paths import immutable_file, immutable_metadata
from fqdb.publish.publisher import Publisher
from fqdb.backend.services.core import Owner
from fqdb.backend.repositories import local_delete
from fqdb.backend.repositories.metadata import Store
from fqdb.util import FQDBError
from workbench_http import Workbench
from test_contracts import DAYS, sample_frame, setup_store


SCOPE = {"dataset": "cn/stock/base", "frequency": "1d"}
AUTH = {"Authorization": "Bearer deletion-test"}


@pytest.fixture
def local_packages(data_root):
    setup_store(data_root)
    owner = Owner(Config(data_root))
    app = Workbench(owner, "deletion-test")
    try:
        with app.client(headers=AUTH) as client:
            client.post("/api/action/gateway_open", json={}).raise_for_status()
            yield client, owner
    finally:
        owner.close()


def preview(client):
    response = client.post("/api/action/local_delete_preview", json=SCOPE)
    response.raise_for_status()
    return {item["period"]: item for item in response.json()["items"]}


def delete(client, identity, scope=SCOPE):
    return client.post("/api/action/local_delete", json=scope | {"ids": [identity]})


def test_subscription_ranges_merge_adjacent_packages_and_preserve_gaps(local_packages):
    client, owner = local_packages
    Publisher(owner.store).publish(SCOPE["dataset"], SCOPE["frequency"], sample_frame(days=[DAYS[2]]))
    summary = client.get("/api/console/summary", params={"include_runtime": "false"})
    summary.raise_for_status()
    stock = next(row for row in summary.json()["datasets"] if row["scope"] == "cn/stock/base/1d")
    ranges = {(span["start_date"], span["end_date"]) for span in stock["local_ranges"]}
    assert ranges == {(DAYS[0], DAYS[1]), (DAYS[2], DAYS[2])}


def test_delete_selected_package_preserves_magnet_and_other_payloads(local_packages):
    client, owner = local_packages
    root = owner.config.root
    prior = owner.store.active(**SCOPE)[0][0]
    Publisher(owner.store).publish(SCOPE["dataset"], SCOPE["frequency"], sample_frame(days=[prior.start], correction=10))
    first, second = [entry for entry, _ in owner.store.active(**SCOPE)]
    assert first.info_hash != prior.info_hash and first.file == prior.file
    canonical = root / first.file
    sibling = root / second.file
    history = immutable_file(root, first)
    prior_history = immutable_file(root, prior)
    metadata = immutable_metadata(root, first)
    catalog = root / "catalog" / package_path("cn/stock/base/1d", first.period)
    sibling_bytes = sibling.read_bytes()
    torrent_bytes = metadata.read_bytes()
    catalog_bytes = catalog.read_bytes()
    owner.store.subscribe(SCOPE | {"enabled": False})
    subscription = owner.store.subscription("cn/stock/base/1d")
    task_id = owner.store.enqueue(first)
    owner.store.set_task(task_id, status="complete", progress=1, metrics={"downloaded": first.size})

    offered = preview(client)
    assert set(offered) == {first.period, second.period}
    selected = offered[first.period]
    assert selected["size_bytes"] >= canonical.stat().st_size
    assert canonical.exists() and history.exists() and prior_history.exists()
    foreign_scope = {"dataset": "cn/etf/base", "frequency": "1d"}
    assert delete(client, selected["id"], foreign_scope).status_code == 400
    mixed = client.post("/api/action/local_delete", json=SCOPE | {"ids": [selected["id"], "0" * 64]})
    assert mixed.status_code == 400
    assert canonical.exists()

    response = delete(client, selected["id"])
    assert response.status_code == 200, response.text
    assert response.json()["deleted"] == 1
    assert not canonical.exists() and not history.exists() and not prior_history.exists()
    assert sibling.read_bytes() == sibling_bytes
    assert metadata.read_bytes() == torrent_bytes and catalog.read_bytes() == catalog_bytes
    assert owner.store.entries_by_hash([first.info_hash])[first.info_hash].magnet == first.magnet
    assert owner.store.subscription("cn/stock/base/1d") == subscription
    assert owner.store.active_revision(first.key) is None
    assert not {first.info_hash, prior.info_hash}.intersection(owner.store.verified_versions())
    task = owner.store.task(task_id)
    assert task["status"] == "cancelled" and task["progress"] == 0
    assert set(preview(client)) == {second.period}

    plan = client.post(
        "/api/console/plan", json=SCOPE | {"start_date": first.start, "end_date": first.end, "granularity": "day"}
    )
    plan.raise_for_status()
    assert plan.json()["to_download"] == 1


def test_delete_rejects_busy_or_replaced_payload(local_packages):
    client, owner = local_packages
    first, second = [entry for entry, _ in owner.store.active(**SCOPE)]
    root = owner.config.root
    visible = root / first.file
    original = visible.read_bytes()
    identity = preview(client)[first.period]["id"]
    owner.store.enqueue(first)
    owner.transfers.activate([first.info_hash], queued=True)
    blocked = delete(client, identity)
    assert blocked.status_code == 400, blocked.text
    assert visible.read_bytes() == original
    owner.transfers.control(first.info_hash, "cancel")

    identity = preview(client)[first.period]["id"]
    replacement = root / "synthetic-replacement.parquet"
    replacement.write_bytes((root / second.file).read_bytes())
    expected = replacement.read_bytes()
    os.replace(replacement, visible)
    stale = delete(client, identity)
    assert stale.status_code == 400, stale.text
    assert visible.read_bytes() == expected
    assert immutable_file(root, first).read_bytes() == original


def test_delete_refuses_forwarded_request_and_contained_symlink(local_packages):
    client, owner = local_packages
    root = owner.config.root
    first, second = [entry for entry, _ in owner.store.active(**SCOPE)]
    identity = preview(client)[first.period]["id"]
    forwarded = {"X-Forwarded-For": "192.0.2.20"}
    assert client.get("/api/console/settings").json()["local_data_can_delete"] is True
    assert client.get("/api/console/settings", headers=forwarded).json()["local_data_can_delete"] is False
    assert client.post("/api/action/local_delete_preview", json=SCOPE, headers=forwarded).status_code == 404
    assert client.post("/api/action/local_delete", json=SCOPE | {"ids": [identity]}, headers=forwarded).status_code == 404
    visible = root / first.file
    sibling = root / second.file
    original = sibling.read_bytes()
    link = root / "synthetic-contained-link.parquet"
    try:
        link.symlink_to(sibling)
    except OSError as error:
        pytest.skip(f"This system does not allow test symlinks: {error}")
    os.replace(link, visible)
    blocked = delete(client, identity)
    assert blocked.status_code == 400, blocked.text
    assert sibling.read_bytes() == original


def test_delete_restores_already_staged_payload_when_later_rename_fails(local_packages, monkeypatch):
    client, owner = local_packages
    root = owner.config.root
    first = owner.store.active(**SCOPE)[0][0]
    canonical = root / first.file
    historical = immutable_file(root, first)
    original = canonical.read_bytes()
    identity = preview(client)[first.period]["id"]
    replace = os.replace
    staged = []

    def fail_second_rename(source, target):
        if os.path.basename(target).startswith(".fqdb-delete-"):
            if staged:
                raise OSError("synthetic staged rename failure")
            staged.append(source)
        return replace(source, target)

    monkeypatch.setattr(local_delete.os, "replace", fail_second_rename)
    response = delete(client, identity)
    assert response.status_code == 400 and "synthetic staged rename failure" in response.json()["error"]
    assert staged and canonical.read_bytes() == historical.read_bytes() == original
    assert owner.store.active_revision(first.key) is not None
    assert first.info_hash in owner.store.verified_versions()
    assert not list((root / ".state" / "commits").glob("local-delete-*.json"))


def test_removal_database_failure_rolls_back_all_changes(data_root):
    store, _, _ = setup_store(data_root)
    entry = store.active(**SCOPE)[0][0]
    operation = "a" * 32
    before = store.verified_versions()[entry.info_hash]
    with database_connection(store) as connection:
        connection.execute("INSERT INTO local_removals VALUES(?)", (operation,))
    with pytest.raises(FQDBError):
        store._storage("removal.commit", id=operation, keys=[entry.key], identities=[entry.info_hash])
    assert store.active_revision(entry.key)[0].info_hash == entry.info_hash
    assert store.verified_versions()[entry.info_hash] == before
    assert store._storage("removal.committed", id=operation)


def test_delete_resumes_deferred_unlink_on_restart(local_packages, monkeypatch):
    client, owner = local_packages
    root = owner.config.root
    first = owner.store.active(**SCOPE)[0][0]
    identity = preview(client)[first.period]["id"]
    unlink = Path.unlink

    def sharing_violation(path, *args, **kwargs):
        if path.name.startswith(".fqdb-delete-"):
            raise PermissionError("synthetic sharing violation")
        return unlink(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", sharing_violation)
        response = delete(client, identity)
        assert response.status_code == 200 and response.json() == {"deleted": 1, "cleanup_pending": True}
        assert not (root / first.file).exists()
        assert owner.store.active_revision(first.key) is None
        assert list((root / ".state" / "commits").glob("local-delete-*.json"))
        assert Store(root).active_revision(first.key) is None
    assert Store(root).active_revision(first.key) is None
    assert not list(root.rglob(".fqdb-delete-*"))
    assert not list((root / ".state" / "commits").glob("local-delete-*.json"))
