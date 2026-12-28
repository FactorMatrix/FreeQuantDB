from database_helpers import database_connection

import pytest

from fqdb.util import FQDBError
from test_contracts import setup_store


SCOPE = {"dataset": "cn/stock/base", "frequency": "1d"}
DELETE_SCOPE = {"scope": "cn/stock/base/1d"}
AUTH = {"Authorization": "Bearer deletion-test"}


def preview(client):
    response = client.post("/api/action/local_delete_preview", json=DELETE_SCOPE)
    response.raise_for_status()
    return {item["period"]: item for item in response.json()["items"]}


def delete(client, identity, scope=DELETE_SCOPE):
    return client.post("/api/action/local_delete", json=scope | {"ids": [identity]})


def test_removal_database_failure_rolls_back_all_changes(data_root):
    store, _, _ = setup_store(data_root)
    entry = store.active(**SCOPE)[0][0]
    operation = "a" * 32
    before = store._storage("inventory.verified")[entry.info_hash]
    with database_connection(store) as connection:
        connection.execute("INSERT INTO local_removals VALUES(?)", (operation,))
    with pytest.raises(FQDBError):
        store._storage("removal.commit", id=operation, keys=[entry.key], identities=[entry.info_hash])
    assert store.active(**SCOPE)[0][0].info_hash == entry.info_hash
    assert store._storage("inventory.verified")[entry.info_hash] == before
    assert store._storage("removal.committed", id=operation)


def test_active_seed_deletion_rolls_back_payload_and_resume_file(data_root):
    from fqdb.config import Config
    from gateway_helpers import wait_for
    from workbench_http import Resident

    store, _, _ = setup_store(data_root)
    entry = store.active(**SCOPE)[0][0]
    owner = Resident(Config(data_root))
    resume = data_root / ".state/state" / (entry.info_hash + ".fastresume")
    payload = data_root / entry.file
    original = payload.read_bytes()
    try:
        browser = owner.browser()
        wait_for(lambda: any(row["id"] == entry.info_hash and row["seeding"]
                             for row in owner.client.get("/api/status")["transfers"]))
        # Exercise the persisted resume file even if this small fixture finishes before libtorrent flushes.
        if not resume.exists():
            resume.write_bytes(b"synthetic-resume-marker")
        item = preview(browser)[entry.period]
        with database_connection(store) as db:
            db.execute("""CREATE TRIGGER reject_removal BEFORE INSERT ON local_removals
                          BEGIN SELECT RAISE(ABORT, 'synthetic rollback'); END""")
        failed = delete(browser, item["id"])
        assert failed.is_error, failed.text
        assert payload.read_bytes() == original
        assert resume.is_file()
        assert not list((data_root / ".state/commits").glob("local-delete-*.json"))
        with database_connection(store) as db:
            db.execute("DROP TRIGGER reject_removal")
        result = delete(browser, preview(browser)[entry.period]["id"])
        assert result.status_code == 200 and result.json()["deleted"] == 1, result.text
        assert not payload.exists() and not resume.exists()
        assert all(row["id"] != entry.info_hash for row in owner.client.get("/api/status")["transfers"])
    finally:
        owner.close()
