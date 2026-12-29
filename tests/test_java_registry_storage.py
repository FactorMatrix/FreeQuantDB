"""Dataset and subscription persistence use Java and retain transaction semantics."""

from contextlib import closing
import sqlite3

from fqdb.backend.repositories.metadata import Store
from test_contracts import sample_schema


def test_java_initializes_and_reopens_database_without_python_sqlite(data_root, monkeypatch):
    def unexpected_python_db(*args, **kwargs):
        raise AssertionError("Database initialization must use Java")

    connect = sqlite3.connect
    monkeypatch.setattr(sqlite3, "connect", unexpected_python_db)
    root = data_root / "SYNTHETIC-init"
    store = Store(root)
    with closing(connect(store.path)) as connection:
        connection.execute("INSERT INTO reports(created_at,body) VALUES('synthetic', '{}')")
        connection.commit()
    reopened = Store(root)
    assert reopened._storage("storage.reports")[0]["created_at"] == "synthetic"
    with closing(connect(store.path)) as connection:
        assert connection.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"


def test_registry_and_subscriptions_do_not_use_python_sqlite(data_root, monkeypatch):
    store = Store(data_root / "SYNTHETIC-registry")
    schema = sample_schema()

    def unexpected_python_db(*args, **kwargs):
        raise AssertionError("Registry persistence must use Java")

    monkeypatch.setattr(sqlite3, "connect", unexpected_python_db)
    store.register(schema)
    assert store.dataset(f"{schema.id}/1d").id == schema.id
    assert [item["id"] for item in store.datasets()] == [f"{schema.id}/1d", f"{schema.id}/1m"]
    body = {"scope": f"{schema.id}/1d", "enabled": True}
    identity = schema.id + "/1d"
    store._storage("registry.subscription_put", id=identity, body=body, next_run=42)
    assert store._storage("registry.subscription", id=identity) == {"id": identity, "body": body, "next_run": 42.0}
    store._storage("registry.subscription_packages_put", id=identity, packages={"first": "synthetic"})
    assert store._storage("registry.subscription_packages", id=identity) == {"first": "synthetic"}
    store._storage("registry.subscription_update", id=identity, body=body | {"enabled": False}, due=100)
    assert store._storage("registry.subscriptions")[0]["next_run"] == 100.0
    store._storage("registry.subscription_put", id=identity, body=body, next_run=0, reset_selection=True)
    assert store._storage("registry.subscription_packages", id=identity) is None
    store._storage("registry.subscription_delete", id=identity)
    assert store._storage("registry.subscription", id=identity) is None and store._storage("registry.subscriptions") == []
