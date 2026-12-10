"""Dataset and subscription persistence use Java and retain transaction semantics."""

from contextlib import closing
import sqlite3

from fqdb.backend.repositories.database import Database
from fqdb.backend.repositories.metadata import Store
from test_contracts import sample_schema


def test_java_initializes_and_reopens_database_without_python_sqlite(data_root, monkeypatch):
    def unexpected_python_db(*args, **kwargs):
        raise AssertionError("Database initialization must use Java")

    monkeypatch.setattr(Database, "db", unexpected_python_db)
    root = data_root / "SYNTHETIC-init"
    store = Store(root)
    with closing(sqlite3.connect(store.path)) as connection:
        connection.execute("INSERT INTO reports(created_at,body) VALUES('synthetic', '{}')")
        connection.commit()
    reopened = Store(root)
    assert reopened.reports()[0]["created_at"] == "synthetic"
    with closing(sqlite3.connect(store.path)) as connection:
        assert connection.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"


def test_registry_and_subscriptions_do_not_use_python_sqlite(data_root, monkeypatch):
    store = Store(data_root / "SYNTHETIC-registry")
    schema = sample_schema()

    def unexpected_python_db():
        raise AssertionError("Registry persistence must use Java")

    monkeypatch.setattr(store, "db", unexpected_python_db)
    store.register(schema)
    assert store.dataset(schema.id).id == schema.id
    assert [item["id"] for item in store.datasets()] == [schema.id]
    body = {"dataset": schema.id, "frequency": "1d", "enabled": True}
    identity = store.subscribe(body, next_run=42)
    assert store.subscription(identity) == {"id": identity, "body": body, "next_run": 42.0}
    store.save_subscription_packages(identity, {"first": "synthetic"})
    assert store.subscription_packages(identity) == {"first": "synthetic"}
    store.update_subscription(identity, body | {"enabled": False}, 100)
    assert store.subscriptions()[0]["next_run"] == 100.0
    store.subscribe(body, reset_selection=True)
    assert store.subscription_packages(identity) is None
    store.unsubscribe(identity)
    assert store.subscription(identity) is None and store.subscriptions() == []
