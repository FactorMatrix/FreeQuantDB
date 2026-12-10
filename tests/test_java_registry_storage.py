"""Dataset and subscription persistence use Java and retain transaction semantics."""

from fqdb.backend.repositories.metadata import Store
from test_contracts import sample_schema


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
