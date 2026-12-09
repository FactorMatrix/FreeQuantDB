"""Registered dataset schemas and saved subscription selections."""

import json

from fqdb.backend.query_rules import market_kind
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.schema.base import Dataset
from fqdb.schema.market import FORMER_MINUTE_FIELDS, MINUTE_FIELDS
from fqdb.util import FQDBError
from .database import Database


def _registered_fields(body):
    """Interpret the former built-in minute declaration without changing the saved user metadata."""
    per_frequency = body.get("frequency_fields", {})
    if per_frequency.get("1m") == FORMER_MINUTE_FIELDS:
        body["frequency_fields"] = per_frequency | {"1m": dict(MINUTE_FIELDS)}
    if body["fields"] == FORMER_MINUTE_FIELDS and body["primary_key"] == ["instrument", "trading_time"]:
        body.update(fields=dict(MINUTE_FIELDS), primary_key=["instrument", "datetime"])
    return body


class RegistryRepository(Database):
    def register(self, dataset):
        with self.db() as c:
            c.execute(
                "INSERT INTO datasets VALUES(?,?) ON CONFLICT(id) DO UPDATE SET body=excluded.body",
                (dataset.id, json.dumps(dataset.to_dict())),
            )

    def register_default(self, dataset):
        """Install or refresh generated fields on an uncustomized registry entry."""
        current = dataset.to_dict()
        encoded = json.dumps(current)
        with self.db() as c:
            row = c.execute("SELECT body FROM datasets WHERE id=?", (dataset.id,)).fetchone()
            if row is None:
                c.execute("INSERT OR IGNORE INTO datasets VALUES(?,?)", (dataset.id, encoded))
                return
            saved = json.loads(row[0])
            derived = {"fields", "frequency_fields"}
            if saved != current and all(
                key in derived or saved.get(key) == current.get(key) for key in saved.keys() | current.keys()
            ):
                c.execute("UPDATE datasets SET body=? WHERE id=? AND body=?", (encoded, dataset.id, row[0]))

    def dataset(self, id, required=True):
        with self.db() as c:
            row = c.execute("SELECT body FROM datasets WHERE id=?", (id,)).fetchone()
        if row:
            return Dataset(**_registered_fields(json.loads(row[0])))
        if required:
            raise FQDBError(f"Unregistered dataset: {id}")

    def catalog_market_schema(self, index):
        """Return a native market schema only when the catalog declares compatible columns."""
        if not index or not market_kind(index.get("kind")):
            return None
        schema = self.dataset(index["dataset"], required=False)
        if schema is None:
            return None
        frequency = index["frequency"]
        compatible = schema.with_catalog_fields(frequency, index["fields"], kind=index.get("kind"),
                                                keys=[index["instrument_column"], index["time_column"]], adapt=False)
        return compatible.for_frequency(frequency) if compatible else None

    def datasets(self):
        with self.db() as c:
            return [_registered_fields(json.loads(r[0])) for r in c.execute("SELECT body FROM datasets ORDER BY id")]

    def subscribe(self, body, *, next_run=0, reset_selection=False):
        dataset = body.get("dataset")
        frequency = body.get("frequency")
        identity = f"{dataset}/{frequency}" if dataset else "catalog"
        if dataset:
            if not isinstance(frequency, str) or "/" in frequency:
                raise FQDBError("Invalid subscription frequency")
            schema = self.dataset(dataset, required=False)
            registered = schema is not None and frequency in schema.frequencies
            if (
                not registered
                and self.subscription(identity) is None
                and MagnetCatalog(self.root).dataset_descriptor(identity) is None
            ):
                if schema is None:
                    raise FQDBError(f"Unregistered dataset: {dataset}")
                raise FQDBError(f"Frequency not declared in dataset: {frequency}")
        with self.db() as c:
            c.execute(
                "INSERT INTO subscriptions VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET "
                "body=excluded.body,next_run=excluded.next_run",
                (identity, json.dumps(body), next_run),
            )
            if reset_selection:
                c.execute("DELETE FROM subscription_packages WHERE id=?", (identity,))
        return identity

    def update_subscription(self, identity, body, due):
        with self.db() as db:
            db.execute(
                "UPDATE subscriptions SET body=?,next_run=? WHERE id=?",
                (json.dumps(body), due, identity),
            )

    def unsubscribe(self, identity):
        with self.db() as c:
            c.execute("DELETE FROM subscriptions WHERE id=?", (identity,))
            c.execute("DELETE FROM subscription_packages WHERE id=?", (identity,))

    def subscription(self, identity):
        with self.db() as c:
            row = c.execute("SELECT * FROM subscriptions WHERE id=?", (identity,)).fetchone()
        return dict(row) | {"body": json.loads(row["body"])} if row else None

    def subscriptions(self):
        with self.db() as c:
            return [
                dict(r) | {"body": json.loads(r["body"])} for r in c.execute("SELECT * FROM subscriptions")
            ]

    def subscription_packages(self, identity):
        with self.db() as c:
            row = c.execute("SELECT body FROM subscription_packages WHERE id=?", (identity,)).fetchone()
        return json.loads(row[0]) if row is not None else None

    def save_subscription_packages(self, identity, packages):
        if packages is not None:
            with self.db() as c:
                c.execute(
                    "INSERT INTO subscription_packages VALUES(?,?) ON CONFLICT(id) DO UPDATE SET body=excluded.body",
                    (identity, json.dumps(packages, separators=(",", ":"))),
                )
