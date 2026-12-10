"""Registered dataset schemas and saved subscription selections."""

from fqdb.backend.query_rules import market_kind
from fqdb.backend.spring import manage
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.schema.base import Dataset
from fqdb.util import FQDBError
from .database import Database


class RegistryRepository(Database):
    def register(self, dataset):
        self._storage("registry.register", id=dataset.id, body=dataset.to_dict())

    def register_default(self, dataset):
        """Install or refresh generated fields on an uncustomized registry entry."""
        self._storage("registry.register_default", id=dataset.id, body=dataset.to_dict())

    def dataset(self, id, required=True):
        row = self._storage("registry.dataset", id=id)
        if row:
            return Dataset(**row)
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
        return self._storage("registry.datasets")

    def subscribe(self, body, *, next_run=0, reset_selection=False):
        dataset = body.get("dataset")
        frequency = body.get("frequency")
        schema = self.dataset(dataset, required=False) if dataset else None
        facts = {"dataset": dataset, "frequency": frequency, "registered": schema is not None,
                 "frequencies": schema.frequencies if schema is not None else []}
        decision = manage("subscriptions.registry", facts)
        identity = decision["id"]
        if decision["lookup"]:
            found = self.subscription(identity) is not None or MagnetCatalog(self.root).dataset_descriptor(identity) is not None
            manage("subscriptions.registry", facts | {"found": found})
        self._storage("registry.subscription_put", id=identity, body=body, next_run=next_run,
                      reset_selection=reset_selection)
        return identity

    def update_subscription(self, identity, body, due):
        self._storage("registry.subscription_update", id=identity, body=body, due=due)

    def unsubscribe(self, identity):
        self._storage("registry.subscription_delete", id=identity)

    def subscription(self, identity):
        return self._storage("registry.subscription", id=identity)

    def subscriptions(self):
        return self._storage("registry.subscriptions")

    def subscription_packages(self, identity):
        return self._storage("registry.subscription_packages", id=identity)

    def save_subscription_packages(self, identity, packages):
        if packages is not None:
            self._storage("registry.subscription_packages_put", id=identity, packages=packages)
