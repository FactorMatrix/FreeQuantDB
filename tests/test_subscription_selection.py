"""Synthetic catalog selection and task identity checks without BT traffic."""

import pytest

from fqdb.bt.torrents import torrent_cache_path
from fqdb.catalog.magnet_manifest import dataset_path, package_path
from fqdb.catalog.models import Entry
from fqdb.publish.catalog import export_public_catalog
from fqdb.publish.paths import immutable_file
from fqdb.publish.publisher import Publisher, import_native_publication
from workbench_http import Resident, accept_fixture
from test_rollup_transfers import candidates
from gateway_helpers import wait_for
from fqdb.util import FQDBError
from gateway_helpers import loopback_config
from test_contracts import DAYS, sample_frame, sample_schema
from test_magnet_catalog import DATASET_BODY, SCOPE, description, install_mirror
from test_sharing_standard import event_file, event_index


DATASET, FREQUENCY = SCOPE.rsplit("/", 1)
SUBSCRIPTION = {"dataset": DATASET, "frequency": FREQUENCY, "download": True}


@pytest.mark.parametrize("sparse", [False, True])
@pytest.mark.parametrize("native_columns", [False, True])
def test_retired_archive_proves_actual_local_dates_only_for_native_columns(data_root, sparse, native_columns):
    producer = Resident(loopback_config(data_root / "SYNTHETIC-publisher"))
    receiver = Resident(loopback_config(data_root / "SYNTHETIC-receiver"))
    schema = sample_schema()
    try:
        receiver.store.register(schema)
        producer.store.register(schema)
        publish = Publisher(producer.store)
        publish.publish(DATASET, FREQUENCY, sample_frame(days=[DAYS[0], DAYS[2]]))
        annual = Entry(**publish.aggregate(DATASET, FREQUENCY, "year", "2026")["entries"][0])
        payload = torrent_cache_path(producer.store.root, annual).read_bytes()
        path = immutable_file(producer.store.root, annual)
        if sparse:
            entry = Entry.from_magnet(DATASET, FREQUENCY, annual.period, annual.magnet)
            metadata = torrent_cache_path(receiver.store.root, entry)
            metadata.parent.mkdir(parents=True, exist_ok=True)
            metadata.write_bytes(payload)
            accept_fixture(receiver.store, entry, path)
        else:
            import_native_publication(receiver.store, annual, path, payload)
            (receiver.store.root / "catalog" / package_path(SCOPE, annual.period)).unlink()

        mirror = data_root / "SYNTHETIC-mirror"
        packages = {package_path(SCOPE, d.replace("-", "")): description(d, c) for d, c in zip(DAYS, "abc")}
        index = DATASET_BODY | {"fields": list(schema.fields)} if native_columns else DATASET_BODY
        receiver.catalog.write_dataset(SCOPE, index)
        install_mirror(mirror, packages, dataset=index)
        refreshed = receiver.client.call("source", {"source": str(mirror)})
        assert {p["period_kind"] for p in refreshed["packages"]} == {"day"}
        scope = SUBSCRIPTION | {"start_date": DAYS[0], "end_date": DAYS[2]}
        entries = [Entry(**row) for row in candidates(receiver, scope, refreshed)]
        assert [e.trading_date for e in entries] == ([DAYS[1]] if native_columns else DAYS)
    finally:
        producer.close()
        receiver.close()


def test_catalog_only_subscription_queues_new_packages_and_can_stop_after_delisting(data_root):
    author = Resident(loopback_config(data_root / "SYNTHETIC-author"))
    reader = Resident(loopback_config(data_root / "SYNTHETIC-reader"))
    mirror = data_root / "SYNTHETIC-events"
    dataset, frequency = "xx/stock/forecast", "events"
    scope = f"{dataset}/{frequency}"
    options = {"dataset": dataset, "frequency": frequency, "download": True, "source": str(mirror)}
    try:
        author.catalog.write_dataset(scope, event_index())
        export_public_catalog(author.store, mirror)
        reader.client.call("source", {"source": str(mirror)})
        assert reader.store.dataset(dataset, required=False) is None
        with pytest.raises(FQDBError, match="Unregistered dataset"):
            reader.client.call("subscribe", options | {"frequency": "missing"})
        assert reader.client.call("subscribe", options)["id"] == scope
        day = "20250303"
        path = package_path(scope, day)
        source = data_root / "SYNTHETIC-events.parquet"
        event_file(source, "2025-03-03")
        first = author.client.call("catalog_describe", {"catalog_path": path, "input_path": str(source)})
        export_public_catalog(author.store, mirror)
        seed = author.client.call("provider_start")
        reader.client.call("peers_add", {"ip": "127.0.0.1", "port": seed["listen_port"]})
        reader.client.call("subscribe", options | {"interval": 10})
        identity = first["info_hash"]
        wait_for(lambda: any(t["id"] == identity for t in reader.store.tasks()), timeout=30)
        task = wait_for(lambda: next((task for task in reader.store.tasks()
                                     if task["id"] == identity and task["status"] in {"complete", "failed"}), None), timeout=40)
        assert task["status"] == "complete", task
        assert task["body"]["subscription_id"] == scope
        assert reader.store.dataset(dataset, required=False) is None
        (reader.store.root / "catalog" / dataset_path(scope)).unlink()
        reader.client.call("subscribe", options | {"interval": 43200, "enabled": False})
        saved = reader.store._storage("registry.subscription", id=scope)["body"]
        assert saved["interval"] == 43200 and not saved["enabled"]
        reader.client.call("unsubscribe", {"id": scope})
        with pytest.raises(FQDBError, match="Unregistered dataset"):
            reader.client.call("subscribe", options)
    finally:
        author.close()
        reader.close()
