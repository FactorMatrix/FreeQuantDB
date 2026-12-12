from database_helpers import database_connection
import pytest

from fqdb.backend.dashboard.catalog import CatalogViews
from fqdb.backend.services.core import Owner
from fqdb.catalog.magnet import dataset_path, package_path
from gateway_helpers import loopback_config
from test_magnet_catalog import DATASET_BODY, description, write
from test_task_history import synthetic_entry


@pytest.mark.parametrize("with_packages", [False, True])
def test_overview_uses_one_post_scan_task_query_and_one_projection_per_task(data_root, monkeypatch, with_packages):
    owner = Owner(loopback_config(data_root))
    try:
        store = owner.store
        entries = [synthetic_entry(day) for day in range(1, 6)]
        active, hidden, failed, interrupted, unrelated = [store.enqueue(entry) for entry in entries]
        owner.transfers.activate([active], queued=True)
        store.set_task(hidden, status="failed", reason="no_available_peers")
        store.set_task(failed, status="failed")
        store.set_task(interrupted, status="downloading")
        store.set_task(unrelated, status="cancelled")
        for identity in (hidden, unrelated):
            store.remove_task_history(identity)
        with database_connection(store) as connection:
            connection.execute("UPDATE tasks SET updated_at='2099-01-01' WHERE id IN (?,?)", (failed, interrupted))

        catalog = owner.catalogs.catalog
        scope = "venue/stock/quotes/daily"
        if with_packages:
            write(catalog.directory, dataset_path(scope), DATASET_BODY)
            for day, entry in enumerate(entries[:2], 1):
                path = package_path(scope, f"202612{day:02}")
                write(catalog.directory, path, description(f"2026-12-{day:02}", magnet=entry.magnet))

        store.set_task(active, status="downloading")
        operations = []
        read = catalog._read_catalog

        def trace(operation, **arguments):
            operations.append(operation)
            return read(operation, **arguments)

        monkeypatch.setattr(catalog, "_read_catalog", trace)
        summary = CatalogViews(owner).summary(None, "false", include_activity=True)
        assert operations == ["workbench.catalog_summary"]
        assert summary["task_counts"] == {"downloading": 1, "failed": 1, "paused": 1}
        assert summary["latest_task"]["id"] == failed
        assert summary["activity"] == {"ids": [active], "failed": 1}
        assert summary["totals"]["no_peers"] == int(with_packages)

        if with_packages:
            operations.clear()
            package = owner.catalogs.inspect(catalog_path=package_path(scope, "20261202"), readonly=True)["packages"][0]
            assert operations == ["catalog.inspect_files"]
            assert package["task"]["id"] == hidden and "history_visible" not in package["task"]
    finally:
        owner.close()
