from collections import Counter
from contextlib import contextmanager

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
        with store.db() as connection:
            connection.execute("UPDATE tasks SET updated_at='2099-01-01' WHERE id IN (?,?)", (failed, interrupted))

        catalog = owner.catalogs.catalog
        scope = "venue/stock/quotes/daily"
        if with_packages:
            write(catalog.directory, dataset_path(scope), DATASET_BODY)
            for day, entry in enumerate(entries[:2], 1):
                path = package_path(scope, f"202612{day:02}")
                write(catalog.directory, path, description(f"2026-12-{day:02}", magnet=entry.magnet))

        scan = catalog.scan
        calls = []
        statements = []
        db = store.db
        project = owner.transfers.task_states

        def scan_and_start_transfer(**options):
            result = scan(**options)
            store.set_task(active, status="downloading")
            calls.append("scanned")
            return result

        @contextmanager
        def traced_db():
            with db() as connection:
                connection.set_trace_callback(statements.append)
                yield connection

        def project_once(tasks):
            assert calls[0] == "scanned"
            rows = list(tasks)
            calls.append([task["id"] for task in rows])
            return project(rows)

        monkeypatch.setattr(catalog, "scan", scan_and_start_transfer)
        monkeypatch.setattr(store, "db", traced_db)
        monkeypatch.setattr(owner.transfers, "task_states", project_once)
        summary = CatalogViews(owner).summary(None, "false", include_activity=True)
        queries = [s.lower() for s in statements if s.lower().startswith("select") and "from tasks" in s.lower()]
        assert len(queries) == 1 and "hidden_task_history" in queries[0]
        assert len(calls) == 2
        assert Counter(calls[1]) == Counter([active, failed, interrupted] + ([hidden] if with_packages else []))
        assert summary["task_counts"] == {"downloading": 1, "failed": 1, "paused": 1}
        assert summary["latest_task"]["id"] == failed
        assert summary["activity"] == {"ids": [active], "failed": 1}
        assert summary["totals"]["no_peers"] == int(with_packages)

        if with_packages:
            statements.clear()
            calls.clear()
            package = owner.catalogs.inspect(catalog_path=package_path(scope, "20261202"), readonly=True)["packages"][0]
            queries = [s.lower() for s in statements if s.lower().startswith("select") and "from tasks" in s.lower()]
            assert len(queries) == 1 and "where id in" in queries[0] and hidden in queries[0]
            assert calls == ["scanned", [hidden]]
            assert package["task"]["id"] == hidden and "history_visible" not in package["task"]
    finally:
        owner.close()
