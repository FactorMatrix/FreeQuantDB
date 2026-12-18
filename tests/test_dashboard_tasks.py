from types import SimpleNamespace

from fqdb.backend.repositories.metadata import Store

from fqdb.backend.dashboard.operations import OperationViews


def test_task_groups_separate_year_files_from_same_year_months_and_datasets(data_root):
    def task(dataset, period, kind, day):
        return dict(
            id=period,
            status="complete",
            progress=1,
            attempts=1,
            updated_at="2026-02-01",
            metrics={},
            reason=None,
            body={"kind": "magnet", "entry": {
                "dataset": dataset, "frequency": "1d", "period": period,
                "period_kind": kind, "trading_date": day, "size": 10,
            }},
        )

    rows = [
        task("cn/etf/base", "2025", "year", None),
        task("cn/stock/base", "202501", "month", "2025-01-31"),
        task("cn/etf/base", "20250102", "day", "2025-01-02"),
        task("cn/stock/base", "202601", "month", "2026-01-31"),
    ]
    store = Store(data_root)
    for row in reversed(rows):
        store.enqueue(row["body"]["entry"] | {"info_hash": row["id"]}, kind="magnet")
        store.set_task(row["id"], status="complete")
    view = OperationViews(SimpleNamespace(
        store=store, _engine=None, transfers=SimpleNamespace(_authorized={row["id"] for row in rows}),
    ))
    assert [r["id"] for r in view.tasks(exact_month="2025")["items"]] == ["2025"]
    assert [r["id"] for r in view.tasks(month="2025")["items"]] == ["2025", "202501", "20250102"]
    month = view.tasks(month="2025-01")
    assert {r["dataset"] for r in month["groups"]} == {"cn/etf/base", "cn/stock/base"}
    assert month["total"] == 2

    for row, state in zip(reversed(rows), ("downloading", "paused", "failed", "complete"), strict=True):
        store.set_task(row["id"], status=state)
    active = view.tasks(status_group="active", limit=1)
    assert active["total"] == 2
    assert active["counts"] == {"paused": 1, "downloading": 1}
    assert [row["id"] for row in active["items"]] == ["20250102"]
    assert view.tasks(status="failed")["total"] == 1
