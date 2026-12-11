from datetime import date, timedelta
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.catalog.magnet_manifest import package_path
from fqdb.backend.services.core import Owner
from fqdb.validation.coverage import dates
from fqdb.backend.spring import manage
from fqdb.backend.dashboard.coverage import coverage_timeline, dataset_coverage
from gateway_helpers import loopback_config
from test_magnet_web import _index, _open
from workbench_http import checked_calendar


INDEX = {
    "scope": "xx/stock/base/1d",
    "dataset": "xx/stock/base",
    "frequency": "1d",
    "name": "Synthetic prices",
    "time_column": "trading_date",
    "provided_range": {"start_date": "2025-01-01", "end_date": "2025-12-31"},
}
FIRST, LAST = "2025-01-30", "2025-02-03"


def package(period, first, last, rows, **kwargs):
    kind = {4: "year", 6: "month", 8: "day"}[len(period)]
    return (
        INDEX
        | {
            "path": f"{period}.parquet.json",
            "period": period,
            "period_kind": kind,
            "rows": rows,
            "daily_rows": {first: rows},
            "start_date": first,
            "end_date": last,
            "status": "missing",
            "local_status": "missing",
            "magnet_status": "available",
        }
        | kwargs
    )


def summary(store, packages, month=2, index=INDEX):
    result = dataset_coverage(store, index, packages, first_year=2025, last_year=2025, year=2025, month=month)
    return result["years"][0], result["months"], result["days"]


def test_calendar_sums_published_daily_counts_without_reading_parquet_rows(data_root, monkeypatch):
    monkeypatch.setattr("fqdb.backend.dashboard.catalog.service_date", lambda: date(2026, 1, 1))
    owner = Owner(loopback_config(data_root))
    catalog = owner.catalogs.catalog
    scope = INDEX["scope"]
    positives = {"2025-01-30": 2, "2025-01-31": 1, "2025-03-01": 4, "2025-03-02": 1}
    daily = {d: positives.get(d, 0) for d in dates("2025-01-29", "2025-03-03")}
    path = data_root / "data" / package_path(scope, "2025").removesuffix(".json")
    path.parent.mkdir(parents=True)
    items = [date.fromisoformat(d) for d, count in positives.items() for _ in range(count)]
    pq.write_table(pa.table({"symbol": ["S"] * len(items), "trading_date": items}), path)
    catalog.write_dataset(scope, _index(scope, ["symbol", "trading_date"], "symbol", "trading_date"))
    catalog.write_package(scope, "2025", {
        "start_date": min(positives), "end_date": max(positives), "size_bytes": path.stat().st_size,
        "rows": 8, "instruments": 1, "trading_days": 4, "daily_rows": daily,
    })

    def forbid_count_scan(*args, **kwargs):
        pytest.fail("A complete public descriptor must supply calendar counts without reading Parquet rows")

    for operation in ("read", "read_row_group", "read_row_groups", "iter_batches"):
        monkeypatch.setattr(pq.ParquetFile, operation, forbid_count_scan)
    client = _open(owner)
    try:
        params = {"dataset": INDEX["dataset"], "frequency": "1d", "year": 2025, "month": 2}
        body = checked_calendar(client, params)
        assert [m["rows"] for m in body["months"][:4]] == [3, 0, 5, None]
        assert [m["download_status"] for m in body["months"][:4]] == ["ready", None, "ready", None]
        assert next(y for y in body["years"] if y["period"] == "2025")["download_status"] == "ready"
        assert [m["archive_status"] for m in body["months"][:4]] == [None, "empty", None, "no_data"]
        assert [m["archive_rows"] for m in body["months"][:4]] == [None, 0, None, None]
        assert [d["rows"] for d in body["days"]] == [0] * 28
        assert body["months"][1]["complete"] and body["months"][1]["empty_days"] == 28
        assert all(d["data_status"] == "empty" and d["download_status"] is None for d in body["days"])

        daily_descriptor = {
            "start_date": "2025-03-01", "end_date": "2025-03-01", "size_bytes": 123,
            "rows": 6, "instruments": 1, "trading_days": 1,
            "daily_rows": {"2025-03-01": 6},
        }
        catalog.write_package(scope, "20250301", daily_descriptor)
        body = checked_calendar(client, params | {"month": 3})
        year = next(y for y in body["years"] if y["period"] == "2025")
        assert (year["rows"], year["download_status"]) == (4, "ready")
        march = body["months"][2]
        assert (march["rows"], march["data_days"], march["empty_days"], march["missing_days"]) == (1, 1, 1, 29)
        assert not march["complete"]
        assert [m["download_status"] for m in body["months"][:4]] == ["ready", None, "ready", None]
        assert [d["rows"] for d in body["days"][:4]] == [None, 1, 0, None]
        assert [(d["data_status"], d["download_status"]) for d in body["days"][:4]] == [
            ("no_data", None), ("data", "ready"), ("empty", None), ("no_data", None),
        ]
        assert "path" not in body["days"][0]
        main = client.get("/api/console/summary?include_runtime=false").json()
        assert main["datasets"][0]["coverage_timeline"]["year"] == [{"period": "2025", "status": None}]
        catalog.write_package(scope, "20250301", daily_descriptor | {"magnet": "magnet:?xt=urn:btih:" + "a" * 40})
        body = checked_calendar(client, params | {"month": 3})
        year = next(y for y in body["years"] if y["period"] == "2025")
        assert (year["rows"], body["months"][2]["rows"], body["days"][0]["rows"]) == (10, 7, 6)
        assert year["download_status"] == body["months"][2]["download_status"] == body["days"][0]["download_status"] == "missing"
        (task_id,) = owner.catalogs.download_package(package_path(scope, "20250301"))["task_ids"]
        owner.store.set_task(task_id, status="downloading")
        body = checked_calendar(client, params | {"month": 3})
        year = next(y for y in body["years"] if y["period"] == "2025")
        assert [row["download_status"] for row in (year, body["months"][2], body["days"][0])] == ["missing"] * 3
        assert (year["rows"], year["data_days"]) == (10, 4)
        main = client.get("/api/console/summary?include_runtime=false").json()
        assert main["datasets"][0]["coverage_timeline"]["year"] == [{"period": "2025", "status": None}]
    finally:
        client.close()
        owner.close()


def test_public_daily_counts_replace_overlaps_and_distinguish_known_zero():
    store = Mock(root="/synthetic")
    store.dataset.return_value.calendars = {"1d": [FIRST, "2025-01-31", LAST, "2025-02-07"]}
    coarse = package(
        "2025",
        FIRST,
        LAST,
        8,
        daily_rows={
            FIRST: 3,
            "2025-01-31": 0,
            "2025-02-01": 0,
            LAST: 5,
            "2025-02-04": 0,
        },
    )
    latest_day = package("20250203", LAST, LAST, 7)
    year, months, days = summary(store, [coarse, latest_day])
    assert year["rows"] == 10
    assert [row["rows"] for row in months[:3]] == [3, 7, None]
    assert (days[0]["rows"], days[0]["data_status"]) == (0, "empty")
    assert (days[1]["rows"], days[1]["data_status"]) == (None, "no_data")
    assert (days[2]["rows"], days[2]["data_status"], days[2]["download_status"]) == (7, "data", "missing")
    assert days[3]["rows"] == 0
    _, _, january = summary(store, [coarse], month=1)
    assert (january[-1]["rows"], january[-1]["data_status"]) == (0, "empty")
    store.dataset.return_value = None
    _, _, events = summary(store, [coarse], index=INDEX | {"kind": "event"})
    assert (events[0]["rows"], events[0]["data_status"]) == (0, "empty")
    assert events[3]["rows"] == 0  # An explicitly covered zero after the last positive date.
    assert (events[4]["rows"], events[4]["data_status"]) == (None, "no_data")


def test_revision_uses_current_package_paths_for_year_month_and_day():
    store = Mock(root="/synthetic")
    defaults = {"status": "revision", "local_status": "new_version", "version_status": "new_version"}
    # An annual package can explicitly declare a zero beyond its last positive date.
    daily = {FIRST: 3, "2025-02-01": 0, LAST: 5, "2025-03-01": 0}
    annual = package("2025", FIRST, LAST, 8, daily_rows=daily, **defaults)
    feb2 = "2025-02-02"
    month = package("202502", feb2, feb2, 2, daily_rows={feb2: 2}, **defaults)
    day = package("20250203", LAST, LAST, 7, **defaults)
    year, months, days = summary(store, [annual, month, day])
    expected = [annual["path"], month["path"], day["path"]]
    assert year["revision_paths"] == months[1]["revision_paths"] == expected
    assert months[0]["revision_paths"] == [annual["path"]]
    assert "revision_paths" not in months[2]
    assert "revision_paths" not in months[3]
    assert [row["path"] for row in days[1:3]] == expected[1:]
    assert all(row["download_status"] == "revision" for row in [year, months[1], *days[1:3]])
    assert days[0]["rows"] == 0 and days[0]["data_status"] == "empty" and "path" not in days[0]
    assert days[3]["data_status"] == "no_data" and "path" not in days[3]


@pytest.mark.parametrize(
    ("task_state", "local", "expected"),
    [
        ("queued", "new_version", "revision"),
        ("paused", "new_version", "revision"),
        ("failed", "new_version", "revision"),
        ("waiting_metadata_peers", "new_version", "revision"),
        ("waiting_peers", "new_version", "revision"),
        ("fetching_metadata", "new_version", "revision"),
        ("downloading", "new_version", "downloading"),
        ("complete", "new_version", "revision"),
        ("downloading", "available", "ready"),
        ("complete", "available", "ready"),
    ],
)
def test_download_status_depends_on_the_current_local_file_and_matching_transfer(task_state, local, expected):
    store = Mock(root="/synthetic")
    version = "current" if local == "available" else "new_version"
    annual = package(
        "2025", FIRST, LAST, 8, daily_rows={FIRST: 3, "2025-02-01": 0, LAST: 5},
        local_status=local, version_status=version, magnet_status="available",
    )
    task = {"status": task_state, "reason": None}
    result = annual | {"task": task}
    result.update(manage("catalog.rows", {"packages": [result]})[0])
    year, months, days = summary(store, [result])
    assert year["download_status"] == months[1]["download_status"] == days[2]["download_status"] == expected
    assert days[0]["download_status"] is None
    assert ("revision_paths" in year) == (expected == "revision")


def test_complete_archive_requires_every_day_in_the_provided_range():
    store = Mock(root="/synthetic")
    end = "2025-02-04"
    counts = {FIRST: 3, "2025-01-31": 0, "2025-02-01": 0, LAST: 5}
    coarse = package("2025", FIRST, LAST, 8, daily_rows=counts)
    index = INDEX | {
        "provided_range": {"start_date": FIRST, "end_date": end},
        "period_states": {end: "empty"},
    }
    daily = package("20250203", LAST, LAST, 7)
    year, months, days = summary(store, [coarse, daily], index=index)
    assert days[3]["data_status"] == "empty"
    assert year["rows"] == 10 and year["missing_days"] == 1 and not year["complete"]
    assert months[0]["complete"] and not months[1]["complete"]
    assert (year["archive_status"], year["archive_rows"]) == (None, None)
    assert (months[0]["archive_status"], months[0]["archive_rows"]) == ("missing", 3)
    assert (months[1]["archive_status"], months[1]["archive_rows"]) == (None, None)

    local_counts = counts | {"2025-02-02": 0}
    del local_counts["2025-01-31"]
    local_partial = coarse | {"daily_rows": local_counts, "status": "local", "local_status": "available"}
    year, months, _ = summary(store, [local_partial], index=index)
    assert (year["complete"], year["missing_days"], year["archive_status"]) == (False, 1, None)
    assert (months[0]["complete"], months[0]["missing_days"], months[0]["archive_status"]) == (False, 1, None)
    assert (months[1]["complete"], months[1]["archive_status"], months[1]["archive_rows"]) == (True, "ready", 5)

    counts["2025-02-02"] = 0
    coarse = coarse | {"status": "downloading", "task": {"status": "downloading"}}
    year, months, days = summary(store, [coarse, daily], index=index)
    assert year["complete"] and months[1]["complete"]
    assert (year["rows"], year["archive_status"], year["archive_rows"]) == (10, "downloading", 8)
    assert (months[0]["archive_status"], months[0]["archive_rows"]) == ("downloading", 3)
    assert (months[1]["rows"], months[1]["archive_status"], months[1]["archive_rows"]) == (7, "downloading", 5)
    assert months[1]["download_status"] == days[2]["download_status"] == "missing"
    assert days[2]["path"] == daily["path"]
    assert (year["data_days"], year["empty_days"], year["missing_days"]) == (2, 4, 0)
    assert [day["data_status"] for day in days[:5]] == ["empty", "empty", "data", "empty", "no_data"]

    revision = coarse | {"local_status": "new_version", "task": {"status": "queued"}}
    year, months, days = summary(store, [revision, daily], index=index)
    assert (year["archive_status"], year["archive_rows"]) == ("revision", 8)
    assert [m["archive_status"] for m in months[:2]] == ["revision", "revision"]
    assert (days[2]["download_status"], days[2]["rows"]) == ("missing", 7)
    timeline = coverage_timeline(index, [revision, daily], today=date(2026, 1, 1))
    assert timeline["year"] == [{"period": "2025", "status": "revision", "revision": True}]
    timeline = coverage_timeline(index, [revision, daily], today=date(2025, 3, 1))
    # The year is still open. Its month cannot claim the unpublished month archive.
    assert timeline["month"] == [{"period": "202501", "status": None, "revision": True},
                                 {"period": "202502", "status": None}]

    month = package("202502", LAST, LAST, 6, daily_rows={
        "2025-02-01": 0, "2025-02-02": 0, LAST: 6,
    }, local_status="available", status="local")
    _, months, _ = summary(store, [coarse, month, daily], index=index)
    assert (months[1]["rows"], months[1]["archive_status"], months[1]["archive_rows"]) == (7, "ready", 6)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("fqdb.backend.dashboard.coverage.service_date", lambda: date(2025, 2, 5))
        year, months, _ = summary(store, [coarse], index=index)
        assert months[0]["complete"]
        assert months[1]["missing_days"] == 0 and not months[1]["complete"]
        assert not year["complete"]
        assert year["archive_status"] is months[0]["archive_status"] is months[1]["archive_status"] is None


def test_month_zero_requires_evidence_for_all_days():
    store = Mock(root="/synthetic")
    store.dataset.return_value = None
    states = {(date(2025, 2, 1) + timedelta(days=i)).isoformat(): "empty" for i in range(28)}
    index = INDEX | {"period_states": states}
    _, months, _ = summary(store, [], index=index)
    assert (months[1]["rows"], months[1]["data_status"], months[1]["complete"]) == (0, "empty", True)
    assert (months[1]["archive_status"], months[1]["archive_rows"]) == ("empty", 0)
    del states["2025-02-03"]
    february = summary(store, [], index=index)[1][1]
    assert february["rows"] is None and february["archive_status"] == "no_data"


def test_market_calendar_without_source_claim_does_not_assert_zero_records():
    store = Mock(root="/synthetic")
    index = {k: v for k, v in INDEX.items() if k != "provided_range"}
    store.dataset.return_value.calendars = {"1d": ["2024-01-02", "2026-01-02"]}
    old = package("20240102", "2024-01-02", "2024-01-02", 2)
    current = package("20260102", "2026-01-02", "2026-01-02", 2)
    year, months, days = summary(store, [old, current], index=index)
    assert year["rows"] is None and all(m["rows"] is None for m in months)
    assert (days[0]["data_status"], days[0]["rows"], days[0]["download_status"]) == ("no_data", None, None)


def test_default_calendar_follows_today_and_future_requests_are_clamped(monkeypatch):
    monkeypatch.setattr("fqdb.backend.dashboard.coverage.service_date", lambda: date(2026, 2, 5))
    store = Mock(root="/synthetic")
    store.dataset.return_value = None
    index = {key: value for key, value in INDEX.items() if key != "provided_range"}
    future = package("20260212", "2026-02-12", "2026-02-12", 99)
    published = package("20260203", "2026-02-03", "2026-02-03", 3, status="downloading",
                        task={"status": "downloading"})
    index["period_states"] = {"2026-02-01": "empty"}
    body = dataset_coverage(store, index, [future, published])
    assert (body["today"], body["year"], body["month"]) == ("2026-02-05", "2026", "02")
    assert len(body["months"]) == 2 and len(body["days"]) == 28
    assert body["years"][-1]["rows"] == body["months"][-1]["rows"] == 3
    assert [(d["data_status"], d["download_status"], d["rows"]) for d in body["days"][:5]] == [
        ("empty", None, 0),
        ("no_data", None, None),
        ("data", "downloading", 3),
        ("no_data", None, None),
        ("no_data", None, None),
    ]
    assert (body["days"][11]["data_status"], body["days"][11]["rows"]) == ("data", 99)
    assert body["days"][27]["data_status"] == "no_data"
    assert body["days"][27]["download_status"] is None
    timeline = coverage_timeline(index, [future, published], today=date(2026, 2, 5))
    assert timeline["day"][-1]["period"] == "20260205"
    historic = dataset_coverage(store, index, [future, published], year=2024, month=2)
    assert len(historic["months"]) == 12 and len(historic["days"]) == 29
    clamped = dataset_coverage(store, index, [], first_year=2030, last_year=2035, year=2032, month=11)
    assert [row["period"] for row in clamped["years"]] == ["2026"]
    assert clamped["days"][-1]["period"] == "20260228"


@pytest.mark.parametrize("frequency", ["1d", "1m"])
def test_local_archive_does_not_fill_undeclared_dates(frequency):
    store = Mock(root="/synthetic")
    parent = package("2025", FIRST, LAST, 5, status="local", local_status="available",
                     daily_rows={FIRST: 3, LAST: 2}, frequency=frequency)
    index = INDEX | {"frequency": frequency}
    year, months, days = summary(store, [parent], index=index)
    assert year["rows"] == 5
    assert [m["rows"] for m in months[:2]] == [3, 2]
    assert days[2]["download_status"] == "ready"
    assert all(d["data_status"] == "no_data" and d["rows"] is None for d in days if d is not days[2])
    store.entries_by_hash.assert_not_called()
    store.active_file_evidence.assert_not_called()
    store.dataset.assert_not_called()
