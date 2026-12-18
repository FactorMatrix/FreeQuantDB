"""Range planning uses daily declarations and the exact identities of cached packages."""
import json

import pytest

from fqdb.backend.services.core import Owner
from magnet_helpers import plan_status, range_plan
from fqdb.catalog.magnet_manifest import package_path
from fqdb.publish.paths import immutable_file
from gateway_helpers import loopback_config
from test_contracts import DAYS, setup_store
from test_magnet_catalog import DATASET_BODY, SCOPE, description, http_mirror, install_mirror


DATASET, FREQUENCY = SCOPE.rsplit("/", 1)


def test_unbounded_publication_reports_undeclared_dates_and_open_start_after_latest(data_root):
    owner = Owner(loopback_config(data_root))
    first, gap, last, after = [f"2026-01-0{n}" for n in range(1, 5)]
    try:
        catalog = owner.catalogs.catalog
        catalog.write_dataset(SCOPE, DATASET_BODY)
        for d, identity in [(first, "a"), (last, "b")]:
            catalog.write_package(SCOPE, d.replace("-", ""), description(d, identity))
        for start, end in [(None, None), (gap, last), (gap, gap), (None, gap)]:
            plan = range_plan(owner.store, DATASET, FREQUENCY, start, end)
            assert plan["unavailable_days"] == [gap]
        strict = owner.dispatch("sdk_download", {"dataset": DATASET, "frequency": FREQUENCY, "require_complete": True})
        assert strict["status"] == "partial" and strict["task_ids"] == []

        future = range_plan(owner.store, DATASET, FREQUENCY, after)
        assert (future["start"], future["end"], future["unavailable_days"]) == (after, after, [after])
        assert plan_status(future) == "no_data" and future["missing_packages"] == []
    finally:
        owner.close()


def test_plans_only_positive_days_and_distinguishes_empty_unknown_and_unavailable(data_root):
    owner = Owner(loopback_config(data_root))
    first, second, third, fourth = [f"2026-01-0{n}" for n in range(1, 5)]
    p = description(first, "a", end_date=fourth, trading_days=2, rows=4,
                    daily_rows={first: 2, second: 0, fourth: 2})
    try:
        owner.catalogs.catalog.write_dataset(SCOPE, DATASET_BODY | {
            "provided_range": {"start_date": first, "end_date": fourth},
        })
        owner.catalogs.catalog.write_package(SCOPE, "2026", p)
        owner.catalogs.catalog.write_package(SCOPE, "20260104", description(fourth))
        plan = range_plan(owner.store, DATASET, FREQUENCY)
        assert (plan["start"], plan["end"]) == (first, fourth)
        assert plan["unavailable_days"] == [third, fourth]
        assert plan["data_days"] == [first, fourth]
        assert plan["source_hashes"] == {first: "a" * 40}
        assert [p["period"] for p in plan["missing_packages"]] == ["2026"]
        assert plan_status(plan) == "partial"

        empty = range_plan(owner.store, DATASET, FREQUENCY, second, second)
        assert empty["empty"] and empty["missing_packages"] == [] and plan_status(empty) == "empty"
        unknown = range_plan(owner.store, DATASET, FREQUENCY, third, third)
        assert unknown["unavailable_days"] == [third] and plan_status(unknown) == "no_data"
        strict = owner.dispatch("sdk_download", {"dataset": DATASET, "frequency": FREQUENCY,
                                                 "require_complete": True})
        assert strict["task_ids"] == [] and owner.store.tasks() == []
        assert strict["status"] == "partial"
    finally:
        owner.close()


def test_revision_and_lost_immutable_copy_reenter_the_queue(data_root):
    store, schema, _ = setup_store(data_root)
    owner = Owner(loopback_config(data_root))
    try:
        entries = {e.trading_date: e for e in store.entries(schema.id, FREQUENCY)}
        day = DAYS[0]
        old = entries[day]
        assert range_plan(store, schema.id, FREQUENCY, day, day)["missing_packages"] == []
        catalog = owner.catalogs.catalog
        body = json.loads((catalog.directory / package_path(SCOPE, old.period)).read_bytes())
        catalog.write_package(SCOPE, old.period, {k: v for k, v in body.items() if k != "magnet"})
        available = range_plan(store, schema.id, FREQUENCY, day, day)
        assert available["source_hashes"] == {day: old.info_hash} and plan_status(available) == "complete"
        catalog.write_package(SCOPE, old.period, body)
        immutable_file(store.root, old).unlink()
        missing = range_plan(store, schema.id, FREQUENCY, day, day)["missing_packages"]
        assert [p["info_hash"] for p in missing] == [old.info_hash]

        revised_day = DAYS[1]
        owner.catalogs.catalog.write_package(SCOPE, revised_day.replace("-", ""), description(revised_day, "b"))
        plan = range_plan(store, schema.id, FREQUENCY, revised_day, revised_day)
        assert [p["info_hash"] for p in plan["missing_packages"]] == ["b" * 40]
        assert plan["source_hashes"] == {revised_day: "b" * 40}
    finally:
        owner.close()


@pytest.mark.parametrize("with_bounds", [True, False])
def test_explicit_newer_dates_refresh_the_original_mirror_once(data_root, with_bounds):
    owner = Owner(loopback_config(data_root / "SYNTHETIC-reader"))
    source = data_root / "SYNTHETIC-source"
    first, following = "2026-01-02", "2026-01-03"
    index = DATASET_BODY | ({"provided_range": {"start_date": first, "end_date": first}} if with_bounds else {})
    packages = {package_path(SCOPE, "20260102"): description(first, "a")}
    with http_mirror(source) as (url, calls):
        try:
            install_mirror(source, packages, dataset=index)
            owner.catalogs.refresh({"source": url})
            assert not range_plan(owner.store, DATASET, FREQUENCY, first)["needs_catalog"]
            calls.clear()
            plan = range_plan(owner.store, DATASET, FREQUENCY, following, following)
            assert plan["needs_catalog"]
            # A new declaration of zero needs only the updated JSON, with no data task.
            updated = index | {"period_states": {following: "empty"}}
            if with_bounds:
                updated["provided_range"] = {"start_date": first, "end_date": following}
            install_mirror(source, packages, dataset=updated)
            result = owner.dispatch("sdk_download", {"dataset": DATASET, "frequency": FREQUENCY,
                                                     "start": following, "end": following, "require_complete": True})
            assert result["task_ids"] == [] and result["status"] == "empty"
            assert sum(path == "/index.json" for path, _ in calls) == 1
            # The installed index already covers the start. An omitted end follows the mirror forward.
            latest = "2026-01-04"
            updated["period_states"][latest] = "empty"
            if with_bounds:
                updated["provided_range"]["end_date"] = latest
            install_mirror(source, packages, dataset=updated)
            cached = range_plan(owner.store, DATASET, FREQUENCY, following)
            assert cached["end"] == following and cached["needs_latest"] and not cached["needs_catalog"]
            refreshed = owner.dispatch("sdk_download", {"dataset": DATASET, "frequency": FREQUENCY, "start": following})
            assert refreshed["plan"]["end"] == latest and not refreshed["plan"]["needs_latest"]
            assert refreshed["status"] == "empty" and not refreshed["task_ids"] and sum(path == "/index.json" for path, _ in calls) == 2
        finally:
            owner.close()


@pytest.mark.parametrize("key", ["root", "primary", "refreshed", "default_source", "items"])
def test_sdk_body_cannot_override_owner_or_catalog(data_root, key):
    owner = Owner(loopback_config(data_root))
    try:
        with pytest.raises(ValueError, match="Unexpected download parameters"):
            owner.dispatch("sdk_download", {"dataset": DATASET, "frequency": FREQUENCY, key: True})
        assert not owner.store.tasks()
    finally:
        owner.close()
