"""Bridge the SDK to the root-scoped Java range planner and the transfer worker."""

from fqdb.backend.spring import manage, wait_native_job
from fqdb.catalog.magnet import default_catalog_source
from fqdb.catalog.remote import source_root


def _range(store, operation, dataset, frequency, start=None, end=None, **options):
    if store._check_available:
        store._check_available()
    request = {
        "root": str(store.root), "dataset": dataset, "frequency": frequency,
        "start_date": str(start) if start else None, "end_date": str(end) if end else None,
        "primary": source_root(default_catalog_source()),
    }
    plan = wait_native_job(operation, request | options)
    plan.pop("ready")
    return plan


def range_plan(store, dataset, frequency, start=None, end=None):
    return _range(store, "query.range_local", dataset, frequency, start, end)


def read_policy(plan, partial=False, *, auto=True):
    return manage("sdk.plan_policy", {"plan": plan, "partial": partial, "auto": auto})


def plan_status(plan):
    return read_policy(plan)["status"]


def sdk_download(owner, args):
    if args.keys() - {"dataset", "frequency", "start", "end", "require_complete"}:
        raise ValueError("Unexpected download parameters")
    result = _range(owner.store, "sdk.transfer_plan", **args)
    if "refresh" in result:
        owner.catalogs.refresh({"source": result["refresh"]})
        result = _range(owner.store, "sdk.transfer_plan", **args, refreshed=True)
    items = result.pop("items")
    return result | {"task_ids": owner.catalogs._enqueue(items) if items else []}
