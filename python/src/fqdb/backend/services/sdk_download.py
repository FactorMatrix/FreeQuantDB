"""Bridge the SDK to the root-scoped Java range planner and the transfer worker."""

from fqdb.backend.spring import manage, wait_native_job
from fqdb.catalog.magnet import default_catalog_source
from fqdb.catalog.remote import source_root
from fqdb.util import FQDBError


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


def prepare_range(store, request, *, auto=True, partial=False, refreshed=False):
    result = _range(store, "sdk.prepare_range", **request, auto=auto, partial=partial, refreshed=refreshed)
    return result["plan"], result["policy"]


def read_policy(plan, partial=False, *, auto=True):
    return manage("sdk.plan_policy", {"plan": plan, "partial": partial, "auto": auto})


def plan_status(plan):
    return read_policy(plan)["status"]


def sdk_download(owner, args):
    request = args.copy()
    require_complete = request.pop("require_complete", False)
    if type(require_complete) is not bool:
        raise FQDBError("require_complete must be boolean")
    plan, policy = prepare_range(owner.store, request, partial=not require_complete)
    if policy["refresh"]:
        owner.catalogs.refresh({"source": plan["refresh_source"]})
        plan, policy = prepare_range(owner.store, request, partial=not require_complete, refreshed=True)
    packages = plan["missing_packages"]
    # Reuse transfer activation, retry and native verification of explicitly selected packages.
    ids = []
    if policy["enqueue"]:
        ids = owner.catalogs._enqueue([{"package": p, "action": "verify_or_download"} for p in packages])
    status = "queued" if ids else policy["status"]
    return {"task_ids": ids, "status": status, "plan": plan | {"missing_packages": [p["path"] for p in packages]}}
