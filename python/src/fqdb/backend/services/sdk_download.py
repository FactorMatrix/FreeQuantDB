"""Plan SDK reads from published trading-day counts and verified local packages."""

from fqdb.backend.spring import manage

from fqdb.backend.repositories.market import local_sparse_dates
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.publish.paths import immutable_file
from fqdb.util import FQDBError, safe_path, sha256
from fqdb.validation.files import inspect_file_stat
from .catalogs import scope_bounds


def _verified_dates(store, active, latest, packages, schema, frequency, first, last):
    """A nominal year or month alone is never evidence of a local trading day."""
    result = {}
    local_hashes = {}
    for entry, evidence in active:
        if latest.get(entry.key, entry).info_hash != entry.info_hash or store.aggregate_stale(entry):
            continue
        public = packages.get(entry.period)
        if public and public["info_hash"] and public["info_hash"] != entry.info_hash:
            continue
        paths = (safe_path(store.root, entry.file), immutable_file(store.root, entry))
        try:
            if any(inspect_file_stat(p.stat(), entry, evidence)["file"] != "verified_cached" for p in paths):
                continue
        except FileNotFoundError:
            continue
        if public and not public["info_hash"] and public.get("sha256"):
            digest = entry.sha256 or sha256(paths[1])
            if digest == public["sha256"]:
                local_hashes[entry.period] = entry.info_hash
        if not entry.sparse:
            days = entry.days
        elif public and entry.info_hash in (public["info_hash"], local_hashes.get(entry.period)):
            # These verified bytes are the exact release described by daily_rows.
            days = (d for d, rows in public["daily_rows"].items() if rows > 0)
        elif schema is not None:
            days = local_sparse_dates(store, schema, frequency, [(entry, evidence)])
        else:
            continue
        result[entry.info_hash] = {d for d in days if first <= d <= last}
    return result, local_hashes


def range_plan(store, dataset, frequency, start=None, end=None):
    """Resolve one inclusive date range using local state; never contact a peer or mirror."""
    start, end = scope_bounds(start, end)
    scope = f"{dataset}/{frequency}"
    catalog = MagnetCatalog(store.root)
    index, descriptors, latest_date = catalog.range_descriptors(scope, start, end)
    by_period = {p["period"]: p for p in descriptors}
    schema = store.catalog_market_schema(index) if index else store.dataset(dataset, required=False)
    active = store.active(dataset, frequency, start, end)
    entries = store.entries(dataset, frequency, start, end)
    latest = {entry.key: entry for entry in entries}
    first, last = start or "0001-01-01", end or "9999-12-31"
    bounds = (index or {}).get("provided_range", {})
    published_end = bounds.get("end_date") or latest_date
    calendar = (schema.calendars.get(frequency) or []) if schema else []
    past_latest = max(start or "", end or "") > (published_end or "")
    source = catalog.dataset_source(scope) if index and (end is None or past_latest or (calendar and not bounds)) else None
    local, aliases = _verified_dates(store, active, latest, by_period, schema, frequency, first, last)
    releases = {e.info_hash: e for e in entries}
    releases.update({e.info_hash: e for e, _ in active if e.info_hash not in releases})
    plan = manage("query.range", {
        "start": start, "end": end, "lower": bounds.get("start_date"), "upper": bounds.get("end_date"),
        "latest": latest_date, "index": index is not None, "source": bool(source),
        "calendar": calendar, "empty": list((index or {}).get("period_states", {})),
        "packages": [
            {"period": p["period"], "hash": p["info_hash"] or None, "bytes": p["size_bytes"], "rows": p["daily_rows"],
             "inputs": {i["period"]: i["info_hash"] for i in (p.get("rollup") or {}).get("inputs", [])}}
            for p in descriptors
        ],
        "verified": {h: sorted(days) for h, days in local.items()}, "aliases": aliases,
        "releases": [{"hash": h, "period": e.period, "days": [d for d in e.days if first <= d <= last],
                      "digests": {d: v for d, v in e.daily_sources.items() if first <= d <= last}}
                     for h, e in releases.items()],
    })
    plan["missing_packages"] = [by_period[p] for p in plan.pop("periods")]
    return {"dataset": dataset, "frequency": frequency, "refresh_source": source, **plan}


def read_policy(plan, partial=False, *, auto=True):
    return manage("query.policy", {
        "data": plan["data_days"], "gaps": plan["unavailable_days"], "empty": plan["empty"],
        "scope": f"{plan.get('dataset', '')}/{plan.get('frequency', '')}", "catalogKnown": plan.get("catalog_known", False),
        "needsCatalog": plan.get("needs_catalog", False), "latest": plan.get("needs_latest", False),
        "packages": bool(plan.get("missing_packages")), "partial": partial, "auto": auto,
    })


def plan_status(plan):
    return read_policy(plan)["status"]


def sdk_download(owner, args):
    request = args.copy()
    require_complete = request.pop("require_complete", False)
    if type(require_complete) is not bool:
        raise FQDBError("require_complete must be boolean")
    plan = range_plan(owner.store, **request)
    policy = read_policy(plan, partial=not require_complete)
    if policy["refresh"]:
        owner.catalogs.refresh({"source": plan["refresh_source"]})
        plan = range_plan(owner.store, **request)
        plan["needs_latest"] = False
        policy = read_policy(plan, partial=not require_complete)
    packages = plan["missing_packages"]
    # Reuse transfer activation, retry and native verification of explicitly selected packages.
    ids = []
    if policy["enqueue"]:
        ids = owner.catalogs._enqueue([{"package": p, "action": "verify_or_download"} for p in packages])
    status = "queued" if ids else policy["status"]
    return {"task_ids": ids, "status": status, "plan": plan | {"missing_packages": [p["path"] for p in packages]}}
