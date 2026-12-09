"""Plan SDK reads from published trading-day counts and verified local packages."""

from fqdb.backend.spring import manage

from fqdb.backend.repositories.market import local_sparse_package_dates
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.publish.paths import immutable_file
from fqdb.util import FQDBError, safe_path, sha256
from .catalogs import scope_bounds


def _stamp(path):
    try:
        stat = path.stat()
    except FileNotFoundError:
        return None
    return {"size": stat.st_size, "mtime": stat.st_mtime_ns}


def _verified_dates(store, active, probes, packages, schema, dataset, frequency, start, end):
    files = list(probes["stat"])
    if probes["archives"]:
        history = store.day_revision_facts(dataset, frequency, probes["spans"])
        archives = [active[h][0] for h in probes["archives"]]
        files.extend(manage("query.currentArchives", {
            "children": history,
            "archives": [{"hash": e.info_hash, "period": e.period, "sources": e.daily_sources} for e in archives],
        }))
    records = {}
    for h in files:
        entry, evidence = active[h]
        public = packages.get(entry.period) or {}
        records[h] = {
            "hash": h, "period": entry.period, "sparse": entry.sparse, "expected": entry.size,
            "cached": {"size": evidence["size"], "mtime": evidence["mtime_ns"]},
            "visible": _stamp(safe_path(store.root, entry.file)), "immutable": _stamp(immutable_file(store.root, entry)),
            "published": public.get("info_hash") or None, "sha": entry.sha256 or None, "expectedSha": public.get("sha256") or None,
        }
    policy = manage("query.probeDates", {"schema": schema is not None, "files": list(records.values())})
    if policy["checksum"]:
        checked = []
        for h in policy["checksum"]:
            entry = active[h][0]
            immutable = immutable_file(store.root, entry)
            try:
                digest = sha256(immutable)
            except FileNotFoundError:
                continue
            checked.append(records[h] | {"sha": digest, "immutable": _stamp(immutable),
                                         "visible": _stamp(safe_path(store.root, entry.file))})
        followup = manage("query.probeDates", {"schema": schema is not None, "files": checked})
        policy["parquet"].extend(followup["parquet"])
        policy["aliases"].update(followup["aliases"])
        policy["trusted"].update(followup["trusted"])
    observed = {}
    if policy["parquet"]:
        observed = local_sparse_package_dates(store, schema, frequency,
                                              [active[h] for h in policy["parquet"]], start, end)
    return observed, policy["aliases"], policy["trusted"]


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
    latest = {entry.key: entry.info_hash for entry in entries}
    first, last = start or "0001-01-01", end or "9999-12-31"
    bounds = (index or {}).get("provided_range", {})
    calendar = (schema.calendars.get(frequency) or []) if schema else []
    probes = manage("query.probes", {
        "start": start, "end": end, "latest": latest_date, "upper": bounds.get("end_date"),
        "index": index is not None, "calendar": bool(calendar), "bounded": bool(bounds),
        "candidates": [{"hash": e.info_hash, "period": e.period, "kind": e.period_kind, "sparse": e.sparse,
                        "latest": latest.get(e.key),
                        "published": (by_period.get(e.period) or {}).get("info_hash") or None}
                       for e, _ in active],
    })
    source = catalog.dataset_source(scope) if probes["source"] else None
    local, aliases, trusted = _verified_dates(store, {e.info_hash: (e, v) for e, v in active},
                                             probes, by_period, schema, dataset, frequency, start, end)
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
        "verified": local, "aliases": aliases, "trusted": trusted,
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
