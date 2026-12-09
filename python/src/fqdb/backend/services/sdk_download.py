"""Plan SDK reads from published trading-day counts and verified local packages."""

from collections import defaultdict

from fqdb.backend.repositories.market import local_sparse_dates
from fqdb.catalog.calendar import published_days
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.publish.paths import immutable_file
from fqdb.util import FQDBError, safe_path, sha256
from fqdb.validation.coverage import dates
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


def _source_hashes(day, winner, packages, recipes):
    """Follow exact identities in rollup recipes in either direction for this day."""
    stamp = day.replace("-", "")
    edges = []
    for length in (4, 6):
        parent = packages.get(stamp[:length])
        if parent is None or parent["daily_rows"].get(day) != winner["daily_rows"][day]:
            continue
        inputs = recipes.get(parent["period"], {})
        child = inputs.get(stamp) or inputs.get(stamp[:6])
        if child:
            edges.append((parent["info_hash"], child))
    hashes = {winner["info_hash"]} if winner["info_hash"] else set()
    # A day can connect through a month to a year, or through a year to a day.
    for parent, child in edges + edges[::-1]:
        if parent in hashes or child in hashes:
            hashes.update((parent, child))
    return hashes


def _select_sources(public, local, local_hashes, active, entries, descriptors):
    packages = {p["period"]: p for p in descriptors}
    by_hash = {p["info_hash"]: p for p in descriptors if p["info_hash"]}
    recipes = {
        p["period"]: {i["period"]: i["info_hash"] for i in p["rollup"]["inputs"]}
        for p in descriptors if p.get("rollup")
    }
    local_entries = {e.info_hash: e for e, _ in active}
    releases = {e.info_hash: e for e in entries if e.daily_sources}
    local_digest = defaultdict(set)
    for identity, days in local.items():
        e = local_entries[identity]
        for d in days:
            if digest := e.daily_sources.get(d):
                local_digest[d, digest].add(identity)
    pending, sources, unavailable = defaultdict(set), {}, set()
    for d, (winner, count) in sorted(public.items()):
        if not count:
            continue
        identities = _source_hashes(d, winner, packages, recipes)
        original = releases.get(winner["info_hash"])
        if original and (digest := original.daily_sources.get(d)):
            identities.update(local_digest[d, digest])
        if winner["period"] in local_hashes:
            identities.add(local_hashes[winner["period"]])
        ready = [h for h in identities if d in local.get(h, ())]
        if ready:
            # The native reader prefers the most specific verified version for a day.
            sources[d] = max(ready, key=lambda h: len(local_entries[h].period))
            continue
        candidates = [h for h in identities if h in by_hash and by_hash[h]["daily_rows"].get(d) == count]
        if not candidates:
            unavailable.add(d)
        for h in candidates:
            pending[h].add(d)

    # Prefer a small day package for a single day and an economical archive for a wider interval.
    selected = []
    for h in sorted(pending, key=lambda h: (by_hash[h]["size_bytes"] / len(pending[h]), -len(pending[h]), h)):
        needed = pending[h] - sources.keys()
        if needed:
            selected.append(by_hash[h])
            sources.update(dict.fromkeys(needed, h))
    return sources, selected, unavailable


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
    needs_latest = end is None and source is not None
    public = published_days(
        descriptors, max(first, bounds.get("start_date", first)), min(last, bounds.get("end_date", last))
    )
    empty_days = {d for d in (index or {}).get("period_states", {}) if first <= d <= last}
    local, local_hashes = _verified_dates(store, active, latest, by_period, schema, frequency, first, last)
    observed = set().union(*local.values())
    registered = {d for e in entries for d in e.days if first <= d <= last}
    known = public.keys() | empty_days | observed | registered
    if start is None:
        start = bounds.get("start_date") or min(known, default=None)
        if index and end and (start is None or start > end):
            start = end
    if end is None:
        end = bounds.get("end_date") or max(known, default=None)
        if index and start and (end is None or end < start):
            end = start
    expected = {d for d in calendar if (start or first) <= d <= (end or last)}
    gaps = expected - known
    if index and start and end:
        if bounds:
            gaps = set(dates(start, end)) - public.keys() - empty_days
        else:
            gaps = set(dates(start, end)) - known
            if gaps and calendar and not source:
                # A standalone publication may define its own trading calendar.
                lower, upper = min(calendar), max(calendar)
                gaps = {d for d in gaps if d in expected or d < lower or d > upper}
    data_days = {d for d, (_, count) in public.items() if count}
    empty_days.update(d for d, (_, count) in public.items() if not count)
    empty_days.difference_update(data_days)
    standalone = set() if bounds else (observed | registered) - public.keys() - empty_days
    data_days.update(standalone)
    gaps.update(standalone - observed)
    sources, selected, unavailable = _select_sources(public, local, local_hashes, active, entries, descriptors)
    gaps.update(unavailable)
    fully_empty = bool(start and end and not data_days and not gaps and start <= end and (
        all(d in empty_days for d in dates(start, end)) or (
            calendar and min(calendar) <= start <= end <= max(calendar) and not expected
        )
    ))
    within_known = bool(start and end and (
        (calendar and min(calendar) <= start <= end <= max(calendar)) or
        (observed and min(observed) <= start <= end <= max(observed))
    ))
    needs_catalog = index is None and not fully_empty and (not within_known or bool(gaps))
    if needs_catalog and start and end and not within_known and (known or calendar):
        # Explicit bounds may extend beyond a standalone cache. A failed catalog
        # lookup must not turn its unknown leading/trailing dates into a complete read.
        edges = set(known) | set(calendar)
        lower, upper = min(edges), max(edges)
        gaps.update(d for d in dates(start, end) if d < lower or d > upper)
    return {
        "dataset": dataset, "frequency": frequency, "start": start, "end": end,
        "catalog_known": index is not None, "needs_catalog": bool(needs_catalog or (source and past_latest)),
        "needs_latest": needs_latest, "refresh_source": source,
        "empty": fully_empty, "data_days": sorted(data_days), "unavailable_days": sorted(gaps),
        "missing_packages": selected, "source_hashes": sources,
    }


def plan_status(plan):
    if plan["empty"]:
        return "empty"
    if not set(plan["data_days"]).difference(plan["unavailable_days"]):
        return "no_data"
    return "partial" if plan["unavailable_days"] else "complete"


def sdk_download(owner, args):
    request = args.copy()
    require_complete = request.pop("require_complete", False)
    if type(require_complete) is not bool:
        raise FQDBError("require_complete must be boolean")
    plan = range_plan(owner.store, **request)
    if plan["needs_catalog"] or plan["needs_latest"]:
        owner.catalogs.refresh({"source": plan["refresh_source"]})
        plan = range_plan(owner.store, **request)
        plan["needs_latest"] = False
    packages = plan["missing_packages"]
    # Reuse transfer activation, retry and native verification of explicitly selected packages.
    ids = []
    if packages and not (require_complete and plan["unavailable_days"]):
        ids = owner.catalogs._enqueue([{"package": p, "action": "verify_or_download"} for p in packages])
    status = "queued" if ids else plan_status(plan)
    return {"task_ids": ids, "status": status, "plan": plan | {"missing_packages": [p["path"] for p in packages]}}
