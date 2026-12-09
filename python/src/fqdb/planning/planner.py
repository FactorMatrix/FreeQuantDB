from ..catalog.index import select
from ..validation.coverage import dates
from ..validation.files import inspect_file
from fqdb.backend.spring import manage


def package_dates(entry, start, end):
    """Use nominal dates for sparse package selection, not coverage assertions."""
    if entry.sparse:
        return set(dates(max(entry.start, start or entry.start), min(entry.end, end or entry.end)))
    return {d for d in entry.days if (not start or start <= d) and (not end or d <= end)}


def plan(
    store,
    dataset,
    frequency,
    start_date=None,
    end_date=None,
    year=None,
    month=None,
    *,
    granularity=None,
    allow_daily_fallback=False,
    public_periods=None,
):
    entries, start, end = select(store, dataset, frequency, start_date, end_date, year, month)
    if public_periods is not None:
        entries = [e for e in entries if not e.sparse or (e.dataset, e.frequency, e.period) in public_periods]
    schema = store.dataset(dataset)
    metadata = [
        {"index": i, "period": e.period, "kind": e.period_kind, "start": e.start, "end": e.end,
         "days": list(e.days), "sparse": e.sparse, "size": e.size}
        for i, e in enumerate(entries)
    ]
    scoped = manage("query.packageRange", {
        "entries": metadata, "start": start, "end": end, "calendar": schema.calendars.get(frequency) or [],
        "year": bool(year), "month": bool(month), "granularity": granularity, "fallback": allow_daily_fallback,
    })
    candidates = scoped.pop("candidates")
    stale = [i for i in candidates if store.aggregate_stale(entries[i])]
    eligible = manage("query.packageEligible", {
        "candidates": candidates, "daily": scoped.pop("daily"), "stale": stale,
        "kind": scoped["expected_kind"], "fallback": allow_daily_fallback,
    })
    active = {e.key: (e, cache) for e, cache in store.active(dataset, frequency, start, end)}
    observed = []
    for i in eligible.pop("eligible"):
        entry = entries[i]
        old, cache = active.get(entry.key, (None, None))
        status = inspect_file(store.root, entry, schema, deep=False, cached=cache if old == entry else None)
        observed.append(metadata[i] | {"local": status["file"], "current": old == entry,
                                       "supersedes": bool(old and old.revision_order < entry.revision_order)})
    planned = manage("query.packagePlan", {
        "entries": observed, "start": start, "end": end, "expected": scoped["expected_kind"], "preferred": scoped.pop("preferred"),
    })
    for item in planned["items"]:
        item["entry"] = entries[item.pop("index")].to_dict()
    return {"dataset": dataset, "frequency": frequency, "start_date": start, "end_date": end,
            **scoped, **eligible, **planned, "stale_packages": [entries[i].to_dict() for i in stale]}
