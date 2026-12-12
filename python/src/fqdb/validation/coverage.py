from datetime import date, timedelta

from fqdb.backend.spring import wait_native_job


def dates(start, end):
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    for offset in range((last - first).days + 1):
        yield (first + timedelta(days=offset)).isoformat()


def coverage(
    schema, frequency, entries, local, start=None, end=None, root=None, deep=False, observed_days=None
):
    return wait_native_job("quality.audit_coverage", {
        "schema": schema.to_dict(), "frequency": frequency, "start": start, "end": end,
        "root": str(root) if root else None, "deep": deep, "observed": observed_days or {},
        "published": [entry.to_dict() for entry in entries], "local": [entry.to_dict() for entry, _ in local],
    })["result"]
