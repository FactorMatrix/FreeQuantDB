"""Return each day's selected public package and declared row count."""

from fqdb.backend.spring import manage


def published_days(packages, first, last):
    packages = list(packages)
    selected = manage("catalog.days", {
        "first": first, "last": last, "packages": [{k: p[k] for k in ("period", "daily_rows")} for p in packages],
    })
    return {d: (packages[i], rows) for d, (i, rows) in selected.items()}
