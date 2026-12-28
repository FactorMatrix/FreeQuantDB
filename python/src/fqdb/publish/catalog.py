"""Write local package descriptions and export a magnet-only catalog mirror."""

from pathlib import Path

from ..backend.spring import wait_native_job


def write_publication(store, entry, *, rollup=None, sealed=False, day_counts=None):
    """Describe an already verified local publication without exposing native metadata."""
    schema = store.dataset(entry.dataset).for_frequency(entry.frequency)
    wait_native_job("publication.write_receipts", {
        "root": str(store.root), "entry": entry.to_dict(), "rollup": rollup, "sealed": sealed, "counts": day_counts,
        "fields": list(schema.fields), "keys": schema.primary_key, "timezone": schema.timezone,
        "calendar": list(schema.calendars.get(entry.frequency, ())),
    })


def export_public_catalog(
    store,
    output,
    *,
    scope=None,
    dataset=None,
    frequency=None,
    period=None,
    year=None,
    month=None,
    start_date=None,
    end_date=None,
    dry_run=False,
):
    """Export verified, visible local publications to one v6 catalog root."""
    return wait_native_job("publication.export_mirror", {
        "root": str(store.root), "output": str(Path(output).expanduser().resolve()), "scope": scope,
        "dataset": dataset, "frequency": frequency, "period": period or None, "year": year, "month": month,
        "start_date": start_date, "end_date": end_date, "dry_run": dry_run,
    })["value"]
