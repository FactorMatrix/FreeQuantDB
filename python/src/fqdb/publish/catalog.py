"""Write local package descriptions and export a magnet-only catalog mirror."""

from pathlib import Path

from ..backend.spring import wait_native_job


def write_publication(store, entry, *, rollup=None, sealed=False, day_counts=None):
    """Describe an already verified local publication without exposing native metadata."""
    schema = store.schema(entry.scope)
    fields = list(schema["fields"]) if isinstance(schema.get("fields"), (dict, list)) else []
    keys = schema.get("primary_key") or [schema.get("instrument_column"), schema.get("time_column")]
    calendar = schema.get("calendar")
    if calendar is None and isinstance(schema.get("calendars"), dict):
        is_daily = "trading_date" in fields
        calendar = schema["calendars"].get("1d" if is_daily else "1m", ())
    wait_native_job("publication.write_receipts", {
        "root": str(store.root), "entry": entry.to_dict(), "rollup": rollup, "sealed": sealed, "counts": day_counts,
        "fields": fields, "keys": list(keys), "timezone": schema.get("timezone"),
        "calendar": list(calendar or ()),
    })


def export_public_catalog(
    store,
    output,
    *,
    scope=None,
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
        "period": period or None, "year": year, "month": month,
        "start_date": start_date, "end_date": end_date, "dry_run": dry_run,
    })["value"]
