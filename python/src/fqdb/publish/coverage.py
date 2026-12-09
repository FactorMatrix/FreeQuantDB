"""Require evidence before recording that a package covers a complete period."""

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from ..catalog.magnet_manifest import dataset_path, json_object, parse_dataset
from ..catalog.models import period_bounds
from ..layout import runtime_path
from ..util import FQDBError, day, safe_path


def declared_coverage(root, schema, frequency):
    if root is None:
        return {}
    relative = dataset_path(f"{schema.id}/{frequency}")
    path = safe_path(runtime_path(root, "catalog"), relative)
    if not path.is_file():
        return {}
    return parse_dataset(relative, json_object(path.read_bytes()))


def check_published_dates(days, descriptor):
    states = descriptor.get("period_states", {})
    if any(d in states for d in days):
        raise FQDBError("Included records conflict with a declared date state")
    bounds = descriptor.get("provided_range")
    if bounds and any(not bounds["start_date"] <= d <= bounds["end_date"] for d in days):
        raise FQDBError("Included records fall outside the declared provided_range")


def period_dates(first, last, descriptor):
    bounds = descriptor.get("provided_range", {})
    start = date.fromisoformat(max(first, bounds.get("start_date", first)))
    end = date.fromisoformat(min(last, bounds.get("end_date", last)))
    return {(start + timedelta(days=i)).isoformat() for i in range((end - start).days + 1)}


def empty_dates(dates, descriptor, calendar=(), *, through=None):
    """Use explicit declarations and the bounded section of a confirmed calendar."""
    empty = dates & descriptor.get("period_states", {}).keys()
    if calendar:
        sessions = set(calendar)
        first, last = min(sessions), max(sessions)
        if through is not None:
            last = min(last, through)
        empty.update(d for d in dates - sessions if first <= d <= last)
    return empty


def check_period_dates(schema, frequency, days, first, last, descriptor, *, approved_empty=()):
    """Require proof for every natural date in the advertised coverage."""
    check_published_dates(days, descriptor)
    dates = period_dates(first, last, descriptor)
    confirmed = empty_dates(dates, descriptor, schema.calendars.get(frequency, ()))
    missing = dates.difference(days, confirmed, approved_empty)
    if missing or last >= datetime.now(ZoneInfo(schema.timezone)).date().isoformat():
        raise FQDBError("An unfinished or missing-day period cannot be declared complete")


def confirm_coverage(schema, frequency, days, kind, period, complete, as_of, counts=None, *, root=None):
    first, last = period_bounds(kind, period)
    if not first <= days[0] <= days[-1] <= last:
        raise FQDBError("Input rows fall outside the requested package period")
    if as_of:
        as_of = day(as_of)
        if not days[-1] <= as_of <= last:
            raise FQDBError("as_of must cover all included trading days within the package period")
    else:
        as_of = days[-1]
    descriptor = declared_coverage(root, schema, frequency)
    if complete:
        check_period_dates(schema, frequency, days, first, last, descriptor)
        for d in days:
            records = schema.instruments.get(d)
            if not records:
                raise FQDBError("Complete period requires authoritative instrument/record coverage")
            actual = (counts or {}).get(d, {})
            if set(actual) - records.keys():
                raise FQDBError(f"Complete period has instruments without coverage metadata: {d}")
            for symbol, expectation in records.items():
                status = expectation.get("status")
                amount = actual.get(symbol, 0)
                if status in ("suspended", "not_listed", "expired"):
                    if amount:
                        raise FQDBError(f"Records conflict with legal absence metadata: {d}, {symbol}")
                elif status != "trading" or expectation.get("expected_rows") is None:
                    raise FQDBError(f"Complete period requires confirmed expected rows: {d}, {symbol}")
                elif amount != expectation["expected_rows"]:
                    raise FQDBError(
                        f"Incomplete record coverage: {d}, {symbol}, actual={amount}, expected={expectation['expected_rows']}"
                    )
    else:
        check_published_dates(days, descriptor)
    return as_of
