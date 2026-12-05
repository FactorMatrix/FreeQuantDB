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


def check_period_dates(schema, frequency, days, first, last, descriptor):
    """Require all expected dates to be represented or explicitly absent."""
    check_published_dates(days, descriptor)
    states = {d: state for d, state in descriptor.get("period_states", {}).items() if first <= d <= last}
    if "unpublished" in states.values():
        raise FQDBError("Complete period contains an explicitly unpublished day")
    bounds = descriptor.get("provided_range", {})
    start, end = max(first, bounds.get("start_date", first)), min(last, bounds.get("end_date", last))
    calendar = schema.calendars.get(frequency, [])
    if calendar and min(calendar) <= start <= end <= max(calendar):
        expected = {d for d in calendar if start <= d <= end}
    elif states or bounds:
        # Without a spanning exchange calendar, every date inside the declared range needs evidence.
        start_date, end_date = date.fromisoformat(start), date.fromisoformat(end)
        expected = {
            (start_date + timedelta(days=i)).isoformat() for i in range((end_date - start_date).days + 1)
        }
    else:
        raise FQDBError("Complete period requires a trusted calendar spanning its full boundaries")
    if (
        expected - states.keys() != set(days)
        or last >= datetime.now(ZoneInfo(schema.timezone)).date().isoformat()
    ):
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
