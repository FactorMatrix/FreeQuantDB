"""Coverage derived from catalog declarations and current package availability."""

from calendar import monthrange
from collections import Counter, defaultdict
from datetime import date
import re

from ...catalog.calendar import published_days
from ...util import FQDBError
from ...validation.coverage import dates


def service_date():
    return date.today()


def _number(value, minimum, maximum, field):
    if value is None:
        return None
    text = str(value)
    if not re.fullmatch(r"[0-9]{1,4}", text) or not minimum <= int(text) <= maximum:
        raise FQDBError(f"无效的{field}。")
    return int(text)


def event_dataset(index):
    return index.get("kind") == "event"


def _covers(parent, child):
    return (
        parent is not None
        and parent["status"] == "local"
        and child["status"] == "local"
        and parent["start_date"] <= child["start_date"] <= child["end_date"] <= parent["end_date"]
    )


def _progress_units(year, periods, events, current_year):
    if events:
        for p in periods.values():
            yield p["period_kind"], p["period"], p["status"]
        return

    closed = int(year) < current_year
    annual = periods.get(year) if closed else None
    months = [p for p in periods.values() if p["period_kind"] == "month"]
    twelve_listed = closed and len(months) == 12
    assembled = twelve_listed and all(p["status"] == "local" for p in months)
    annual_revision = annual and (annual["status"] == "revision" or annual.get("version_status") == "new_version")
    if annual and (not assembled or annual_revision):
        yield "year", year, annual["status"]
    elif assembled:
        yield "year", year, "local"
    elif twelve_listed:
        states = {p["status"] for p in months}
        priority = ("revision", "anomaly", "no_peers", "downloading", "missing")
        yield "year", year, next((status for status in priority if status in states), "pending")

    for p in months:
        if not assembled and not _covers(annual, p):
            yield "month", p["period"], p["status"]
    for p in periods.values():
        if p["period_kind"] == "day" and not (
            _covers(annual, p) or _covers(periods.get(p["period"][:6]), p)
        ):
            yield "day", p["period"], p["status"]


def period_progress(packages, *, events, current_year=None):
    """Count displayed periods and bound each denominator by its first and last period."""
    current_year = service_date().year if current_year is None else current_year
    grouped = defaultdict(dict)
    for p in packages:
        grouped[p["period"][:4]][p["period"]] = p
    counts_by_year = {}
    spans_by_year = {}
    for year, periods in grouped.items():
        counts = {kind: Counter() for kind in ("year", "month", "day")}
        spans = {}
        for kind, period, status in _progress_units(year, periods, events, current_year):
            counts[kind][status] += 1
            first, last = spans.get(kind, (period, period))
            spans[kind] = [min(first, period), max(last, period)]
        counts_by_year[year] = counts
        if spans:
            spans_by_year[year] = spans
    return counts_by_year, spans_by_year


def _download_status(package):
    if package["local_status"] == "available":
        return "ready"
    return "missing" if package["magnet_status"] == "available" else "no_magnet"


def _day_result(period, package, rows):
    result = {"period": period, "rows": rows, "download_status": None}
    if rows:
        return result | {
            "data_status": "data",
            "download_status": _download_status(package),
            "path": package["path"],
        }
    return result | {"data_status": "empty" if rows == 0 else "no_data"}


def _revision_periods(package, cutoff):
    yield package["period"][:4]
    yield from {day[:7].replace("-", "") for day, count in package["daily_rows"].items() if count and day <= cutoff}


def dataset_coverage(store, index, packages, first_year=None, last_year=None, year=None, month=None):
    today = service_date()
    cutoff = today.isoformat()
    first = _number(first_year, 1, 9999, "起始年份")
    last = _number(last_year, 1, 9999, "结束年份")
    focus = _number(year, 1, 9999, "选中年份")
    focus_month = _number(month, 1, 12, "选中月份")
    if first and last and first > last:
        raise FQDBError("年份范围应为连续的 1 至 100 年。")
    result = {
        "today": cutoff,
        "data_dir": str(store.root),
        "scope": index["scope"],
        "event_dataset": event_dataset(index),
        "first_year": None,
        "last_year": None,
        "window_start": None,
        "window_end": None,
        "year": None,
        "month": None,
        "latest_local": None,
        "latest_published": None,
        "years": [],
        "months": [],
        "days": [],
    }
    states = index.get("period_states", {})
    provided = index.get("provided_range", {})
    latest_package = max((p["end_date"] for p in packages), default=None)
    declaration_dates = list(states) + list(provided.values())
    earliest = min([p["start_date"] for p in packages] + declaration_dates, default=None)
    latest = max([p["end_date"] for p in packages] + declaration_dates, default=None)
    last = min(last or today.year, today.year)
    first = min(first, today.year) if first else max(1, last - 9)
    if last - first >= 100:
        raise FQDBError("年份范围应为连续的 1 至 100 年。")
    counts = defaultdict(Counter)
    kinds = defaultdict(Counter)
    revisions = defaultdict(list)
    for p in packages:
        if p["start_date"] > cutoff:
            continue
        if p["status"] == "revision":
            for period in _revision_periods(p, cutoff):
                revisions[period].append(p["path"])
        for length in (4, 6, 8):
            if len(p["period"]) >= length:
                period = p["period"][:length]
                counts[period][p["status"]] += 1
                if length < 8:
                    kinds[period][p["period_kind"]] += 1
    focus = min(focus or last, today.year)
    if not first <= focus <= last:
        raise FQDBError("选中年份应在显示范围内。")
    year = f"{focus:04}"
    annual = [p for p in packages if p["period"].startswith(year)]
    last_month = today.month if focus == today.year else 12
    if focus == today.year:
        focus_month = min(focus_month or today.month, today.month)
    else:
        focus_month = focus_month or max(
            [int(p["end_date"][5:7]) for p in annual]
            + [int(d[5:7]) for d in declaration_dates if d.startswith(year)],
            default=1,
        )
    prefix = f"{year}{focus_month:02}"
    range_start = max(f"{first:04}-01-01", provided.get("start_date", "0001-01-01"))
    range_end = min(f"{last:04}-12-31", cutoff, provided.get("end_date", "9999-12-31"))
    records = published_days(packages, range_start, range_end)

    def daily_record(day):
        return records.get(day, (None, 0 if states.get(day) == "empty" else None))

    def bucket(period, start, end):
        rows = data_days = empty_days = missing_days = 0
        downloads = set()
        for day in dates(max(start, range_start), min(end, range_end)):
            package, count = daily_record(day)
            if count is None:
                missing_days += 1
            elif count:
                data_days += 1
                rows += count
                downloads.add(_download_status(package))
            else:
                empty_days += 1
        all_declared = bool(data_days or empty_days) and not missing_days
        download_status = next((status for status in ("no_magnet", "missing", "ready") if status in downloads), None)
        row = {
            "period": period,
            "counts": dict(counts.get(period, {})),
            "rows": rows if data_days or all_declared else None,
            "data_status": "data" if data_days else "empty" if all_declared else "no_data",
            "download_status": download_status,
            "complete": all_declared and end < cutoff,
            "data_days": data_days,
            "empty_days": empty_days,
            "missing_days": missing_days,
        }
        if period in kinds:
            row["kinds"] = dict(kinds[period])
        revision_paths = revisions.get(period)
        if revision_paths:
            row["revision_paths"] = revision_paths
        return row

    years = [bucket(f"{n:04}", f"{n:04}-01-01", f"{n:04}-12-31") for n in range(first, last + 1)]
    months = [
        bucket(f"{year}{m:02}", f"{year}-{m:02}-01", f"{year}-{m:02}-{monthrange(focus, m)[1]:02}")
        for m in range(1, last_month + 1)
    ]
    last_day = (
        today.day if (focus, focus_month) == (today.year, today.month) else monthrange(focus, focus_month)[1]
    )
    days = [
        _day_result(prefix + f"{n:02}", *daily_record(date(focus, focus_month, n).isoformat()))
        for n in range(1, last_day + 1)
    ]
    return result | {
        "first_year": earliest[:4] if earliest else None,
        "last_year": latest[:4] if latest else None,
        "window_start": f"{first:04}",
        "window_end": f"{last:04}",
        "year": year,
        "month": f"{focus_month:02}",
        "latest_local": max(
            (
                (p.get("observed") or {}).get("end_date") or p["end_date"]
                for p in packages
                if p["local_status"] == "available"
            ),
            default=None,
        ),
        "latest_published": latest_package,
        "years": years,
        "months": months,
        "days": days,
    }
