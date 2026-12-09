"""Coverage derived from catalog declarations and current package availability."""

from calendar import monthrange
from collections import Counter, defaultdict
from datetime import date
import re

from fqdb.catalog.calendar import published_days
from fqdb.catalog.models import period_bounds
from fqdb.util import FQDBError
from fqdb.validation.coverage import dates

_DOWNLOAD_PRIORITY = ("downloading", "revision", "missing", "ready")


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


def coverage_download_status(package):
    if package["local_status"] == "available":
        return "ready"
    if package["magnet_status"] != "available":
        return None
    task = package.get("task")
    if task and task["status"] == "downloading":
        return "downloading"
    return "revision" if package["local_status"] == "new_version" else "missing"


def _complete_archives(packages, scope_range, cutoff, states):
    """Keep closed archives that cover the entire applicable period."""
    native, year_months = {}, {}
    for package in packages:
        period = package["period"]
        kind = {4: "year", 6: "month"}.get(len(period))
        if not kind or not (status := coverage_download_status(package)):
            continue
        first, last = period_bounds(kind, period)
        if last >= cutoff:
            continue
        first, last = max(first, scope_range[0]), min(last, scope_range[1])
        daily_rows = package["daily_rows"]
        month_rows = Counter()
        for day in dates(first, last):
            count = daily_rows.get(day)
            if count is None and states.get(day) != "empty":
                break
            if count:
                month_rows[day[5:7]] += count
        else:
            if month_rows:
                native[period] = status, month_rows.total()
                if kind == "year":
                    year_months.update({period + m: (status, count) for m, count in month_rows.items()})
    return year_months | native


def _archive_coverage(period, span, scope_range, cutoff, archives, tally):
    first, last = span
    if last >= cutoff:
        return None, None
    first, last = max(first, scope_range[0]), min(last, scope_range[1])
    if first > last:
        return "no_data", None
    expected = (date.fromisoformat(last) - date.fromisoformat(first)).days + 1
    if tally["empty"] == expected:
        return "empty", 0
    if period in archives:
        return archives[period]
    if any(tally[state] for state in _DOWNLOAD_PRIORITY):
        return None, None
    return "no_data", None


def _timeline_periods(today, first_year):
    year, month = today.year, today.month
    return {
        "year": [(f"{y:04}", date(y, 1, 1), date(y, 12, 31)) for y in range(first_year, year)],
        "month": [
            (f"{year:04}{m:02}", date(year, m, 1), date(year, m, monthrange(year, m)[1]))
            for m in range(1, month)
        ],
        "day": [(f"{year:04}{month:02}{d:02}", date(year, month, d), date(year, month, d))
                for d in range(1, today.day + 1)],
    }


def coverage_timeline(index, packages, *, today):
    """Build calendar slots with the availability of the most specific declared records."""
    states = index.get("period_states", {})
    provided = index.get("provided_range", {})
    declarations = [p["start_date"] for p in packages] + list(states) + list(provided.values())
    earliest = min(declarations, default=today.isoformat())
    first_year = max(today.year - 99, int(earliest[:4]))
    slots = _timeline_periods(today, first_year)
    counts = {period: Counter() for items in slots.values() for period, _, _ in items}
    first_date = max(f"{min(first_year, today.year):04}-01-01", provided.get("start_date", "0001-01-01"))
    cutoff = today.isoformat()
    last_date = min(cutoff, provided.get("end_date", "9999-12-31"))
    scope_range = first_date, last_date
    archives = _complete_archives(packages, scope_range, cutoff, states)
    actual = published_days(packages, first_date, last_date)
    daily_status = {
        day: "empty" for day, state in states.items() if state == "empty" and first_date <= day <= last_date
    }
    daily_status.update({
        day: (coverage_download_status(package) or "no_data") if rows else "empty"
        for day, (package, rows) in actual.items()
    })

    def displayed_periods(day):
        compact = day.replace("-", "")
        return (compact[:length] for length in (4, 6, 8) if compact[:length] in counts)

    for day, status in daily_status.items():
        for period in displayed_periods(day):
            counts[period][status] += 1

    revisions = {
        period
        for day, status in daily_status.items() if status == "revision"
        for period in displayed_periods(day)
    }
    lower, upper = date.fromisoformat(first_date), date.fromisoformat(last_date)
    result = {}
    for kind, periods in slots.items():
        cells = []
        for period, start, end in periods:
            tally = counts[period]
            if kind == "day":
                available = next((status for status in _DOWNLOAD_PRIORITY if tally[status]), None)
                expected = lower <= start <= upper
                status = available or ("empty" if expected and tally["empty"] else "no_data")
            else:
                status, _ = _archive_coverage(
                    period, (start.isoformat(), end.isoformat()), scope_range, cutoff, archives, tally,
                )
            cell = {"period": period, "status": status}
            if status == "revision" or (status is None and period in revisions):
                cell["revision"] = True
            cells.append(cell)
        result[kind] = cells
    return result


def _day_result(period, package, rows):
    download = coverage_download_status(package) if rows else None
    if download:
        return {
            "period": period,
            "rows": rows,
            "data_status": "data",
            "download_status": download,
            "path": package["path"],
        }
    return {
        "period": period,
        "rows": 0 if rows == 0 else None,
        "data_status": "empty" if rows == 0 else "no_data",
        "download_status": None,
    }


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
        if coverage_download_status(p) == "revision":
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
    scope_range = range_start, range_end
    archives = _complete_archives(packages, scope_range, cutoff, states)
    records = published_days(packages, range_start, range_end)

    def daily_record(day):
        return records.get(day, (None, 0 if states.get(day) == "empty" else None))

    def bucket(period, start, end):
        rows = 0
        tally = Counter()
        for day in dates(max(start, range_start), min(end, range_end)):
            package, count = daily_record(day)
            download = coverage_download_status(package) if count else None
            if download:
                rows += count
            tally[download or ("empty" if count == 0 else "no_data")] += 1
        data_days = sum(tally[status] for status in _DOWNLOAD_PRIORITY)
        empty_days, missing_days = tally["empty"], tally["no_data"]
        all_declared = bool(data_days or empty_days) and not missing_days
        download_status = next((status for status in _DOWNLOAD_PRIORITY if tally[status]), None)
        archive_status, archive_rows = _archive_coverage(
            period, (start, end), scope_range, cutoff, archives, tally,
        )
        row = {
            "period": period,
            "counts": dict(counts.get(period, {})),
            "rows": rows if data_days or all_declared else None,
            "data_status": "data" if data_days else "empty" if all_declared else "no_data",
            "download_status": download_status,
            "archive_status": archive_status,
            "archive_rows": archive_rows,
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
