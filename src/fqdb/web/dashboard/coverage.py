"""Coverage derived from catalog declarations and current package availability."""

from calendar import monthrange
from collections import Counter, defaultdict
from datetime import date
import re

from ...service.transfers import WORK_STATES
from ...util import FQDBError
from ...validation.coverage import dates
from .record_counts import RecordCounts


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
    if "kind" in index:
        return index["kind"] == "event"
    value = " ".join((index["scope"], index["name"], index["time_column"])).lower()
    words = " ".join(re.findall(r"[a-z0-9]+", value))
    return bool(
        re.search(
            r"\b(events?|finance|financials?|fundamentals?|earnings|announcements?|filings?|dividends?"
            r"|balance ?sheets?|cash ?flows?|income statements?|report date|ann date)\b",
            words,
        )
    ) or any(
        word in value
        for word in ("财务", "财报", "公告", "事件", "分红", "资产负债表", "利润表", "现金流量表")
    )


def _state(counts):
    if len(counts) == 1:
        return next(iter(counts))
    return "mixed" if counts else "not_listed"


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


def _day_result(package, rows, declaration, fallback):
    status = package["status"] if package else None
    task_state = ((package or {}).get("task") or {}).get("status")
    downloading = status == "downloading" or (status == "no_peers" and task_state in WORK_STATES)
    transfer = "revision" if status == "revision" else "downloading" if downloading else None
    if rows == 0 or (rows is None and declaration in ("empty", "non_session")):
        state = "non_session" if declaration == "non_session" else "empty"
        replacement = package and (status == "revision" or package.get("version_status") == "new_version")
        return state, 0, "covered", status, (transfer if replacement else None) or "no_increment"
    if rows is not None:
        if status == "local":
            return "observed", rows, "covered", status, "ready"
        return "listed", rows, "covered", status, transfer or "not_downloaded"
    state = declaration or fallback
    source = state if state in ("unpublished", "not_provided") else "unknown"
    return state, None, source, None, "unknown"


def _revision_periods(package, cutoff):
    yield package["period"][:4]
    if package.get("daily_rows"):
        yield from {day[:7].replace("-", "") for day in package["daily_rows"] if day <= cutoff}
    else:
        first, last = package["start_date"], min(package["end_date"], cutoff)
        yield from (f"{first[:4]}{month:02}" for month in range(int(first[5:7]), int(last[5:7]) + 1))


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
    provided = index.get("provided_range")
    latest_package = max((p["end_date"] for p in packages), default=None)
    declaration_dates = list(states) + (list(provided.values()) if provided else [])
    earliest = min([p["start_date"] for p in packages] + declaration_dates, default=None)
    latest = max([p["end_date"] for p in packages] + declaration_dates, default=None)
    declared_periods = {day[:length].replace("-", "") for day in states for length in (4, 7)}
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
    records = RecordCounts(packages, first, last, cutoff)
    coarse = [p for p in annual if p["period_kind"] != "day"]
    day_paths = {p["period"]: p["path"] for p in annual if p["period_kind"] == "day"}

    def bucket(period, start, end):
        end = min(end, cutoff)
        tally = counts.get(period, {})
        state = _state(tally)
        outside = provided and (end < provided["start_date"] or start > provided["end_date"])
        if outside:
            state = "not_provided"
        elif not tally:
            if period in declared_periods:
                state = "declared"
            elif len(period) > 4 and any(
                len(p["period"]) < len(period) and p["start_date"] <= end and p["end_date"] >= start
                for p in coarse
            ):
                state = "bundled"
            elif provided:
                state = "unpublished"
            elif earliest and (end < earliest or start > latest):
                state = "outside_range"
        if len(period) == 8:
            package, rows = (None, None) if outside else records.days.get(start, (None, None))
            declaration = "not_provided" if outside else states.get(start)
            state, rows, source, status, calendar_status = _day_result(package, rows, declaration, state)
            row = {
                "period": period, "counts": dict(tally), "state": state, "rows": rows,
                "source_status": source, "package_status": status, "calendar_status": calendar_status,
            }
            if calendar_status == "revision":
                row["path"] = package["path"]
            return row
        rows = None if outside else records.total(period)
        if not outside and rows in (None, 0) and (states or rows == 0):
            if all(
                records.days[d][1] == 0 if d in records.days else states.get(d) in ("empty", "non_session")
                for d in dates(start, end)
            ):
                state, rows = "empty", 0
        row = {"period": period, "counts": dict(tally), "state": state, "rows": rows}
        if period in kinds:
            row["kinds"] = dict(kinds[period])
        revision_paths = revisions.get(period)
        if not outside and revision_paths:
            row["revision_paths"] = revision_paths
        return row

    years = [bucket(f"{n:04}", f"{n:04}-01-01", f"{n:04}-12-31") for n in range(first, last + 1)]
    months = [
        bucket(f"{year}{m:02}", f"{year}-{m:02}-01", f"{year}-{m:02}-{monthrange(focus, m)[1]:02}")
        for m in range(1, last_month + 1)
    ]
    days = []
    last_day = (
        today.day if (focus, focus_month) == (today.year, today.month) else monthrange(focus, focus_month)[1]
    )
    for n in range(1, last_day + 1):
        day = date(focus, focus_month, n).isoformat()
        period = prefix + f"{n:02}"
        row = bucket(period, day, day)
        if period in day_paths:
            row.setdefault("path", day_paths[period])
        days.append(row)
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
