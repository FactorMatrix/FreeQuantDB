"""Chromium acceptance of package calendars using isolated synthetic data."""

import argparse
from calendar import monthrange
from datetime import date, timedelta
import hashlib
import json
from pathlib import Path
import re

import pyarrow as pa
import pyarrow.parquet as pq
from playwright.sync_api import expect, sync_playwright

from browser_market import dataset, package
from fqdb.catalog.magnet_manifest import dataset_path, package_path
from fqdb.demo import market_frame, market_schema
from fqdb.publish.publisher import Publisher
from fqdb.service.client import Client
from fqdb.storage.metadata import Store
from fqdb.util import atomic_json
from gateway_helpers import loopback_config


def add_record_count_fixture(root):
    scope = "xx/stock/filings/daily"
    atomic_json(root / "catalog" / dataset_path(scope), dataset("合成事件", ["symbol", "date"], "symbol", "date") | {
        "kind": "event", "provided_range": {"start_date": "2024-02-05", "end_date": "2024-03-02"},
    })
    observations = {"2024-02-06": 2, "2024-02-08": 1, "2024-03-01": 3}
    for period in ("2024", "202402", "20240206"):
        counts = {d: n for d, n in observations.items() if d.replace("-", "").startswith(period)}
        first, last = min(counts), max(counts)
        start, end = date.fromisoformat(first), date.fromisoformat(last)
        daily_rows = {}
        current = start
        while current <= end:
            day = current.isoformat()
            daily_rows[day] = counts.get(day, 0)
            current += timedelta(days=1)
        if period == "2024":
            del daily_rows["2024-02-10"]
            daily_rows["2024-03-02"] = 0
        records = [
            {"symbol": f"TEST{n}", "date": date.fromisoformat(day)}
            for day, count in counts.items() for n in range(count)
        ]
        relative = package_path(scope, period)
        path = root / "data" / relative.removesuffix(".json")
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(records), path)
        descriptor = package(first, last, path.stat().st_size) | {
            "rows": len(records), "instruments": max(counts.values()), "trading_days": len(counts),
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "daily_rows": daily_rows,
        }
        atomic_json(root / "catalog" / relative, descriptor)


def prepare_periods(root):
    config = loopback_config(root / "SYNTHETIC-periods")
    store = Store(config.root)
    schema = market_schema(
        days=["2024-05-14", "2025-01-02", "2026-02-03", "2026-02-05", "2026-09-01",
              "2026-11-16", "2026-11-18", "2026-11-19"],
    )
    store.register(schema)
    publisher = Publisher(store)
    publisher.publish(schema.id, "1d", market_frame(days=["2024-05-14", "2026-11-18"]))
    publisher.publish(
        schema.id, "1d", market_frame(days=["2026-02-03", "2026-02-05"]), granularity="year", period="2026",
    )
    annual_path = config.root / "catalog" / package_path("cn/stock/base/1d", "2026")
    annual = json.loads(annual_path.read_bytes())
    annual["daily_rows"]["2026-02-04"] = 0
    atomic_json(annual_path, annual)
    remote = package("2026-11-16", "2026-11-19", 1200, "magnet:?xt=urn:btih:" + "55" * 20) | {
        "rows": 2, "trading_days": 2,
    }
    atomic_json(config.root / "catalog" / package_path("cn/stock/base/1d", "202611"), remote)

    def add_sparse_scope(scope, label, date_column, periods):
        fields = ["symbol", date_column]
        atomic_json(config.root / "catalog" / dataset_path(scope), dataset(label, fields, *fields))
        for period, days in periods.items():
            relative = package_path(scope, period)
            data = config.root / "data" / relative.removesuffix(".json")
            data.parent.mkdir(parents=True, exist_ok=True)
            table = pa.table({"symbol": ["TEST"] * len(days), date_column: [date.fromisoformat(d) for d in days]})
            pq.write_table(table, data)
            descriptor = package(days[0], days[-1], data.stat().st_size) | {
                "rows": len(days), "trading_days": len(days),
            }
            atomic_json(config.root / "catalog" / relative, descriptor)

    add_sparse_scope(
        "xx/stock/finance/events", "合成财报事件", "announced",
        {"2024": ["2024-04-15", "2024-10-21"], "20260318": ["2026-03-18"], "20261103": ["2026-11-03"]},
    )
    add_sparse_scope(
        "xx/market/calendar/daily", "合成日历", "date",
        {f"202405{n:02}": [f"2024-05-{n:02}"] for n in range(1, 19)}
        | {"20260203": ["2026-02-03"], "20260205": ["2026-02-05"]},
    )
    atomic_json(
        config.root / "catalog" / package_path("xx/market/calendar/daily", "20240519"),
        package("2024-05-19", "2024-05-19", 1200, "magnet:?xt=urn:btih:" + "66" * 20),
    )
    declared = "xx/stock/notices/daily"
    atomic_json(
        config.root / "catalog" / dataset_path(declared),
        dataset("合成披露日历", ["symbol", "date"], "symbol", "date") | {
            "provided_range": {"start_date": "2026-06-01", "end_date": "2026-06-10"},
            "kind": "event", "period_states": {
                "2026-06-04": "empty", "2026-06-05": "unpublished", "2026-06-06": "not_provided",
            },
        },
    )
    add_record_count_fixture(config.root)
    return Client(config.root)


def expect_day(tile, status, rows=None):
    labels = {"ready": "就绪", "downloading": "下载中", "no_increment": "无增量",
              "unknown": "未知", "not_downloaded": "未下载"}
    expect(tile).to_have_attribute("data-calendar-status", status)
    expect(tile.locator(".coverage-period-state")).to_have_text(labels[status])
    records = tile.locator(".coverage-period-records")
    if rows is None:
        expect(records).to_have_count(0)
    else:
        expect(records).to_have_text(f"{rows} 条")


def check_calendar_colors(details, ready, empty):
    def background(element):
        return element.evaluate("""el => {
            const ctx = document.createElement('canvas').getContext('2d');
            ctx.fillStyle = getComputedStyle(el).backgroundColor;
            ctx.fillRect(0, 0, 1, 1);
            return Array.from(ctx.getImageData(0, 0, 1, 1).data);
        }""")

    for theme in ("light", "dark"):
        details.page.emulate_media(color_scheme=theme)
        dark, pale = background(ready), background(empty)
        assert dark == background(details.locator(".coverage-key .is-local"))
        assert pale == background(details.locator(".coverage-key .is-no-data"))
        for red, green, blue, alpha in (dark, pale):
            assert green > max(red, blue) and alpha == 255, (theme, dark, pale)
        assert pale[1] - dark[1] >= 64, (theme, dark, pale)
    details.page.emulate_media(color_scheme=None)


def check_downloading_day(page, client):
    scope = "xx/market/calendar/daily"
    page.locator(f'#coverage-matrix [data-coverage-select="{scope}"]').click()
    details = page.locator("#coverage-details:modal")
    details.locator('[data-coverage-year="2024"]').click()
    month = details.locator('[data-coverage-month="202405"]')
    month.click()
    day = details.locator('[data-coverage-day="20240519"]')
    expect_day(day, "not_downloaded", 1)
    # The isolated gateway only listens on loopback and peer discovery is disabled.
    client.call("download_package", {"catalog_path": package_path(scope, "20240519")})
    month.click()
    expect_day(day, "downloading", 1)
    details.get_by_role("button", name="关闭", exact=True).click()


def check_explicit_close(page):
    page.set_viewport_size({"width": 2000, "height": 900})
    trigger = page.locator('#coverage-matrix [data-coverage-select="cn/stock/base/1d"]')
    details = page.locator("dialog#coverage-details")
    trigger.scroll_into_view_if_needed()
    button = trigger.bounding_box()
    x, y = button["x"] + 3, button["y"] + button["height"] / 2
    page.mouse.click(x, y)
    previous = details.locator('[data-coverage-year="2025"]')
    expect(previous).to_be_visible()
    box = details.bounding_box()
    assert x < box["x"], "This case needs an opening click outside the dialog."
    page.mouse.move(box["x"] - 5, y, steps=8)
    expect(details).to_be_visible()
    previous.hover()
    previous.click()
    expect(previous).to_have_attribute("aria-pressed", "true")
    details.locator("#coverage-year-heading").hover()
    page.mouse.move(2, 2, steps=10)
    expect(details).to_be_visible()
    page.mouse.click(2, 2)
    expect(details).to_be_visible()
    page.keyboard.press("Escape")
    expect(details).to_be_visible()
    close = details.get_by_role("button", name="关闭", exact=True)
    close.click()
    expect(details).to_be_hidden()
    expect(trigger).to_be_focused()
    trigger.press("Enter")
    previous.hover()
    page.mouse.move(2, 2, steps=10)
    expect(details).to_be_visible()
    page.keyboard.press("Escape")
    expect(details).to_be_visible()
    close.press("Enter")
    expect(details).to_be_hidden()
    expect(trigger).to_be_focused()


def check_dialog_size(page, *, touch=False, short=False):
    def activate(button):
        if touch:
            button.tap()
        else:
            button.click()

    trigger = page.locator('#coverage-matrix [data-coverage-row="cn/stock/base/1d"] [data-coverage-level="month"]')
    details = page.locator("#coverage-details")
    status = details.locator("#coverage-status")
    held = []
    page.route("**/api/console/coverage?**", lambda route: held.append(route), times=1)
    activate(trigger)
    expect(status).to_be_visible()
    initial = details.bounding_box()

    def check_bounds():
        box = details.bounding_box()
        assert box and all(abs(box[key] - initial[key]) < 1 for key in initial), (initial, box)

    held.pop().continue_()
    expect(status).to_be_hidden()
    check_bounds()

    month = details.locator('[data-coverage-month="202611"]')
    page.route("**/api/console/coverage?**", lambda route: held.append(route), times=1)
    activate(month)
    expect(status).to_be_visible()
    check_bounds()
    if not touch:
        page.mouse.move(initial["x"] + 22, initial["y"] + 4)
    held.pop().continue_()
    expect(month).to_have_attribute("aria-pressed", "true")
    expect(status).to_be_hidden()
    if not touch:
        page.mouse.move(2, 2)
    check_bounds()

    for level, period in (("year", "2024"), ("month", "202402"), ("day", "20240210")):
        button = details.locator(f'[data-coverage-{level}="{period}"]')
        activate(button)
        expect(button).to_have_attribute("aria-pressed", "true")
        expect(status).to_be_hidden()
        check_bounds()
    expect(details.locator("#coverage-day-detail")).to_contain_text("2024-02-10")
    close = details.get_by_role("button", name="关闭", exact=True)
    if short:
        body = details.locator(".coverage-details-body")
        assert body.evaluate("el => { el.scrollTop = el.scrollHeight; return el.scrollTop > 0; }")
        expect(close).to_be_in_viewport(ratio=1)
        check_bounds()
    activate(close)
    expect(details).to_be_hidden()
    expect(trigger).to_be_focused()


def check_touch(page, root):
    check_record_counts(page, root, touch=True)
    trigger = page.locator('#coverage-matrix [data-coverage-select="cn/stock/base/1d"]')
    trigger.tap()
    details = page.locator("dialog#coverage-details")
    check_calendar_stages(details, touch=True)
    previous = details.locator('[data-coverage-year="2025"]')
    previous.tap()
    expect(previous).to_have_attribute("aria-pressed", "true")
    heading = details.locator("#coverage-selected-name").bounding_box()
    x, y = heading["x"] + 8, heading["y"] + heading["height"] / 2
    session = page.context.new_cdp_session(page)
    try:
        for event, points in (
            ("touchStart", [{"x": x, "y": y}]), ("touchMove", [{"x": 1, "y": y}]), ("touchEnd", []),
        ):
            session.send("Input.dispatchTouchEvent", {"type": event, "touchPoints": points})
    finally:
        session.detach()
    expect(details).to_be_visible()
    page.touchscreen.tap(2, 2)
    expect(details).to_be_visible()
    details.get_by_role("button", name="关闭", exact=True).tap()
    expect(details).to_be_hidden()
    expect(trigger).to_be_focused()


def check_record_counts(page, root, *, touch=False):
    trigger = page.locator('#coverage-matrix [data-coverage-select="xx/stock/filings/daily"]')

    def activate(button):
        if touch:
            button.tap()
        else:
            button.click()

    activate(trigger)
    details = page.locator("#coverage-details:modal")
    expect(details.locator(".coverage-key")).to_have_text(["就绪", "下载中", "无增量", "未知", "未下载"])

    def tile(kind, period):
        return details.locator(f'button[data-coverage-{kind}="{period}"]')

    # February and its first day exist as separate copies of records already in the annual file.
    activate(tile("year", "2024"))
    expect(tile("year", "2024").locator(".coverage-period-records")).to_have_text("6 条")
    for month in ("202402", "202403"):
        expect(tile("month", month).locator(".coverage-period-records")).to_have_text("3 条")
    expect(tile("month", "202403")).to_contain_text("归档内")
    activate(tile("month", "202403"))
    catalog_zero = tile("day", "20240302")
    expect_day(catalog_zero, "no_increment", 0)
    activate(tile("month", "202402"))
    expect_day(tile("day", "20240206"), "ready", 2)
    expect(tile("day", "20240206")).to_have_attribute("data-source-status", "covered")
    expect_day(tile("day", "20240208"), "ready", 1)
    empty = tile("day", "20240207")
    expect_day(empty, "no_increment", 0)
    expect(empty).to_have_attribute("data-source-status", "covered")
    check_calendar_colors(details, tile("day", "20240206"), empty)
    expect_day(tile("day", "20240210"), "unknown")
    outside = tile("day", "20240204")
    expect_day(outside, "unknown")
    expect(outside).to_have_attribute("data-source-status", "not_provided")
    expect(outside).not_to_contain_text("0 条")
    unpublished = tile("day", "20240205")
    expect_day(unpublished, "unknown")
    expect(unpublished).to_have_attribute("data-source-status", "unpublished")
    expect(unpublished).not_to_contain_text("0 条")
    assert details.evaluate("dialog => dialog.scrollWidth <= dialog.clientWidth")
    empty.scroll_into_view_if_needed()
    page.screenshot(path=str(root / ("touch-record-counts.png" if touch else "desktop-record-counts.png")))
    activate(details.get_by_role("button", name="关闭", exact=True))
    expect(details).to_be_hidden()


def check_calendar_stages(details, *, touch=False):
    stages = details.locator("section[data-coverage-stage]")
    expect(stages).to_have_count(3)
    assert stages.evaluate_all("items => items.map(item => item.dataset.coverageStage)") == ["year", "month", "day"]
    geometry = stages.evaluate_all("""stages => stages.map(stage => {
        const rect = stage.getBoundingClientRect();
        return {top: rect.top, bottom: rect.bottom};
    })""")
    assert all(a["bottom"] <= b["top"] + 1 for a, b in zip(geometry, geometry[1:]))
    if touch:
        assert details.page.evaluate("document.documentElement.scrollWidth <= innerWidth + 1")
    for kind, title in (("year", "年"), ("month", "月"), ("day", "日")):
        heading = stages.locator(f"#coverage-{kind}-heading")
        expect(heading).to_have_text(re.compile(f"^{title}(（.+）)?$"))
        assert heading.evaluate("""heading => {
            const first = heading.closest('section').querySelector('button').getBoundingClientRect();
            return first.top >= heading.getBoundingClientRect().bottom - 1;
        }""")
    year, month, day = (stages.nth(index) for index in range(3))
    for stage in (year, month):
        bounds = stage.locator("button").evaluate_all("""buttons => buttons.map(button => {
            const r = button.getBoundingClientRect(); return [r.top, r.left, r.right];
        })""")
        assert all(abs(b[0] - bounds[0][0]) < 2 for b in bounds)
        assert all(a[2] <= b[1] + 1 for a, b in zip(bounds, bounds[1:]))
    weekdays = day.locator(".coverage-weekday")
    assert [label.strip().removeprefix("星期").removeprefix("周") for label in weekdays.all_text_contents()] in (
        list("一二三四五六日"), list("一二三四五六天"),
    )
    assert all(header.is_visible() for header in weekdays.all())
    today = date.today()
    visible_years = year.locator("button[data-coverage-year]").evaluate_all(
        "buttons => buttons.map(b => Number(b.dataset.coverageYear))"
    )
    assert visible_years == sorted(visible_years) and visible_years[-1] <= today.year

    def select(button):
        if touch:
            button.tap()
        else:
            button.click()
        expect(button).to_have_attribute("aria-pressed", "true")

    for yyyy in dict.fromkeys(("2024", "2026", str(today.year))):
        year_button = year.locator(f'[data-coverage-year="{yyyy}"]')
        select(year_button)
        expect(year.locator("#coverage-selected-year")).to_contain_text(f"{yyyy} 年")
        expect(month.locator("#coverage-month-context")).to_contain_text(f"{yyyy} 年")
        months = month.locator("[data-coverage-month]")
        last_month = today.month if int(yyyy) == today.year else 12
        assert months.evaluate_all("items => items.map(item => item.dataset.coverageMonth)") == [
            f"{yyyy}{n:02}" for n in range(1, last_month + 1)
        ]
        active_month = month.locator('[data-coverage-month][aria-pressed="true"]').get_attribute("data-coverage-month")
        assert active_month.startswith(yyyy)
        for index, mm in enumerate(dict.fromkeys((active_month[4:], f"{last_month:02}", f"{min(2, last_month):02}"))):
            if index:
                select(month.locator(f'[data-coverage-month="{yyyy}{mm}"]'))
            expect(day.locator("#coverage-day-context")).to_have_text(f"{yyyy} 年 {int(mm)} 月")
            expect(year_button).to_have_attribute("aria-pressed", "true")
            expect(month.locator("#coverage-month-context")).to_have_text(f"{yyyy} 年 {int(mm)} 月")
            dates = day.locator("[data-coverage-day]")
            cutoff = today.day if (int(yyyy), int(mm)) == (today.year, today.month) else monthrange(int(yyyy), int(mm))[1]
            assert dates.evaluate_all("items => items.map(item => item.dataset.coverageDay)") == [
                f"{yyyy}{mm}{n:02}" for n in range(1, cutoff + 1)
            ]
            # The first of the month must line up with the correct weekday in the seven-column grid.
            first_day = dates.first.bounding_box()
            weekday = weekdays.nth(date(int(yyyy), int(mm), 1).weekday()).bounding_box()
            assert abs(first_day["x"] - weekday["x"]) < 2
            if cutoff > 7:
                second_week = dates.nth(7).bounding_box()
                assert abs(second_week["x"] - first_day["x"]) < 2 and second_week["y"] > first_day["y"]


def check_boards(page, root):
    matrix = page.locator("#coverage-matrix")
    details_panel = page.locator("dialog#coverage-details")
    coverage = details_panel.locator("#coverage-view")
    dialog = page.locator("#coverage-settings-dialog")
    first = dialog.locator("#coverage-first-year")
    last = dialog.locator("#coverage-last-year")
    save = dialog.get_by_role("button", name="保存显示范围")
    cancel = dialog.locator("#coverage-close-settings")
    market = "cn/stock/base/1d"
    events = "xx/stock/finance/events"
    calendar = "xx/market/calendar/daily"
    declared = "xx/stock/notices/daily"
    archived_market = "1/1" if date.today().year > 2026 else "—"

    def row(scope):
        return matrix.locator(f'tr[data-coverage-row="{scope}"]')

    def progress(scope, level):
        return row(scope).locator(f'button[data-coverage-level="{level}"]')

    def expect_progress(scope, year, month, day):
        for level, value in (("year", year), ("month", month), ("day", day)):
            button = progress(scope, level)
            expect(button.locator(".coverage-progress-count")).to_have_text(value)
            bar = button.locator("progress")
            expect(bar).to_be_visible()
            if value != "—":
                ready, total = value.split("/")
                expect(bar).to_have_attribute("value", ready)
                expect(bar).to_have_attribute("max", total)

    def expect_periods(scope, level, *periods):
        dates = progress(scope, level).locator(".coverage-progress-range time")
        expect(dates).to_have_count(len(periods))
        for index, period in enumerate(periods):
            date_label = dates.nth(index)
            expect(date_label).to_be_visible()
            expect(date_label).to_have_text(period)
            expect(date_label).to_have_attribute("datetime", period)

    def scope_button(scope):
        return row(scope).locator(f'button[data-coverage-select="{scope}"]')

    def close_details(trigger):
        details_panel.get_by_role("button", name="关闭", exact=True).click()
        expect(details_panel).to_be_hidden()
        expect(trigger).to_be_focused()

    def open_settings(scope):
        header = row(scope).get_by_role("rowheader")
        name = header.locator("[data-coverage-select] strong").inner_text()
        header.locator(f'button[data-coverage-settings="{scope}"]').click()
        expect(page.get_by_role("dialog", name="显示范围")).to_be_visible()
        expect(dialog.locator("#coverage-settings-scope")).to_contain_text(name)

    def tile(kind, period):
        return coverage.locator(f'button[data-coverage-{kind}="{period}"]')

    expect(matrix.locator("tr[data-coverage-row]")).to_have_count(5)
    expect(matrix.get_by_role("columnheader")).to_have_text(["数据集", "年（往年）", "月（本年）", "日（本月）"])
    expect(matrix.locator("[data-coverage-year]")).to_have_count(0)
    expect(page.locator("#coverage-year-pages")).to_have_count(0)
    expect(details_panel).to_have_count(1)
    expect(details_panel).to_be_hidden()
    expect(page.locator("#coverage-scope")).to_have_count(0)
    expect(page.locator("#coverage-mode")).to_have_count(0)
    expect_progress(declared, "—", "—", "—")
    scope_button(declared).click()
    tile("year", "2026").click()
    tile("month", "202606").click()
    expect(tile("month", "202606")).to_have_attribute("aria-pressed", "true")
    expect_day(tile("day", "20260604"), "no_increment", 0)
    for period, source in (("20260603", "unpublished"), ("20260605", "unpublished"),
                           ("20260606", "not_provided"), ("20260611", "not_provided")):
        expect_day(tile("day", period), "unknown")
        expect(tile("day", period)).to_have_attribute("data-source-status", source)
    close_details(scope_button(declared))
    scope_button(market).click()
    check_calendar_stages(details_panel)
    close_details(scope_button(market))
    check_record_counts(page, root)
    for scope in (market, events, calendar):
        expect(row(scope)).to_be_visible()
        header = row(scope).get_by_role("rowheader")
        gear = header.locator(f'button[data-coverage-settings="{scope}"]')
        expect(gear).to_be_visible()
        assert gear.evaluate(
            """button => button.getBoundingClientRect().left >=
                button.closest('th').querySelector('[data-coverage-select]').getBoundingClientRect().right - 1"""
        )
        levels = row(scope).locator("button[data-coverage-level]")
        assert levels.evaluate_all("items => items.map(button => button.dataset.coverageLevel)") == [
            "year", "month", "day",
        ]
    year = progress(market, "year")
    expect_progress(market, archived_market, "0/1", "2/2")
    expect_progress(events, "1/1", "—", "2/2")
    expect_progress(calendar, "—", "—", "20/21")
    expect_periods(market, "year", *(["2026"] if archived_market != "—" else []))
    expect_periods(market, "month", "2026-11")
    expect_periods(market, "day", "2024-05-14", "2026-11-18")
    expect_periods(events, "year", "2024")
    expect_periods(events, "month")
    expect_periods(events, "day", "2026-03-18", "2026-11-03")
    expect_periods(calendar, "day", "2024-05-01", "2026-02-05")
    # Different levels on a single row open the latest year contributing to that level.
    for level, focus in (("year", "2024"), ("month", "2026"), ("day", "2026")):
        button = progress(events, level)
        button.click()
        expect(tile("year", focus)).to_have_attribute("aria-pressed", "true")
        close_details(button)
    page.screenshot(path=str(root / "matrix-all-scopes.png"), full_page=True)
    open_settings(market)
    expect(details_panel).to_be_hidden()
    first.fill("2026")
    last.fill("2025")
    with page.expect_response("**/api/console/coverage?**") as invalid:
        save.click()
    assert invalid.value.status == 400
    expect(dialog.get_by_role("status")).to_contain_text("年份范围")
    expect(dialog).to_be_visible()
    expect_progress(market, archived_market, "0/1", "2/2")
    page.keyboard.press("Escape")
    expect(dialog).to_be_hidden()
    market_gear = row(market).locator(f'[data-coverage-settings="{market}"]')
    expect(market_gear).to_be_focused()
    expect_progress(market, archived_market, "0/1", "2/2")
    open_settings(market)
    expect(first).to_have_value("")
    expect(last).to_have_value("")
    first.fill("2025")
    last.fill("2026")
    save.click()
    expect(dialog).to_be_hidden()
    expect(market_gear).to_be_focused()
    expect(details_panel).to_be_hidden()
    expect_progress(market, archived_market, "0/1", "1/1")
    expect_progress(events, "1/1", "—", "2/2")
    expect_periods(market, "day", "2026-11-18")
    expect_periods(events, "day", "2026-03-18", "2026-11-03")
    year.click()
    expect(page.locator("#coverage-details:modal")).to_be_visible()
    expect(coverage.locator('[data-coverage-stage="year"] h3')).to_be_visible()
    expect(coverage.locator("button[data-coverage-year]")).to_have_count(2)
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "true")
    expect(tile("year", "2026")).to_contain_text("2/3")
    expect(tile("year", "2026").locator(".coverage-mark.is-local")).to_have_count(2)
    expect(tile("year", "2026").locator(".coverage-mark.is-missing")).to_have_count(1)
    expect(tile("year", "2025").locator(".coverage-mark")).to_have_count(0)
    expect(tile("year", "2025")).to_contain_text("未声明")
    tile("year", "2025").click()
    expect(tile("year", "2025")).to_have_attribute("aria-pressed", "true")
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "false")
    expect(tile("month", "202501")).to_contain_text("未声明")
    tile("year", "2026").click()
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "true")
    expect(page.locator("#coverage-detail-total")).to_contain_text(re.compile(r"2\s*/\s*3"))
    for kind in ("1 年包", "1 月包", "1 日包"):
        expect(tile("year", "2026")).to_have_attribute("aria-label", re.compile(kind))
    expect(tile("month", "202611")).to_contain_text("1/2")
    expect(tile("month", "202611")).to_contain_text("条数未知")
    expect(tile("month", "202609")).to_contain_text("未声明")
    tile("month", "202611").click()
    expect(tile("day", "20261118")).to_have_attribute("data-package-status", "local")
    unknown = tile("day", "20261119")
    expect_day(unknown, "unknown")
    tile("day", "20261118").click()
    package_detail = page.locator("#package-detail")
    expect(package_detail).to_contain_text("2026-11-18")
    drawer = package_detail.bounding_box()
    outer = details_panel.bounding_box()
    x = drawer["x"] + drawer["width"] - 4
    assert x > outer["x"] + outer["width"]
    page.mouse.move(x, drawer["y"] + 10, steps=10)
    expect(details_panel).to_be_visible()
    page.keyboard.press("Escape")
    expect(package_detail).to_be_hidden()
    expect(page.locator("#coverage-details:modal")).to_be_visible()
    tile("day", "20261119").click()
    expect(page.locator("#coverage-day-detail")).to_contain_text("未知")
    expect(page.locator("#package-detail")).to_be_hidden()
    page.screenshot(path=str(root / "mixed-year.png"))
    tile("month", "202602").click()
    expect(tile("month", "202602").locator(".coverage-mark")).to_have_count(0)
    for period in ("20260203", "20260205"):
        expect(tile("day", period)).to_have_attribute("data-source-status", "covered")
        expect(tile("day", period)).to_have_attribute("aria-label", re.compile("本地有数据|就绪"))
    expect_day(tile("day", "20260204"), "no_increment", 0)
    close_details(year)

    scope_button(events).click()
    expect(page.locator("#coverage-details:modal")).to_be_visible()
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "true")
    expect(page.locator("#coverage-selected-name")).to_contain_text("合成财报事件")
    expect(coverage.locator("section[data-coverage-stage]")).to_have_count(3)
    tile("month", "202611").click()
    expect(tile("month", "202611")).to_have_attribute("aria-pressed", "true")
    expect(tile("day", "20261103")).to_have_attribute("data-package-status", "local")
    page.screenshot(path=str(root / "sparse-events.png"))
    tile("day", "20261103").click()
    expect(page.locator("#package-detail")).to_contain_text("2026-11-03")
    page.locator("#close-package").click()
    tile("month", "202603").click()
    expect(tile("day", "20260318")).to_have_attribute("data-package-status", "local")
    tile("year", "2024").click()
    expect(tile("year", "2024")).to_have_attribute("aria-pressed", "true")
    expect(tile("year", "2024")).to_have_attribute("aria-label", re.compile("1 年包"))
    tile("month", "202404").click()
    expect_day(tile("day", "20240415"), "unknown")
    tile("year", "2025").click()
    expect(tile("year", "2025")).to_have_attribute("aria-pressed", "true")
    expect(tile("month", "202501")).to_contain_text("未声明")
    close_details(scope_button(events))
    calendar_days = progress(calendar, "day")
    calendar_days.click()
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "true")
    year_bar = tile("year", "2024").get_by_role("progressbar", include_hidden=True)
    expect(year_bar).to_have_attribute("max", "19")
    expect(year_bar).to_have_attribute("value", "18")
    expect(page.locator("#coverage-selected-name")).to_contain_text("合成日历")
    tile("month", "202602").click()
    expect(tile("day", "20260203")).to_have_attribute("data-package-status", "local")
    expect(tile("day", "20260205")).to_have_attribute("data-package-status", "local")
    expect(tile("day", "20260204")).to_have_attribute("aria-label", re.compile("数据源未声明"))
    expect(tile("day", "20260204")).to_have_attribute("data-source-status", "unknown")
    close_details(calendar_days)
    open_settings(events)
    expect(first).to_have_value("")
    expect(last).to_have_value("")
    first.fill("2024")
    last.fill("2024")
    save.click()
    expect(dialog).to_be_hidden()
    expect_progress(events, "1/1", "—", "—")
    expect_progress(market, archived_market, "0/1", "1/1")
    expect_periods(events, "year", "2024")
    expect_periods(events, "day")
    expect(details_panel).to_be_hidden()
    page.set_viewport_size({"width": 390, "height": 844})
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    assert row(calendar).locator("[data-coverage-level]").evaluate_all("""buttons =>
        buttons.every(button => button.getBoundingClientRect().left >= 0
            && button.getBoundingClientRect().right <= innerWidth)""")
    assert row(calendar).locator(".coverage-progress-range time").evaluate_all("""dates => dates.every(date => {
        const cell = date.closest('button').getBoundingClientRect(), text = date.getBoundingClientRect();
        return text.left >= cell.left - 1 && text.right <= cell.right + 1;
    })""")
    page.screenshot(path=str(root / "coverage-matrix-mobile.png"), full_page=True)
    page.reload()
    expect(details_panel).to_be_hidden()
    open_settings(events)
    expect(first).to_have_value("2024")
    expect(last).to_have_value("2024")
    expect(details_panel).to_be_hidden()
    assert dialog.evaluate("element => element.scrollWidth <= element.clientWidth")
    page.screenshot(path=str(root / "scope-settings-mobile.png"))
    cancel.click()
    scope_button(events).click()
    expect(coverage.locator("#coverage-selected-year")).to_contain_text("2024")
    expect(coverage.locator("button[data-coverage-year]")).to_have_count(1)
    assert details_panel.evaluate("element => element.scrollWidth <= element.clientWidth")
    page.screenshot(path=str(root / "sparse-events-mobile.png"))
    close_details(scope_button(events))
    expect(matrix.locator("tr[data-coverage-row]")).to_have_count(5)
    open_settings(market)
    expect(first).to_have_value("2025")
    expect(last).to_have_value("2026")
    expect_progress(market, archived_market, "0/1", "1/1")
    dialog.locator("#coverage-reset").click()
    expect(dialog).to_be_hidden()
    expect_progress(market, archived_market, "0/1", "2/2")
    expect_periods(market, "day", "2024-05-14", "2026-11-18")
    scope_button(market).click()
    expect(page.locator("#coverage-detail-total")).to_contain_text(re.compile(r"3\s*/\s*4"))
    close_details(scope_button(market))
    open_settings(market)
    expect(first).to_have_value("")
    expect(last).to_have_value("")
    cancel.click()
    open_settings(events)
    expect(first).to_have_value("2024")
    expect(last).to_have_value("2024")
    first.fill("1925")
    save.click()
    expect(dialog).to_be_hidden()
    expect_progress(events, "1/1", "—", "—")
    expect_periods(events, "year", "2024")
    progress(events, "year").click()
    expect(coverage.locator("button[data-coverage-year]")).to_have_count(100)
    tile("year", "1925").click()
    expect(tile("year", "1925")).to_have_attribute("aria-pressed", "true")
    expect(coverage.locator("#coverage-selected-year")).to_contain_text("1925")
    close_details(progress(events, "year"))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", required=True, type=Path)
    root = parser.parse_args().data_dir.resolve()
    root.mkdir(parents=True, exist_ok=True)
    if any(root.iterdir()):
        raise SystemExit("Choose an empty synthetic test directory.")
    client = prepare_periods(root)
    try:
        session = client.call("gateway_open")
        addr = client.endpoint()["url"] + "/?session=" + session["session_id"]
        with sync_playwright() as pw:
            browser = pw.chromium.launch()
            page = browser.new_page(viewport={"width": 1366, "height": 900})
            errors = []
            page.on("pageerror", lambda exc: errors.append(str(exc)))
            try:
                page.goto(addr)
                check_explicit_close(page)
                page.set_viewport_size({"width": 1440, "height": 1100})
                check_dialog_size(page)
                page.set_viewport_size({"width": 1366, "height": 900})
                check_boards(page, root)
                touch_page = browser.new_page(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True)
                touch_page.on("pageerror", lambda exc: errors.append(str(exc)))
                touch_page.goto(addr)
                check_dialog_size(touch_page, touch=True)
                check_touch(touch_page, root)
                touch_page.set_viewport_size({"width": 390, "height": 460})
                check_dialog_size(touch_page, touch=True, short=True)
                check_downloading_day(page, client)
                assert not errors, errors
            finally:
                browser.close()
    finally:
        if client.endpoint():
            client.call("shutdown")


if __name__ == "__main__":
    main()
