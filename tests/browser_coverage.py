"""Chromium acceptance of package calendars using isolated synthetic data."""

import argparse
from calendar import monthrange
from datetime import date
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


def prepare_periods(root):
    config = loopback_config(root / "SYNTHETIC-periods")
    store = Store(config.root)
    schema = market_schema(
        days=["2024-05-14", "2026-02-03", "2026-02-05", "2026-11-16", "2026-11-18", "2026-11-19"],
    )
    store.register(schema)
    publisher = Publisher(store)
    publisher.publish(schema.id, "1d", market_frame(days=["2024-05-14", "2026-11-18"]))
    publisher.publish(
        schema.id, "1d", market_frame(days=["2026-02-03", "2026-02-05"]), granularity="year", period="2026",
    )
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
        package("2024-05-19", "2024-05-19", 1200),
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
    return Client(config.root)


def check_mouse_leave(page):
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
    expect(details).to_be_hidden()
    expect(trigger).to_be_focused()
    trigger.press("Enter")
    previous.hover()
    page.mouse.move(2, 2, steps=10)
    expect(details).to_be_visible()
    page.keyboard.press("Escape")
    expect(details).to_be_hidden()
    expect(trigger).to_be_focused()


def check_mouse_leave_after_month_refresh(page):
    page.set_viewport_size({"width": 1440, "height": 1100})
    trigger = page.locator('#coverage-matrix [data-coverage-row="cn/stock/base/1d"] [data-coverage-level="month"]')
    trigger.click()
    details = page.locator("#coverage-details")
    month = details.locator('[data-coverage-month="202611"]')
    expect(month).to_have_attribute("aria-pressed", "true")
    status = details.locator("#coverage-status")
    expect(status).to_be_hidden()
    # Hold the real response so the pointer enters before the loading notice disappears.
    held = []
    page.route("**/api/console/coverage?**", lambda route: held.append(route), times=1)
    month.click()
    expect(status).to_be_visible()
    before = details.bounding_box()
    x, y = before["x"] + 22, before["y"] + 4
    page.mouse.move(x, y)
    held[0].continue_()
    expect(status).to_be_hidden()
    after = details.bounding_box()
    assert y < after["y"], "Hiding the loading notice should recenter the dialog past the pointer."
    page.mouse.move(x, after["y"] - 25)
    expect(details).to_be_hidden()
    expect(trigger).to_be_focused()


def check_touch(page):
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
    details.get_by_role("button", name="关闭", exact=True).tap()
    expect(details).to_be_hidden()


def check_calendar_stages(details, *, touch=False):
    stages = details.locator("section[data-coverage-stage]")
    expect(stages).to_have_count(3)
    assert stages.evaluate_all("items => items.map(item => item.dataset.coverageStage)") == ["year", "month", "day"]
    for kind, title in (("year", "年"), ("month", "月"), ("day", "日")):
        heading = stages.locator(f"#coverage-{kind}-heading")
        expect(heading).to_have_text(title)
        assert heading.evaluate("""heading => {
            const stage = heading.closest('section'), bounds = stage.getBoundingClientRect();
            const first = stage.querySelector('button').getBoundingClientRect();
            const next = stage.nextElementSibling;
            return first.top >= heading.getBoundingClientRect().bottom - 1
                && (!next || next.getBoundingClientRect().top >= bounds.bottom - 1);
        }""")
    year, month, day = (stages.nth(index) for index in range(3))

    def select(button):
        if touch:
            button.tap()
        else:
            button.click()
        expect(button).to_have_attribute("aria-pressed", "true")

    for yyyy in ("2024", "2026"):
        year_button = year.locator(f'[data-coverage-year="{yyyy}"]')
        select(year_button)
        expect(year.locator("#coverage-selected-year")).to_contain_text(f"{yyyy} 年")
        expect(month.locator("#coverage-month-context")).to_have_text(f"{yyyy} 年")
        months = month.locator("[data-coverage-month]")
        assert months.evaluate_all("items => items.map(item => item.dataset.coverageMonth)") == [
            f"{yyyy}{n:02}" for n in range(1, 13)
        ]
        active_month = month.locator('[data-coverage-month][aria-pressed="true"]').get_attribute("data-coverage-month")
        assert active_month.startswith(yyyy)
        for index, mm in enumerate((active_month[4:], "02")):
            if index:
                select(month.locator(f'[data-coverage-month="{yyyy}{mm}"]'))
            expect(day.locator("#coverage-day-context")).to_have_text(f"{yyyy} 年 {mm} 月")
            expect(year_button).to_have_attribute("aria-pressed", "true")
            expect(month.locator("#coverage-month-context")).to_have_text(f"{yyyy} 年")
            dates = day.locator("[data-coverage-day]")
            assert dates.evaluate_all("items => items.map(item => item.dataset.coverageDay)") == [
                f"{yyyy}{mm}{n:02}" for n in range(1, monthrange(int(yyyy), int(mm))[1] + 1)
            ]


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

    def close_details(trigger, *, escape=False):
        if escape:
            page.keyboard.press("Escape")
        else:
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

    expect(matrix.locator("tr[data-coverage-row]")).to_have_count(4)
    expect(matrix.get_by_role("columnheader")).to_have_text(["数据集", "年（往年）", "月（本年）", "日（本月）"])
    expect(matrix.locator("[data-coverage-year]")).to_have_count(0)
    expect(page.locator("#coverage-year-pages")).to_have_count(0)
    expect(details_panel).to_have_count(1)
    expect(details_panel).to_be_hidden()
    expect(page.locator("#coverage-scope")).to_have_count(0)
    expect(page.locator("#coverage-mode")).to_have_count(0)
    expect_progress(declared, "—", "—", "—")
    scope_button(declared).click()
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "true")
    expect(tile("month", "202606")).to_have_attribute("aria-pressed", "true")
    for period, text in (("20260604", "确认无数据"), ("20260605", "未发布"), ("20260606", "不提供")):
        expect(tile("day", period)).to_contain_text(text)
    expect(tile("day", "20260603")).to_contain_text("尚未发布")
    expect(tile("day", "20260611")).to_contain_text("不提供")
    close_details(scope_button(declared))
    scope_button(market).click()
    check_calendar_stages(details_panel)
    close_details(scope_button(market))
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
    first.fill("2030")
    last.fill("2026")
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
    expect(coverage.get_by_role("heading", name="年", exact=True)).to_be_visible()
    expect(coverage.locator("button[data-coverage-year]")).to_have_count(2)
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "true")
    expect(tile("year", "2026")).to_contain_text("2/3")
    expect(tile("year", "2026").locator(".coverage-mark.is-local")).to_have_count(2)
    expect(tile("year", "2026").locator(".coverage-mark.is-missing")).to_have_count(1)
    expect(tile("year", "2025").locator(".coverage-mark")).to_have_count(0)
    expect(tile("year", "2025")).to_contain_text("未收录")
    tile("year", "2025").click()
    expect(tile("year", "2025")).to_have_attribute("aria-pressed", "true")
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "false")
    expect(tile("month", "202501")).to_contain_text("未收录")
    tile("year", "2026").click()
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "true")
    expect(page.locator("#coverage-detail-total")).to_contain_text(re.compile(r"2\s*/\s*3"))
    for kind in ("1 年包", "1 月包", "1 日包"):
        expect(page.locator("#coverage-selected-year")).to_contain_text(kind)
    expect(tile("month", "202611")).to_contain_text("1/2")
    expect(tile("month", "202609")).to_contain_text("未收录")
    tile("month", "202611").click()
    expect(tile("day", "20261118")).to_contain_text("1/1")
    expect(tile("day", "20261119")).to_contain_text("未列出当日记录")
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
    expect(page.locator("#coverage-day-detail")).to_contain_text("未列出当日记录")
    expect(page.locator("#package-detail")).to_be_hidden()
    page.screenshot(path=str(root / "mixed-year.png"))
    tile("month", "202602").click()
    expect(tile("month", "202602").locator(".coverage-mark")).to_have_count(0)
    expect(tile("day", "20260203")).to_contain_text("本地有数据")
    expect(tile("day", "20260205")).to_contain_text("本地有数据")
    expect(tile("day", "20260204")).to_contain_text("非交易日")
    close_details(year, escape=True)

    scope_button(events).click()
    expect(page.locator("#coverage-details:modal")).to_be_visible()
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "true")
    expect(page.locator("#coverage-selected-name")).to_contain_text("合成财报事件")
    expect(coverage.locator("section[data-coverage-stage]")).to_have_count(3)
    expect(tile("month", "202611")).to_have_attribute("aria-pressed", "true")
    expect(tile("day", "20261103")).to_contain_text("1/1")
    page.screenshot(path=str(root / "sparse-events.png"))
    tile("day", "20261103").click()
    expect(page.locator("#package-detail")).to_contain_text("2026-11-03")
    page.locator("#close-package").click()
    tile("month", "202603").click()
    expect(tile("day", "20260318")).to_contain_text("1/1")
    tile("year", "2024").click()
    expect(tile("year", "2024")).to_have_attribute("aria-pressed", "true")
    expect(coverage.locator("#coverage-selected-year")).to_contain_text("1 年包")
    tile("year", "2025").click()
    expect(tile("year", "2025")).to_have_attribute("aria-pressed", "true")
    expect(tile("month", "202501")).to_contain_text("未收录")
    close_details(scope_button(events))
    calendar_days = progress(calendar, "day")
    calendar_days.click()
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "true")
    year_bar = tile("year", "2024").get_by_role("progressbar", include_hidden=True)
    expect(year_bar).to_have_attribute("max", "19")
    expect(year_bar).to_have_attribute("value", "18")
    expect(page.locator("#coverage-selected-name")).to_contain_text("合成日历")
    tile("month", "202602").click()
    expect(tile("day", "20260203")).to_contain_text("1/1")
    expect(tile("day", "20260205")).to_contain_text("1/1")
    expect(tile("day", "20260204")).to_contain_text("未收录")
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
    expect(matrix.locator("tr[data-coverage-row]")).to_have_count(4)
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
                check_mouse_leave(page)
                check_mouse_leave_after_month_refresh(page)
                page.set_viewport_size({"width": 1366, "height": 900})
                check_boards(page, root)
                touch_page = browser.new_page(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True)
                touch_page.on("pageerror", lambda exc: errors.append(str(exc)))
                touch_page.goto(addr)
                check_touch(touch_page)
                assert not errors, errors
            finally:
                browser.close()
    finally:
        if client.endpoint():
            client.call("shutdown")


if __name__ == "__main__":
    main()
