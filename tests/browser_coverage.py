"""Chromium acceptance of package calendars using isolated synthetic data."""

import argparse
from datetime import date
from pathlib import Path
import re
from urllib.parse import parse_qs, urlsplit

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
    return Client(config.root)


def check_boards(page, root):
    selector = page.locator("#coverage-scope")
    coverage = page.locator("#coverage-view")
    market = "cn/stock/base/1d"
    events = "xx/stock/finance/events"
    calendar = "xx/market/calendar/daily"

    def switch(scope):
        dataset_name, frequency = scope.rsplit("/", 1)

        def matches(response):
            address = urlsplit(response.url)
            args = parse_qs(address.query)
            return (
                address.path == "/api/console/coverage"
                and args.get("dataset") == [dataset_name]
                and args.get("frequency") == [frequency]
            )

        with page.expect_response(matches) as response:
            selector.select_option(scope)
        assert response.value.ok

    def tile(kind, period):
        return coverage.locator(f'[data-coverage-{kind}="{period}"]')

    switch(market)
    year = tile("year", "2026")
    expect(year).to_contain_text("2/3")
    expect(year.locator(".coverage-mark.is-local")).to_have_count(2)
    expect(year.locator(".coverage-mark.is-missing")).to_have_count(1)
    marks = year.locator(".coverage-mark")
    assert marks.evaluate_all(
        """marks => marks.every(mark => mark.getBoundingClientRect().width > 0)
            && new Set(marks.map(mark => getComputedStyle(mark).backgroundColor)).size === 2"""
    )
    expect(tile("year", "2025")).to_contain_text("未收录")
    expect(tile("year", "2024")).to_contain_text("1/1")
    year.click()
    expect(tile("month", "202611")).to_contain_text("1/2")
    expect(tile("month", "202609")).to_contain_text("未收录")
    tile("month", "202611").click()
    expect(tile("day", "20261118")).to_contain_text("1/1")
    expect(tile("day", "20261119")).to_contain_text("逐日未核实")
    tile("day", "20261118").click()
    expect(page.locator("#package-detail")).to_contain_text("2026-11-18")
    page.locator("#close-package").click()
    tile("day", "20261119").click()
    expect(page.locator("#coverage-day-detail")).to_contain_text("逐日未核实")
    expect(page.locator("#package-detail")).to_be_hidden()
    page.screenshot(path=str(root / "mixed-year.png"), full_page=True)
    tile("month", "202602").click()
    expect(tile("month", "202602").locator(".coverage-mark")).to_have_count(0)
    expect(tile("day", "20260203")).to_contain_text("本地有数据")
    expect(tile("day", "20260205")).to_contain_text("本地有数据")
    expect(tile("day", "20260204")).to_contain_text("非交易日")

    form = page.locator("#coverage-options-form")
    details = form.locator("xpath=ancestor::details[1]")
    if not form.is_visible():
        details.locator("summary").click()
    first = page.locator("#coverage-first-year")
    last = page.locator("#coverage-last-year")
    first.fill("2025")
    last.fill("2026")
    form.get_by_role("button", name="保存显示范围").click()
    expect(tile("year", "2024")).to_have_count(0)
    expect(page.locator("#coverage-total")).to_contain_text(re.compile(r"2\s*/\s*3"))

    switch(events)
    expect(page.locator("#coverage-event-heading")).to_contain_text("2026")
    expect(first).to_have_value("")
    expect(last).to_have_value("")
    expect(coverage.locator("[data-coverage-day]")).to_have_count(0)
    expect(coverage.locator("[data-coverage-month]")).to_have_count(0)
    event_rows = coverage.locator("tbody tr")
    expect(event_rows).to_have_count(2)
    expect(event_rows.nth(0)).to_contain_text("2026-11-03")
    expect(event_rows.nth(1)).to_contain_text("2026-03-18")
    page.screenshot(path=str(root / "sparse-events.png"), full_page=True)
    event_rows.nth(0).get_by_role("button", name="查看包").click()
    expect(page.locator("#package-detail")).to_contain_text("2026-11-03")
    page.locator("#close-package").click()
    tile("year", "2024").click()
    expect(event_rows).to_have_count(1)
    expect(event_rows).to_contain_text("2024-04-15 — 2024-10-21")
    expect(event_rows).to_contain_text("年包")
    first.fill("2024")
    last.fill("2024")
    mode = page.locator("#coverage-mode")
    mode.select_option("event")
    form.get_by_role("button", name="保存显示范围").click()
    expect(tile("year", "2026")).to_have_count(0)

    switch(calendar)
    progress = tile("year", "2024").get_by_role("progressbar", include_hidden=True)
    expect(progress).to_have_attribute("max", "19")
    expect(progress).to_have_attribute("value", "18")
    tile("year", "2026").click()
    tile("month", "202602").click()
    expect(tile("day", "20260203")).to_contain_text("1/1")
    expect(tile("day", "20260205")).to_contain_text("1/1")
    expect(tile("day", "20260204")).to_contain_text("未收录")
    page.set_viewport_size({"width": 390, "height": 844})
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    page.screenshot(path=str(root / "sparse-calendar-mobile.png"), full_page=True)
    page.reload()
    switch(events)
    expect(first).to_have_value("2024")
    expect(last).to_have_value("2024")
    expect(mode).to_have_value("event")
    expect(page.locator("#coverage-event-heading")).to_contain_text("2024")
    switch(market)
    expect(first).to_have_value("2025")
    expect(last).to_have_value("2026")
    expect(mode).to_have_value("auto")
    expect(tile("year", "2024")).to_have_count(0)
    expect(year).to_contain_text("2/3")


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
                check_boards(page, root)
                assert not errors, errors
            finally:
                browser.close()
    finally:
        if client.endpoint():
            client.call("shutdown")


if __name__ == "__main__":
    main()
