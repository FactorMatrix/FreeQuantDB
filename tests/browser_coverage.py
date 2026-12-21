"""Chromium acceptance of package calendars using isolated synthetic data."""

import argparse
from calendar import monthrange
from copy import deepcopy
from datetime import date, timedelta
import hashlib
import json
import os
from pathlib import Path
import re
from urllib.parse import parse_qs, urljoin, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
from playwright.sync_api import expect, sync_playwright

from browser_market import dataset, package
from fqdb.catalog.magnet_manifest import dataset_path, package_path
from fqdb.demo import market_frame, market_schema
from fqdb.publish.publisher import Publisher
from fqdb.service.client import Client
from fqdb.backend.repositories.metadata import Store
from fqdb.util import atomic_json, sha256
from gateway_helpers import loopback_config
from magnet_helpers import mirror


COVERAGE_LABELS = {
    "ready": "就绪", "missing": "未下载", "downloading": "正在下载",
    "revision": "需替换", "empty": "无增量", "no_data": "无数据",
}


def archive_bounds(period):
    if len(period) == 8:
        return {}
    year = int(period[:4])
    first, last = (1, 12) if len(period) == 4 else (int(period[4:]),) * 2
    return {"start_date": date(year, first, 1).isoformat(),
            "end_date": date(year, last, monthrange(year, last)[1]).isoformat()}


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
        descriptor = package(first, last, path.stat().st_size) | archive_bounds(period) | {
            "rows": len(records), "instruments": max(counts.values()), "data_days": len(counts),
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
        "start_date": "2026-11-01", "end_date": "2026-11-30",
        "rows": 2, "data_days": 2, "daily_rows": {"2026-11-16": 1, "2026-11-19": 1},
    }
    atomic_json(config.root / "catalog" / package_path("cn/stock/base/1d", "202611"), remote)

    def add_sparse_scope(scope, label, date_column, periods, *, kind="market"):
        fields = ["symbol", date_column]
        atomic_json(config.root / "catalog" / dataset_path(scope), dataset(label, fields, *fields) | {"kind": kind})
        for period, days in periods.items():
            relative = package_path(scope, period)
            data = config.root / "data" / relative.removesuffix(".json")
            data.parent.mkdir(parents=True, exist_ok=True)
            table = pa.table({"symbol": ["TEST"] * len(days), date_column: [date.fromisoformat(d) for d in days]})
            pq.write_table(table, data)
            descriptor = package(days[0], days[-1], data.stat().st_size) | archive_bounds(period) | {
                "rows": len(days), "data_days": len(days),
                "daily_rows": dict.fromkeys(days, 1),
            }
            atomic_json(config.root / "catalog" / relative, descriptor)

    add_sparse_scope(
        "xx/stock/finance/events", "合成财报事件", "announced",
        {"2024": ["2024-04-15", "2024-10-21"], "20260318": ["2026-03-18"], "20261103": ["2026-11-03"]},
        kind="event",
    )
    atomic_json(config.root / "catalog" / "labels.json", {"frequency": {"events": "事件更新"}})
    calendar_scope = "xx/market/calendar/daily"
    today = date.today()
    current_month = today.strftime("%Y%m")
    add_sparse_scope(
        calendar_scope, "合成日历", "date",
        {f"202405{n:02}": [f"2024-05-{n:02}"] for n in range(1, 19)}
        | {
            "2003": ["2003-05-14"],
            "20030514": ["2003-05-14"],
            "202604": ["2026-04-06"],
            "20260203": ["2026-02-03"],
            "20260205": ["2026-02-05"],
            current_month: [today.replace(day=1).isoformat()],
        },
    )
    if today.day >= 3:
        archive_path = config.root / "catalog" / package_path(calendar_scope, current_month)
        archive = json.loads(archive_path.read_bytes())
        archive["daily_rows"][today.replace(day=3).isoformat()] = 0
        atomic_json(archive_path, archive)
    atomic_json(
        config.root / "catalog" / package_path(calendar_scope, "20240519"),
        package("2024-05-19", "2024-05-19", 1200, "magnet:?xt=urn:btih:" + "66" * 20),
    )
    remote_day = "2025-01-06"
    full_year = package(remote_day, remote_day, 1200, "magnet:?xt=urn:btih:" + "77" * 20)
    days_2025 = ((date(2025, 1, 1) + timedelta(days=n)).isoformat() for n in range(365))
    full_year["daily_rows"] = {day: int(day == remote_day) for day in days_2025}
    atomic_json(config.root / "catalog" / package_path(calendar_scope, "2025"), full_year)
    calendar_index = config.root / "catalog" / dataset_path(calendar_scope)
    calendar = json.loads(calendar_index.read_bytes())
    calendar["period_states"] = {"2006": 0, "202603": 0}
    for period in ("2003", "202604"):
        path = config.root / "catalog" / package_path(calendar_scope, period)
        body = json.loads(path.read_bytes())
        bounds = archive_bounds(period)
        day = date.fromisoformat(bounds["start_date"])
        while day.isoformat() <= bounds["end_date"]:
            body["daily_rows"].setdefault(day.isoformat(), 0)
            day += timedelta(days=1)
        atomic_json(path, body)
    atomic_json(calendar_index, calendar)
    declared = "xx/stock/notices/daily"
    atomic_json(
        config.root / "catalog" / dataset_path(declared),
        dataset("合成披露日历", ["symbol", "date"], "symbol", "date") | {
            "provided_range": {"start_date": "2001-01-01", "end_date": "2026-06-10"},
            "kind": "event", "period_states": {"20260604": 0},
        },
    )
    atomic_json(
        config.root / "catalog" / package_path(declared, "20260602"),
        package("2026-06-02", "2026-06-02", 1200),
    )
    add_record_count_fixture(config.root)
    return Client(config.root)


def expect_tile(tile, state, rows=None, *, download=None):
    expect(tile).to_have_attribute("data-data-status", state)
    status = COVERAGE_LABELS[download if state == "data" else state]
    expect(tile).to_have_attribute("data-coverage-status", download if state == "data" else state)
    expect(tile).not_to_contain_text(status)
    expect(tile.locator(".coverage-period-download")).to_have_count(0)
    records = tile.locator(".coverage-period-records")
    parts = [tile.get_attribute(f"data-coverage-{kind}") for kind in ("year", "month", "day")]
    period, = (part for part in parts if part is not None)
    date_label = "-".join(part for part in (period[:4], period[4:6], period[6:]) if part)
    if rows is None:
        expect(records).to_have_count(0)
        detail = f"{date_label} · {status}"
    else:
        expect(records).to_have_text(f"{rows:,} 条")
        detail = f"{date_label} · {rows:,} 条 · {status}"
    if download is None:
        assert tile.get_attribute("data-download-status") is None
    else:
        expect(tile).to_have_attribute("data-download-status", download)
    expect(tile).to_have_attribute("title", detail)
    expect(tile).to_have_attribute("aria-label", detail)


def expect_archive(tile, status=None, rows=None):
    records = tile.locator(".coverage-period-records")
    if status is None:
        expect(tile).to_be_visible()
        assert tile.get_attribute("data-coverage-status") is None
        expect(records).to_have_count(0)
        return
    expect(tile).to_have_attribute("data-coverage-status", status)
    expect(tile).to_have_attribute("aria-label", re.compile(f" · {COVERAGE_LABELS[status]}$"))
    expect(tile).not_to_contain_text(COVERAGE_LABELS[status])
    if rows is None:
        expect(records).to_have_count(0)
    else:
        expect(records).to_have_text(f"{rows:,} 条")


def timeline_cell(row, level, period):
    return row.locator(f'td[data-coverage-level="{level}"] button[data-coverage-period="{period}"]')


def check_timeline_caption(band):
    strip = band.locator(".coverage-timeline")
    caption = band.locator(".coverage-timeline-range")
    visible = strip.evaluate("""strip => {
        const rail = strip.getBoundingClientRect();
        return [...strip.children].filter(slot => {
            const box = slot.getBoundingClientRect();
            return box.right > rail.left && box.left < rail.right;
        }).map(slot => slot.dataset.coveragePeriod || slot.dataset.period);
    }""")

    def tick(period):
        return ".".join(part for part in (period[:4], period[4:6], period[6:]) if part)

    first, last = visible[0], visible[-1]
    label = tick(first) if first == last else f"{tick(first)} -> {tick(last)}"
    expect(caption).to_have_text(label, use_inner_text=True)
    expect(strip).to_have_css("column-gap", "2px")
    compact = caption.page.viewport_size["width"] <= 600
    font_size = 10 if compact else 12
    expect(caption.locator("time").first).to_have_css("font-size", f"{font_size}px")
    arrow = caption.locator(".coverage-range-arrow")
    if first == last:
        expect(arrow).to_be_hidden()
    else:
        expect(arrow).to_be_visible()
        margins = arrow.evaluate("""arrow => {
            const style = getComputedStyle(arrow);
            return [parseFloat(style.marginInlineStart), parseFloat(style.marginInlineEnd)];
        }""")
        expected_margin = font_size * (0.6 if compact else 1.05)
        assert all(abs(margin - expected_margin) < 0.1 for margin in margins), margins
        assert arrow.evaluate("""arrow => {
            const range = document.createRange();
            range.selectNodeContents(arrow);
            return range.getClientRects().length === 1;
        }""")
    caption_box = caption.bounding_box()
    rail = strip.bounding_box()
    assert caption_box["y"] + caption_box["height"] <= rail["y"] + 1, (caption_box, rail)
    text_center = caption.evaluate("""caption => {
        const range = document.createRange();
        range.selectNodeContents(caption);
        const text = range.getBoundingClientRect();
        return text.left + text.width / 2;
    }""")
    assert abs(text_center - (rail["x"] + rail["width"] / 2)) <= 2, (text_center, rail)


def check_group_buttons(row, details):
    today = date.today()
    periods = {"year": str(today.year - 1)}
    if today.month > 1:
        periods["month"] = f"{today.year:04}{today.month - 1:02}"
    periods["day"] = today.strftime("%Y%m%d")
    for level, period in periods.items():
        band = row.locator(f'[data-coverage-level="{level}"]')
        opener = band.locator(f'button[data-coverage-group="{level}"]')
        selected = details.locator(f'[data-coverage-{level}="{period}"]')
        check_timeline_caption(band)
        expect(opener).to_have_attribute("aria-haspopup", "dialog")
        expect(opener).to_have_attribute("title", re.compile(".+"))
        if level == "month":
            expect(opener.locator("time:visible").last).to_have_attribute("datetime", f"{period[:4]}-{period[4:]}")
            card = band.locator(".coverage-timeline-group")
            card.scroll_into_view_if_needed()
            box = card.bounding_box()
            assert card.evaluate("""(group, box) =>
                document.elementFromPoint(box.x + 2, box.y + 2) === group
            """, box)
            row.page.mouse.click(box["x"] + 2, box["y"] + 2)
        elif level == "year":
            opener.press("Enter")
        else:
            opener.click()
        expect(selected).to_have_attribute("aria-pressed", "true")
        details.get_by_role("button", name="关闭", exact=True).click()
        expect(details).to_be_hidden()
        expect(opener).to_be_focused()


def rewrite_overview(route, rewrite):
    response = route.fetch()
    status = response.json()
    if "summary" in status:
        rewrite(status["summary"])
    route.fulfill(response=response, json=status)


def check_single_tick_caption(page, row, scope):
    endpoint = "**/api/console/overview_status?**"
    ticks = {"month": ("202602", "2026-02", "2026.02"), "day": ("20260203", "2026-02-03", "2026.02.03")}

    def single_tick(summary):
        dataset = next(item for item in summary["datasets"] if item["scope"] == scope)
        for level, (period, _, _) in ticks.items():
            dataset["coverage_timeline"][level] = [{"period": period, "status": "ready"}]

    def respond(route):
        rewrite_overview(route, single_tick)

    page.route(endpoint, respond)
    try:
        page.get_by_role("button", name="校验本地数据", exact=True).click()
        for level, (period, date_value, display) in ticks.items():
            band = row.locator(f'[data-coverage-level="{level}"]')
            cells = band.locator("button[data-coverage-period]")
            expect(cells).to_have_count(1)
            expect(cells).to_have_attribute("data-coverage-period", period)
            time = band.locator(".coverage-timeline-range time:visible")
            expect(time).to_have_count(1)
            expect(time).to_have_attribute("datetime", date_value)
            expect(time).to_have_text(display, use_inner_text=True)
            check_timeline_caption(band)
    finally:
        page.unroute(endpoint, respond)
    page.get_by_role("button", name="校验本地数据", exact=True).click()
    expect(row.locator('[data-coverage-level="day"] button[data-coverage-period]')).to_have_count(date.today().day)


def coverage_color(element, property_name="background-color", *, pseudo=None):
    return element.evaluate("""(el, [property, pseudo]) => {
        const ctx = document.createElement('canvas').getContext('2d');
        ctx.fillStyle = getComputedStyle(el, pseudo).getPropertyValue(property);
        ctx.fillRect(0, 0, 1, 1);
        return Array.from(ctx.getImageData(0, 0, 1, 1).data);
    }""", [property_name, pseudo])


def contrast_ratio(first, second):
    def luminance(color):
        values = [channel / 255 for channel in color[:3]]
        linear = [value / 12.92 if value <= 0.04045 else ((value + 0.055) / 1.055) ** 2.4 for value in values]
        return sum(value * weight for value, weight in zip(linear, (0.2126, 0.7152, 0.0722)))

    dark, light = sorted((luminance(first), luminance(second)))
    return (light + 0.05) / (dark + 0.05)


def check_coverage_palette(details, tiles, bars=None):
    keys = {
        "ready": "local", "missing": "missing", "downloading": "downloading", "revision": "revision",
        "empty": "empty", "no_data": "no-data",
    }
    colors = {
        "light": {"ready": "34c759", "missing": "0088ff", "revision": "e28a18", "empty": "c6e7ce"},
        "dark": {"ready": "30d158", "missing": "668fb8", "revision": "c7924f", "empty": "436b4f"},
    }
    page = details.page
    for theme, palette in colors.items():
        page.emulate_media(color_scheme=theme)
        expect(page.locator("html")).to_have_attribute("data-theme", theme)
        surface = coverage_color(details.locator('[data-coverage-stage="day"]'))
        for state, key in keys.items():
            overview = page.locator(f".coverage-matrix-footer .coverage-mark.is-{key}")
            dialog = details.locator(f".coverage-key .coverage-mark.is-{key}")
            bar = (bars or {}).get(state)
            tile = tiles.get(state)
            marker = tile.locator("strong") if tile is not None else None
            solid = coverage_color(overview)
            assert coverage_color(dialog) == solid, (theme, state)
            for item in (overview, dialog, bar):
                if item is not None:
                    expect(item).to_have_css("border-top-width", "0px")
            if marker is not None:
                assert marker.evaluate("el => getComputedStyle(el, '::before').borderTopWidth") == "0px"
            if state != "no_data":
                fill = "missing" if state == "downloading" else state
                assert solid == [*bytes.fromhex(palette[fill]), 255], (theme, state, solid)
            if bar is not None:
                assert coverage_color(bar) == solid, (theme, state)
            if marker is not None:
                assert coverage_color(marker, pseudo="::before") == solid, (theme, state)
            if state in ("no_data", "downloading"):
                pattern = "radial-gradient" if state == "no_data" else "repeating-linear-gradient"
                for item in (overview, dialog, bar):
                    if item is not None:
                        expect(item).to_have_css("background-image", re.compile(pattern))
                if marker is not None:
                    assert pattern in marker.evaluate("el => getComputedStyle(el, '::before').backgroundImage")
            if tile is not None:
                background = coverage_color(tile)
                assert background[3] == 255, (theme, state, background)
                if not tile.evaluate("el => el.matches(':hover, [aria-pressed=true]')"):
                    assert coverage_color(tile, "border-top-color")[3] == 0
                if state == "no_data":
                    assert background == surface, (theme, state, background, surface)
                else:
                    assert background not in (solid, surface), (theme, state, background)
                for text in tile.locator("strong, .coverage-period-records").all():
                    foreground = coverage_color(text, "color")
                    assert foreground[3] == 255 and contrast_ratio(background, foreground) >= 4.5, (
                        theme, state, text.inner_text(), background, foreground,
                    )
    page.emulate_media(color_scheme=None)


def check_theme_toggle(page, touch_page, addr):
    key = "fqdb:theme"

    def toggle(view):
        return view.locator(".sidebar-bottom button#theme-toggle")

    def expect_theme(view, scheme, stored=None):
        root = view.locator("html")
        expect(root).to_have_attribute("data-theme", scheme)
        expect(root).to_have_css("color-scheme", scheme)
        action, icon = ("切换到浅色", "sun") if scheme == "dark" else ("切换到深色", "moon")
        button = toggle(view)
        expect(button).to_have_accessible_name(action)
        expect(button).to_have_attribute("title", action)
        expect(button).to_have_text("", use_inner_text=True)
        expect(button.locator("svg")).to_be_visible()
        expect(button.locator("svg use")).to_have_attribute("href", f"/static/icons.svg#{icon}")
        assert view.evaluate("key => localStorage.getItem(key)", key) == stored

    def check_button_position(view):
        theme = toggle(view)
        shutdown = view.locator(".sidebar-bottom #exit-gateway")
        expect(shutdown).to_have_accessible_name("彻底关闭")
        expect(shutdown).to_be_in_viewport()
        expect(theme).to_be_in_viewport()
        left, right = shutdown.bounding_box(), theme.bounding_box()
        assert left["x"] + left["width"] <= right["x"]
        assert abs((left["y"] + left["height"] / 2) - (right["y"] + right["height"] / 2)) <= 1
        assert abs(right["width"] - right["height"]) <= 1 and right["width"] < left["width"]

    def expect_green(view, code):
        swatch = view.locator(".coverage-matrix-footer .coverage-mark.is-local")
        expect(swatch).to_be_visible()
        assert coverage_color(swatch) == [*bytes.fromhex(code), 255]

    page.set_viewport_size({"width": 1366, "height": 900})
    page.emulate_media(color_scheme="light")
    page.goto(addr)
    expect_theme(page, "light")
    check_button_position(page)
    expect_green(page, "34c759")
    page.emulate_media(color_scheme="dark")
    expect_theme(page, "dark")
    expect_green(page, "30d158")

    button = toggle(page)
    button.press("Enter")
    expect(button).to_be_focused()
    expect_theme(page, "light", "light")
    expect_green(page, "34c759")

    held = []
    stylesheet = "**/static/assets/workbench-*.css"
    page.route(stylesheet, lambda route: held.append(route), times=1)
    with page.expect_request(stylesheet):
        page.reload(wait_until="commit")
    try:
        expect(page.locator("html")).to_have_attribute("data-theme", "light")
        assert held, "Expected the base stylesheet request to be held."
    finally:
        for route in held:
            route.continue_()
    expect_theme(page, "light", "light")
    expect_green(page, "34c759")

    page.locator('.sidebar [data-page="settings"]').click()
    expect(page.locator("#settings-form")).to_be_visible()
    page.emulate_media(color_scheme="light")
    page.emulate_media(color_scheme="dark")
    expect_theme(page, "light", "light")
    button.press("Space")
    expect(button).to_be_focused()
    expect_theme(page, "dark", "dark")

    touch_page.emulate_media(color_scheme="light")
    touch_page.goto(addr)
    expect_theme(touch_page, "light")
    check_button_position(touch_page)
    toggle(touch_page).tap()
    expect_theme(touch_page, "dark", "dark")
    expect_green(touch_page, "30d158")
    touch_page.reload()
    expect_theme(touch_page, "dark", "dark")
    assert touch_page.evaluate("document.documentElement.scrollWidth <= innerWidth + 1")


def check_downloading_day(page, client):
    scope = "xx/market/calendar/daily"
    page.locator(f'#coverage-matrix [data-coverage-select="{scope}"]').click()
    details = page.locator("#coverage-details:modal")
    year = details.locator('[data-coverage-year="2024"]')
    year.click()
    month = details.locator('[data-coverage-month="202405"]')
    month.click()
    expect_archive(year)
    expect_archive(month)
    day = details.locator('[data-coverage-day="20240519"]')
    expect_tile(day, "data", 1, download="missing")
    # The isolated gateway only listens on loopback and peer discovery is disabled.
    client.call("download_package", {"catalog_path": package_path(scope, "20240519")})
    month.click()
    expect_tile(day, "data", 1, download="missing")
    details.get_by_role("button", name="关闭", exact=True).click()


def check_live_coverage_download(page):
    scope = "xx/market/calendar/daily"
    status = "missing"
    baseline = page.request.get(urljoin(page.url, "/api/console/summary?include_runtime=false")).json()
    generations = {"missing": baseline["snapshot"]["generation"], "downloading": "d" * 32, "ready": "e" * 32}
    redundant = []

    def overview_status(route):
        query = parse_qs(urlsplit(route.request.url).query)
        projection = {"ids": ["synthetic-2025"] if status == "downloading" else [], "failed": 0}
        snapshot = baseline["snapshot"] | {"generation": generations[status], "activity": projection}
        body = snapshot.copy()
        if query.get("generation") != [generations[status]]:
            payload = deepcopy({key: value for key, value in baseline.items() if key != "snapshot"})
            dataset = next(row for row in payload["datasets"] if row["scope"] == scope)
            year = next(row for row in dataset["coverage_timeline"]["year"] if row["period"] == "2025")
            year["status"] = status
            body["summary"] = payload
        route.fulfill(json=body)

    def detail(route):
        response = route.fetch()
        payload = response.json()
        if payload["scope"] == scope and payload["year"] == "2025":
            for key, period in (("years", "2025"), ("months", "202501"), ("days", "20250106")):
                row = next(item for item in payload[key] if item["period"] == period)
                row["download_status"] = status
                if key != "days":
                    row["archive_status"] = status
        route.fulfill(response=response, json=payload)

    routes = {
        "**/api/console/overview_status?**": overview_status,
        "**/api/console/coverage?**": detail,
    }

    def track(request):
        if urlsplit(request.url).path in {"/api/console/summary", "/api/console/coverage_downloads"}:
            redundant.append(request.url)

    for pattern, handler in routes.items():
        page.route(pattern, handler)
    page.on("request", track)
    try:
        bar = timeline_cell(page.locator(f'[data-coverage-row="{scope}"]'), "year", "2025")
        expect(bar).to_have_attribute("data-coverage-status", "missing")
        bar.press("Tab")
        bar.focus()
        expect(bar).to_have_css("outline-style", "solid")
        expect(bar).to_have_css("outline-width", "1px")
        bar.press("Enter")
        details = page.locator("#coverage-details:modal")
        year = details.locator('[data-coverage-year="2025"]')
        month = details.locator('[data-coverage-month="202501"]')
        day = details.locator('[data-coverage-day="20250106"]')
        expect_tile(day, "data", 1, download="missing")
        day.focus()

        status = "downloading"
        expect(bar).to_have_attribute("data-coverage-status", "downloading", timeout=15000)
        expect(bar).to_have_attribute("aria-label", "2025 · 正在下载")
        expect(day).to_have_attribute("data-coverage-status", "downloading", timeout=15000)
        expect_archive(year, "downloading", 1)
        expect_archive(month, "downloading", 1)
        expect_tile(day, "data", 1, download="downloading")
        expect(day).to_be_focused()
        assert "repeating-linear-gradient" in day.locator("strong").evaluate(
            "el => getComputedStyle(el, '::before').backgroundImage"
        )
        check_coverage_palette(details, {"downloading": day}, {"downloading": bar})

        status = "ready"
        expect(bar).to_have_attribute("data-coverage-status", "ready", timeout=15000)
        expect(day).to_have_attribute("data-coverage-status", "ready", timeout=15000)
        expect_tile(day, "data", 1, download="ready")
        details.get_by_role("button", name="关闭", exact=True).click()
        expect(bar).to_be_focused()
        assert not redundant
    finally:
        page.remove_listener("request", track)
        for pattern, handler in routes.items():
            page.unroute(pattern, handler)


def check_revision_download(browser, root):
    receiver = Client(loopback_config(root / "SYNTHETIC-revision-reader").root)
    sender = Client(loopback_config(root / "SYNTHETIC-revision-publisher").root)
    days = ["2024-02-06", "2024-02-08"]
    schema = market_schema(days=days)
    scope = f"{schema.id}/1d"
    archive = "2024"
    expected_path = package_path(scope, archive)
    publisher_store = Store(sender.config.root)
    publisher_store.register(schema)
    publisher = Publisher(publisher_store)

    def publish(correction):
        return publisher.publish(
            schema.id, "1d", market_frame(days=days, correction=correction),
            granularity="year", period=archive,
        )["entries"][0]

    def connect_sender():
        peer = sender.call("provider_start", {"datasets": [scope]})
        address = {"ip": "127.0.0.1", "port": peer["listen_port"]}
        receiver.call("peers_add", address)
        return address

    try:
        original = publish(0)
        index_path = sender.config.root / "catalog" / dataset_path(scope)
        index = json.loads(index_path.read_bytes())
        index["provided_range"] = {"start_date": days[0], "end_date": days[-1]}
        atomic_json(index_path, index)
        receiver.call("source", {"source": str(mirror(sender.config.root))})
        session = receiver.call("gateway_open")
        address = connect_sender()
        initial = receiver.call("download_package", {"catalog_path": expected_path})
        assert receiver.wait(initial, timeout=45)["status"] == "complete"
        sender.call("provider_stop")
        receiver.call("peers_remove", address)
        revised = publish(2)
        local = receiver.config.root / original["file"]
        assert original["file"] == revised["file"] and original["info_hash"] != revised["info_hash"]
        synced = receiver.call("source", {"source": str(mirror(sender.config.root))})
        assert expected_path in synced["updated"]
        addr = receiver.endpoint()["url"] + "/?session=" + session["session_id"]
        page = browser.new_page(viewport={"width": 1366, "height": 900})
        errors = []
        page.on("pageerror", lambda exc: errors.append(str(exc)))
        try:
            row = page.locator(f'#coverage-matrix [data-coverage-row="{scope}"]')
            annual_progress = timeline_cell(row, "year", archive)
            details = page.locator("#coverage-details:modal")
            year = details.locator('[data-coverage-year="2024"]')
            month = details.locator('[data-coverage-month="202402"]')
            day = details.locator('[data-coverage-day="20240206"]')
            package_detail = page.locator("#package-detail")
            dataset_link = f'[data-open-dataset="{schema.id}"][data-frequency="1d"]'
            preview_link = page.locator("#overview-datasets").locator(dataset_link)
            preview_status = page.locator("#overview-datasets tbody tr", has=page.locator(dataset_link)).locator(".status-pill")

            page.goto(addr)
            expect(annual_progress).to_have_attribute("data-coverage-status", "revision")
            expect(preview_status).to_have_text("需替换")
            expect(annual_progress).to_have_accessible_name("2024 · 需替换")
            expect(annual_progress).to_have_attribute("data-coverage-revision", re.compile(".*"))
            annual_progress.click()
            expect(year).to_have_attribute("data-needs-overwrite", re.compile(".*"))
            expect(month).to_have_attribute("data-needs-overwrite", re.compile(".*"))
            expect_archive(year, "revision", 6)
            expect_archive(month, "revision", 6)
            expect_tile(day, "data", 3, download="revision")
            check_coverage_palette(details, {"revision": day}, {"revision": annual_progress})
            expect_tile(details.locator('[data-coverage-day="20240207"]'), "empty", 0)
            expect_tile(details.locator('[data-coverage-day="20240209"]'), "no_data")

            def assert_archive(button):
                with page.expect_response("**/api/console/package?**") as response:
                    button.click()
                assert response.value.json()["path"] == expected_path
                expect(package_detail).to_contain_text(f"{archive} 年 · 年包")
                expect(package_detail.locator("#package-download")).to_have_text("下载新版并覆盖")
                expect(package_detail.locator(".fact").filter(has_text="本地文件").locator("dd")).to_have_text("需替换")

            assert_archive(details.locator('[data-coverage-revision]').first)
            page.locator("#close-package").click()
            assert_archive(day)
            assert [task["id"] for task in receiver.get("/api/status")["tasks"]] == [original["info_hash"]]
            assert sha256(local) == original["sha256"]

            with page.expect_response("**/api/action/download_package") as started:
                package_detail.locator("#package-download").click()
            response = started.value
            assert response.request.post_data_json == {"catalog_path": expected_path}
            pending = response.json()
            assert pending["task_ids"] == [revised["info_hash"]]
            assert sha256(local) == original["sha256"]

            page.reload()
            annual_progress.click()
            expect_tile(day, "data", 3, download="revision")
            details.get_by_role("button", name="关闭", exact=True).click()
            expect(details).to_be_hidden()
            expect(annual_progress).to_be_focused()
            preview_link.focus()
            expect(preview_link).to_be_focused()
            connect_sender()
            finished = receiver.wait(pending, timeout=45)
            assert finished["status"] == "complete", finished
            assert finished["tasks"][0]["metrics"]["downloaded"] > 0
            assert sha256(local) == revised["sha256"]

            expect(annual_progress).to_have_attribute("data-coverage-status", "ready", timeout=15000)
            expect(preview_status).to_have_text("本地就绪", timeout=15000)
            expect(preview_link).to_be_focused()
            assert annual_progress.get_attribute("data-coverage-revision") is None
            annual_progress.click()
            expect_archive(year, "ready", 6)
            expect_archive(month, "ready", 6)
            expect_tile(day, "data", 3, download="ready")
            expect(details.locator("[data-needs-overwrite], [data-coverage-revision]")).to_have_count(0)
            assert not errors, errors
        finally:
            page.close()
    finally:
        for client in (receiver, sender):
            if client.endpoint():
                client.call("shutdown")


def check_explicit_close(page):
    page.set_viewport_size({"width": 2000, "height": 900})
    market = page.locator('#coverage-matrix [data-coverage-row="cn/stock/base/1d"]')
    trigger = timeline_cell(market, "day", date.today().strftime("%Y%m%d"))
    details = page.locator("dialog#coverage-details")
    trigger.scroll_into_view_if_needed()
    button = trigger.bounding_box()
    x, y = button["x"] + button["width"] / 2, button["y"] + button["height"] / 2
    page.mouse.click(x, y)
    previous = details.locator('[data-coverage-year="2025"]')
    expect(previous).to_be_visible()
    box = details.bounding_box()
    assert x > box["x"] + box["width"], "This case needs an opening click outside the dialog."
    page.mouse.move(box["x"] + box["width"] + 5, y, steps=8)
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

    trigger.press("Enter")
    expect(details).to_be_visible()
    preview = page.locator('#overview-datasets [data-open-dataset="cn/stock/base"][data-frequency="1d"]')
    preview.evaluate('''element => new Promise(resolve => {
        const dialog = document.getElementById("coverage-details");
        dialog.addEventListener("close", () => resolve(), { once: true });
        document.getElementById("coverage-close-details").click();
        element.focus();
    })''')
    expect(details).to_be_hidden()
    expect(preview).to_be_focused()


def check_loading_retry_and_stale_response(page):
    endpoint = "**/api/console/coverage?**"
    stocks = page.locator('[data-coverage-select="cn/stock/base/1d"]')
    calendar = page.locator('[data-coverage-row="xx/market/calendar/daily"]')
    calendar_year = timeline_cell(calendar, "year", "2025")
    details = page.locator("#coverage-details:modal")
    status = details.locator("#coverage-status")
    view = details.locator("#coverage-view")
    close = details.get_by_role("button", name="关闭", exact=True)
    held = []

    def intercept(route):
        held.append(route)

    def waiting():
        expect(status).to_be_hidden()
        expect(view).not_to_have_attribute("aria-busy", "true")
        expect(view).not_to_have_attribute("inert", "")
        expect(details.locator("[data-coverage-year]").first).to_be_enabled()
        expect(details.locator("[data-coverage-day]").nth(27)).to_be_enabled()
        expect(details.locator("#coverage-detail-total")).to_contain_text("个包就绪")
        expect(details.locator("#coverage-latest")).to_contain_text("目录")
        expect(close).to_be_visible()

    page.route(endpoint, intercept)
    try:
        with page.expect_request(endpoint):
            stocks.click()
        waiting()
        expect(details.locator("#coverage-selected-name")).to_be_focused()
        close.click()
        expect(stocks).to_be_focused()
        stocks.click()
        waiting()
        assert len(held) == 1, "Reopening a loading range should share its request."

        close.click()
        with page.expect_request(endpoint):
            calendar_year.click()
        waiting()
        assert len(held) == 2
        with page.expect_response(endpoint):
            held[1].continue_()
        year = details.locator('[data-coverage-year="2025"]')
        january = details.locator('[data-coverage-month="202501"]')
        expect(january).to_have_attribute("aria-pressed", "true")
        expect(status).to_be_hidden()
        original_year = year.element_handle()
        with page.expect_response(endpoint) as stale:
            held[0].continue_()
        stale.value.finished()
        expect(details.locator("#coverage-selected-name")).to_have_text("xx / market / calendar / daily")
        expect(january).to_have_attribute("aria-pressed", "true")

        february = details.locator('[data-coverage-month="202502"]')
        with page.expect_request(endpoint) as original:
            february.click()
        waiting()
        expect(details.locator("[data-coverage-day]")).to_have_count(28)
        expect(details.locator('[data-coverage-day="20250228"]')).not_to_have_attribute("data-coverage-status", "no_data")
        close.focus()
        with page.expect_response(endpoint):
            held[2].fulfill(status=503, json={"error": "合成覆盖读取失败"})
        expect(status).to_contain_text("合成覆盖读取失败")
        expect(close).to_be_focused()
        expect(february).to_have_attribute("aria-pressed", "true")
        expect(view).not_to_have_attribute("aria-busy", "true")
        with page.expect_request(endpoint) as repeated:
            status.get_by_role("button", name="重试", exact=True).click()
        waiting()
        assert repeated.value.url == original.value.url and len(held) == 4
        with page.expect_response(endpoint):
            held[3].continue_()
        expect(february).to_have_attribute("aria-pressed", "true")
        expect(february).to_be_focused()
        expect(status).to_be_hidden()
        assert year.evaluate("(element, before) => element === before", original_year)
        close.click()
        expect(calendar_year).to_be_focused()
    finally:
        page.unroute(endpoint, intercept)


def check_calendar_remains_interactive_while_status_is_delayed(page):
    endpoint = "**/api/console/coverage?**"
    scope = "xx/stock/filings/daily"
    row = page.locator(f'[data-coverage-row="{scope}"]')
    trigger = timeline_cell(row, "year", "2024")
    dialog = page.locator("#coverage-details:modal")
    march = dialog.locator('[data-coverage-day="20240301"]')
    february = dialog.locator('[data-coverage-day="20240206"]')
    calls = {}
    held = {}

    def month_for(request):
        url = urlsplit(request.url)
        params = parse_qs(url.query)
        if url.path == "/api/console/coverage" and params.get("dataset") == ["xx/stock/filings"]:
            return params.get("month", [""])[0]

    def respond(route, *, catalog=True, verification="pending"):
        response = route.fetch()
        result = response.json()
        result.update(catalog_ready=catalog, verification=verification, provided_range={
            "start_date": "2024-02-05", "end_date": "2024-03-02",
        })
        for day in result["days"]:
            if not catalog:
                day.update(data_status=None, download_status=None, rows=None, path=None)
            elif day["data_status"] == "data":
                day["download_status"] = "ready" if verification == "ready" else "missing"
        if not catalog:
            for key in ("years", "months"):
                for period in result[key]:
                    period.update(archive_status=None, archive_rows=None, counts={}, revision_paths=[], complete=False)
        route.fulfill(response=response, json=result)

    def intercept(route):
        month = month_for(route.request)
        calls[month] = calls.get(month, 0) + 1
        if month == "03" or month == "02" and calls[month] > 1:
            assert month not in held, "One local status request may be in flight per window."
            held[month] = route
        else:
            respond(route, catalog=month != "" or calls[month] > 1)

    page.route(endpoint, intercept)
    try:
        with page.expect_request(lambda request: month_for(request) == "03"):
            trigger.click()
            expect(march).to_have_attribute("data-data-status", "")
            expect(march.locator(".coverage-period-records")).to_have_count(0)
            expect(march).not_to_have_attribute("data-coverage-status", "no_data")
            expect(dialog.locator("#coverage-latest")).to_contain_text("2024-02-05 — 2024-03-02")
            expect(dialog.locator("#coverage-view")).not_to_have_attribute("aria-busy", "true")
            expect(march).to_be_enabled()
        expect_tile(march, "data", 3, download="missing")
        expect(dialog.locator("#coverage-status")).to_be_hidden()

        month = dialog.locator('[data-coverage-month="202402"]')
        month.click()
        expect_tile(february, "data", 2, download="missing")
        empty_day = dialog.locator('[data-coverage-day="20240207"]')
        empty_day.click()
        expect(empty_day).to_have_attribute("aria-pressed", "true")
        expect(dialog.locator("#coverage-day-detail")).to_have_text("2024-02-07 · 0 条")
        february.focus()
        if "02" not in held:
            page.wait_for_event("request", lambda request: month_for(request) == "02")
        expect(february).to_be_focused()
        with page.expect_response(lambda response: month_for(response.request) == "03") as stale:
            respond(held.pop("03"), verification="ready")
        stale.value.finished()
        expect(month).to_have_attribute("aria-pressed", "true")
        expect(february).to_have_attribute("data-coverage-status", "missing")

        respond(held.pop("02"), verification="ready")
        expect_tile(february, "data", 2, download="ready")
        expect(february).to_be_focused()
        expect(empty_day).to_have_attribute("aria-pressed", "true")
        expect(dialog.locator("#coverage-day-detail")).to_have_text("2024-02-07 · 0 条")
        expect(month).to_have_attribute("aria-pressed", "true")
        dialog.get_by_role("button", name="关闭", exact=True).click()
    finally:
        for route in held.values():
            route.abort()
        page.unroute(endpoint, intercept)


def check_scope_removed_while_calendar_is_open(page):
    scope = "xx/stock/filings/daily"
    row = page.locator(f'[data-coverage-row="{scope}"]')
    dialog = page.locator("#coverage-details:modal")
    endpoint = "**/api/console/overview_status?**"
    baseline = page.request.get(urljoin(page.url, "/api/console/summary?include_runtime=false")).json()
    snapshot = baseline.pop("snapshot")
    generation = "f" * 32
    snapshot["generation"] = generation
    baseline["datasets"] = [item for item in baseline["datasets"] if item["scope"] != scope]

    def remove_scope(route):
        query = parse_qs(urlsplit(route.request.url).query)
        route.fulfill(json=snapshot if query.get("generation") == [generation] else snapshot | {"summary": baseline})

    row.locator("[data-coverage-select]").click()
    expect(dialog).to_be_visible()
    page.route(endpoint, remove_scope)
    try:
        expect(dialog).to_be_hidden(timeout=15000)
        expect(row).to_have_count(0)
        expect(page.locator(f'[data-catalog-select="{scope}"]')).to_have_count(0)
        expect(page.locator('[data-coverage-row="cn/stock/base/1d"]')).to_be_visible()
    finally:
        page.unroute(endpoint, remove_scope)
    page.get_by_role("button", name="校验本地数据", exact=True).click()
    expect(row).to_be_visible()


def check_dialog_size(page, *, touch=False, short=False):
    def activate(button):
        if touch:
            button.tap()
        else:
            button.click()

    market = page.locator('#coverage-matrix [data-coverage-row="cn/stock/base/1d"]')
    trigger = market.locator('[data-coverage-group="month"]') if date.today().month > 1 else market.locator('[data-coverage-group="day"]')
    details = page.locator("#coverage-details")
    status = details.locator("#coverage-status")
    endpoint = "**/api/console/coverage?**"
    held = []

    def activate_and_hold(button):
        page.route(endpoint, lambda route: held.append(route), times=1)
        with page.expect_request(endpoint):
            activate(button)
        expect(status).to_be_hidden()
        expect(details.locator("[data-coverage-day]").nth(27)).to_be_enabled()

    def release():
        with page.expect_response(endpoint) as response:
            held.pop().continue_()
        response.value.finished()

    activate_and_hold(trigger)
    initial = details.bounding_box()

    def check_bounds():
        box = details.bounding_box()
        assert box and all(abs(box[key] - initial[key]) < 1 for key in initial), (initial, box)

    release()
    expect(status).to_be_hidden()
    check_bounds()

    month = details.locator('[data-coverage-month="202611"]')
    activate_and_hold(month)
    check_bounds()
    if not touch:
        page.mouse.move(initial["x"] + 22, initial["y"] + 4)
    release()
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


def check_overview_alignment(page):
    preview = page.locator("#overview-datasets")
    expect(preview.locator("tbody td").first).to_be_visible()
    assert preview.locator("th, td").evaluate_all(
        "cells => cells.every(cell => getComputedStyle(cell).textAlign === 'left')"
    )
    matrix = page.locator("#coverage-matrix")
    headers = matrix.get_by_role("columnheader")
    expect(headers).to_have_text(["数据集", "年（往年）", "月（本年）", "日（本月）"])
    expect(headers.first).to_have_css("text-align", "left")
    for header in headers.all()[1:]:
        expect(header).to_have_css("text-align", "center")
    assert matrix.evaluate("""table => {
        const textStart = el => {
            const range = document.createRange();
            range.selectNodeContents(el);
            return range.getClientRects()[0].left;
        };
        const header = textStart(table.tHead.rows[0].cells[0]);
        const names = table.querySelectorAll('tbody .coverage-row-button strong');
        return names.length > 0 && [...names].every(name => Math.abs(textStart(name) - header) <= 1);
    }"""), "Coverage dataset names should line up with the first header"


def check_touch(page, root):
    check_overview_alignment(page)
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
    header = details.locator(":scope > .panel-header")
    legend = header.get_by_role("group", name="覆盖状态图例")
    expect(legend.locator(".coverage-key")).to_have_text(list(COVERAGE_LABELS.values()))
    for mark in ("local", "missing", "downloading", "revision", "empty", "no-data"):
        expect(legend.locator(f".coverage-mark.is-{mark}")).to_be_visible()
    legend_box = legend.bounding_box()
    close_box = header.get_by_role("button", name="关闭", exact=True).bounding_box()
    assert legend_box["x"] + legend_box["width"] <= close_box["x"]

    def tile(kind, period):
        return details.locator(f'button[data-coverage-{kind}="{period}"]')

    # February and its first day exist as separate copies of records already in the annual file.
    activate(tile("year", "2024"))
    expect_archive(tile("year", "2024"))
    expect(tile("year", "2024")).to_have_attribute("data-complete", "false")
    expect_archive(tile("month", "202402"))
    expect_archive(tile("month", "202403"), "ready", 3)
    expect(tile("month", "202403")).to_have_attribute("data-complete", "true")
    activate(tile("month", "202403"))
    catalog_zero = tile("day", "20240302")
    expect_tile(catalog_zero, "empty", 0)
    activate(tile("month", "202402"))
    expect_tile(tile("day", "20240206"), "data", 2, download="ready")
    expect_tile(tile("day", "20240208"), "data", 1, download="ready")
    empty = tile("day", "20240207")
    expect_tile(empty, "empty", 0)
    if not touch:
        empty.press("Tab")
        empty.focus()
        expect(empty).to_have_css("outline-style", "solid")
        expect(empty).to_have_css("outline-width", "2px")
    check_coverage_palette(details, {
        "ready": tile("day", "20240206"), "empty": empty, "no_data": tile("day", "20240210"),
    })
    for day in ("20240210", "20240204", "20240205"):
        expect_tile(tile("day", day), "no_data")
    assert details.evaluate("dialog => dialog.scrollWidth <= dialog.clientWidth")
    empty.scroll_into_view_if_needed()
    page.screenshot(path=str(root / ("touch-record-counts.png" if touch else "desktop-record-counts.png")))
    activate(details.get_by_role("button", name="关闭", exact=True))
    expect(details).to_be_hidden()


def check_year_layout(details):
    years = details.locator(".coverage-periods-year")
    assert years.evaluate("rail => rail.scrollWidth <= rail.clientWidth + 1")
    return years.locator("[data-coverage-year]").evaluate_all(
        "buttons => new Set(buttons.map(button => button.getBoundingClientRect().top)).size"
    )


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
    assert check_year_layout(details) >= 1
    bounds = month.locator("button").evaluate_all("""buttons => buttons.map(button => {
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
            days_in_month = monthrange(int(yyyy), int(mm))[1]
            assert dates.evaluate_all("items => items.map(item => item.dataset.coverageDay)") == [
                f"{yyyy}{mm}{n:02}" for n in range(1, days_in_month + 1)
            ]
            # The first of the month must line up with the correct weekday in the seven-column grid.
            first_day = dates.first.bounding_box()
            weekday = weekdays.nth(date(int(yyyy), int(mm), 1).weekday()).bounding_box()
            assert abs(first_day["x"] - weekday["x"]) < 2
            second_week = dates.nth(7).bounding_box()
            assert abs(second_week["x"] - first_day["x"]) < 2 and second_week["y"] > first_day["y"]


def check_boards(page, root):
    check_overview_alignment(page)
    matrix = page.locator("#coverage-matrix")
    details_panel = page.locator("dialog#coverage-details")
    coverage = details_panel.locator("#coverage-view")
    market = "cn/stock/base/1d"
    events = "xx/stock/finance/events"
    calendar = "xx/market/calendar/daily"
    declared = "xx/stock/notices/daily"
    today = date.today()
    current_month = today.strftime("%Y%m")

    def row(scope):
        return matrix.locator(f'tr[data-coverage-row="{scope}"]')

    def timeline(scope, level):
        return row(scope).locator(f'td[data-coverage-level="{level}"] button[data-coverage-period]')

    def expect_periods(scope, level, periods):
        buttons = timeline(scope, level)
        expect(buttons).to_have_count(len(periods))
        assert buttons.evaluate_all("items => items.map(button => button.dataset.coveragePeriod)") == periods

    def expect_cell(scope, level, period, status):
        cell = timeline_cell(row(scope), level, period)
        if status is None:
            expect(cell).to_be_visible()
            assert cell.get_attribute("data-coverage-status") is None
        else:
            expect(cell).to_have_attribute("data-coverage-status", status)
        return cell

    def scope_button(scope):
        return row(scope).locator(f'button[data-coverage-select="{scope}"]')

    def close_details(trigger):
        details_panel.get_by_role("button", name="关闭", exact=True).click()
        expect(details_panel).to_be_hidden()
        expect(trigger).to_be_focused()

    def expect_years(first):
        buttons = coverage.locator("button[data-coverage-year]")
        expected = [str(year) for year in range(first, date.today().year + 1)]
        expect(buttons).to_have_count(len(expected))
        assert buttons.evaluate_all("items => items.map(b => b.dataset.coverageYear)") == expected

    def tile(kind, period):
        return coverage.locator(f'button[data-coverage-{kind}="{period}"]')

    expect(matrix.locator("tr[data-coverage-row]")).to_have_count(5)
    expect(page.locator(".coverage-matrix-footer .coverage-key")).to_have_text(list(COVERAGE_LABELS.values()))
    expect(matrix.locator("progress")).to_have_count(0)
    expect(matrix.locator("[data-coverage-year]")).to_have_count(0)
    expect(page.locator("#coverage-year-pages")).to_have_count(0)
    expect(details_panel).to_have_count(1)
    expect(details_panel).to_be_hidden()
    expect(page.locator("#coverage-scope")).to_have_count(0)
    expect(page.locator("#coverage-mode")).to_have_count(0)
    expect(page.locator("[data-coverage-settings], #coverage-settings-dialog")).to_have_count(0)
    expect(page.get_by_role("button", name=re.compile("显示范围"))).to_have_count(0)
    expect_cell(declared, "day", today.strftime("%Y%m%d"), "no_data")
    if today.year == 2026:
        expect_cell(declared, "month", "202606", "no_data")
    else:
        expect_cell(declared, "year", "2026", "no_data")
    scope_button(declared).click()
    expect_years(2001)
    desktop_year_rows = check_year_layout(details_panel)
    assert desktop_year_rows >= 2
    tile("year", "2001").click()
    tile("month", "200105").click()
    expect_tile(tile("day", "20010504"), "no_data")
    tile("year", "2026").click()
    tile("month", "202606").click()
    expect(tile("month", "202606")).to_have_attribute("aria-pressed", "true")
    expect_archive(tile("year", "2026"), None if today.year == 2026 else "no_data")
    expect_archive(tile("month", "202606"), "no_data")
    expect_tile(tile("day", "20260602"), "no_data")
    expect_tile(tile("day", "20260604"), "empty", 0)
    for period in ("20260603", "20260605", "20260606", "20260611"):
        expect_tile(tile("day", period), "no_data")
    close_details(scope_button(declared))
    scope_button(market).click()
    check_calendar_stages(details_panel)
    close_details(scope_button(market))
    check_record_counts(page, root)
    this_year_months = [f"{today.year:04}{n:02}" for n in range(1, today.month)]
    this_month_days = [f"{current_month}{n:02}" for n in range(1, today.day + 1)]
    for scope in (market, events, calendar):
        expect(row(scope)).to_be_visible()
        levels = row(scope).locator("td[data-coverage-level]")
        assert levels.evaluate_all("items => items.map(cell => cell.dataset.coverageLevel)") == [
            "year", "month", "day",
        ]
        expect_periods(scope, "month", this_year_months)
        expect_periods(scope, "day", this_month_days)
    expect_periods(calendar, "year", [str(year) for year in range(2003, today.year)])
    check_group_buttons(row(calendar), details_panel)
    check_single_tick_caption(page, row(calendar), calendar)
    old = expect_cell(calendar, "year", "2003", "ready")
    gap = expect_cell(calendar, "year", "2004", "no_data")
    newer = expect_cell(calendar, "year", "2025", "missing")
    expect(newer).to_have_attribute("title", "2025 · 未下载")
    assert old.bounding_box()["x"] < gap.bounding_box()["x"] < newer.bounding_box()["x"]
    bars = {"ready": old, "missing": newer, "no_data": gap}
    expect_cell(calendar, "year", "2024", None)
    expect_cell(market, "year", "2024", None)
    expect_cell(market, "year", "2025", "no_data")
    if today.year == 2026:
        expect_cell(market, "month", "202602", None)
        expect_cell(market, "month", "202609", "no_data")
        expect_cell(market, "month", "202611", None)
        expect_cell(calendar, "month", "202603", "empty")
        expect_cell(calendar, "month", "202604", "ready")
    first_day = expect_cell(calendar, "day", current_month + "01", "ready")
    if today.day >= 2:
        second_day = expect_cell(calendar, "day", current_month + "02", "no_data")
    if today.day >= 3:
        bars["empty"] = expect_cell(calendar, "day", current_month + "03", "empty")
    calendar_days = timeline_cell(row(calendar), "day", today.strftime("%Y%m%d"))
    calendar_days.focus()
    calendar_days.press("Home")
    expect(first_day).to_be_focused()
    if today.day >= 2:
        first_day.press("ArrowRight")
        expect(second_day).to_be_focused()
        second_day.press("End")
        expect(calendar_days).to_be_focused()
    first_day.click()
    expect(tile("year", str(today.year))).to_have_attribute("aria-pressed", "true")
    expect(tile("month", current_month)).to_have_attribute("aria-pressed", "true")
    expect(tile("month", current_month)).to_have_attribute("data-data-status", "data")
    expect_archive(tile("month", current_month))
    expect(tile("day", current_month + "01")).to_have_attribute("aria-pressed", "true")
    expect_tile(tile("day", current_month + "01"), "data", 1, download="ready")
    month_end = monthrange(today.year, today.month)[1]
    expect_tile(tile("day", f"{current_month}{month_end:02}"), "no_data")
    close_details(first_day)
    if today.year == 2026:
        calendar_month = timeline_cell(row(calendar), "month", "202604")
        calendar_month.click()
        expect(tile("month", "202604")).to_have_attribute("aria-pressed", "true")
        expect_archive(tile("month", "202604"), "ready", 1)
        expect_archive(tile("month", "202603"), "empty", 0)
        close_details(calendar_month)
    event_year = expect_cell(events, "year", "2024", None)
    event_year.click()
    expect(tile("year", "2024")).to_have_attribute("aria-pressed", "true")
    close_details(event_year)
    page.screenshot(path=str(root / "matrix-all-scopes.png"), full_page=True)
    market_details = timeline_cell(row(market), "year", "2026") if today.year > 2026 else scope_button(market)
    market_details.click()
    expect(page.locator("#coverage-details:modal")).to_be_visible()
    expect(coverage.locator('[data-coverage-stage="year"] h3')).to_be_visible()
    expect_years(2024)
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "true")
    expect_archive(tile("year", "2026"))
    expect_archive(tile("year", "2025"), "no_data")
    tile("year", "2025").click()
    expect(tile("year", "2025")).to_have_attribute("aria-pressed", "true")
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "false")
    expect_archive(tile("month", "202501"), "no_data")
    tile("year", "2026").click()
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "true")
    expect(page.locator("#coverage-detail-total")).to_contain_text(re.compile(r"3\s*/\s*4"))
    expect_archive(tile("month", "202611"))
    expect(tile("month", "202611")).to_have_attribute("data-complete", "false")
    expect_archive(tile("month", "202609"), "no_data")
    tile("month", "202611").click()
    expect(details_panel.locator('[data-coverage-stage="month"] [data-coverage-completeness]')).to_have_text("缺 27 天")
    expect_tile(tile("day", "20261118"), "data", 3, download="ready")
    expect_tile(tile("day", "20261119"), "data", 1, download="missing")
    expect_tile(tile("day", "20261120"), "no_data")
    check_coverage_palette(details_panel, {"missing": tile("day", "20261119")}, bars)
    tile("day", "20261118").click()
    package_detail = page.locator("#package-detail")
    expect(package_detail).to_contain_text("2026-11-18")
    expect(package_detail.locator(".fact").filter(has_text="本地文件").locator("dd")).to_have_text("就绪")
    drawer = package_detail.bounding_box()
    outer = details_panel.bounding_box()
    x = drawer["x"] + drawer["width"] - 4
    assert x > outer["x"] + outer["width"]
    page.mouse.move(x, drawer["y"] + 10, steps=10)
    expect(details_panel).to_be_visible()
    page.keyboard.press("Escape")
    expect(package_detail).to_be_hidden()
    expect(page.locator("#coverage-details:modal")).to_be_visible()
    tile("day", "20261120").click()
    expect(page.locator("#coverage-day-detail")).to_have_text("2026-11-20")
    expect(page.locator("#package-detail")).to_be_hidden()
    page.screenshot(path=str(root / "mixed-year.png"))
    tile("month", "202602").click()
    expect_archive(tile("month", "202602"))
    for period in ("20260203", "20260205"):
        expect_tile(tile("day", period), "data", 3, download="ready")
    expect_tile(tile("day", "20260204"), "empty", 0)
    close_details(market_details)

    scope_button(events).click()
    expect(page.locator("#coverage-details:modal")).to_be_visible()
    expect(tile("year", "2026")).to_have_attribute("aria-pressed", "true")
    expect(page.locator("#coverage-selected-name")).to_have_text("xx / stock / finance / 事件更新")
    expect(coverage.locator("section[data-coverage-stage]")).to_have_count(3)
    tile("month", "202611").click()
    expect(tile("month", "202611")).to_have_attribute("aria-pressed", "true")
    expect_tile(tile("day", "20261103"), "data", 1, download="ready")
    page.screenshot(path=str(root / "sparse-events.png"))
    tile("day", "20261103").click()
    expect(page.locator("#package-detail")).to_contain_text("2026-11-03")
    page.locator("#close-package").click()
    tile("month", "202603").click()
    expect_tile(tile("day", "20260318"), "data", 1, download="ready")
    tile("year", "2024").click()
    expect(tile("year", "2024")).to_have_attribute("aria-pressed", "true")
    expect_archive(tile("year", "2024"))
    tile("month", "202404").click()
    expect_tile(tile("day", "20240415"), "data", 1, download="ready")
    tile("year", "2025").click()
    expect(tile("year", "2025")).to_have_attribute("aria-pressed", "true")
    expect_archive(tile("month", "202501"), "no_data")
    close_details(scope_button(events))
    calendar_days.click()
    expect_years(2003)
    expect(tile("day", today.strftime("%Y%m%d"))).to_have_attribute("aria-pressed", "true")
    expect_archive(tile("year", "2024"))
    expect(page.locator("#coverage-selected-name")).to_have_text("xx / market / calendar / daily")
    if today.year != 2026:
        tile("year", "2026").click()
    tile("month", "202602").click()
    expect_tile(tile("day", "20260203"), "data", 1, download="ready")
    expect_tile(tile("day", "20260205"), "data", 1, download="ready")
    expect_tile(tile("day", "20260204"), "no_data")
    close_details(calendar_days)
    page.set_viewport_size({"width": 390, "height": 844})
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    for cell in (old, calendar_days):
        cell.scroll_into_view_if_needed()
        expect(cell).to_be_in_viewport()
    page.screenshot(path=str(root / "coverage-matrix-mobile.png"), full_page=True)
    # A saved range from an earlier workbench session must not hide historical packages.
    page.evaluate(
        "key => localStorage.setItem(key, JSON.stringify({first_year:'2026',last_year:'2026'}))",
        f"fqdb:coverage:{root / 'SYNTHETIC-periods'}:{calendar}",
    )
    page.reload()
    expect(details_panel).to_be_hidden()
    expect(matrix.locator("tr[data-coverage-row]")).to_have_count(5)
    year_band = row(calendar).locator('[data-coverage-level="year"]')
    year_strip = year_band.locator(".coverage-timeline")
    ticks = year_band.locator(".coverage-timeline-range time:visible")
    assert year_strip.evaluate("el => el.scrollLeft > 0")
    expect(ticks.last).to_have_text(str(today.year - 1))
    assert int(ticks.first.inner_text()) > 2001
    check_timeline_caption(year_band)
    year_strip.evaluate("el => { el.scrollLeft = 0; }")
    expect(ticks.first).to_have_text("2001")
    check_timeline_caption(year_band)
    scope_button(calendar).click()
    expect_years(2003)
    assert check_year_layout(details_panel) > desktop_year_rows
    tile("year", "2003").click()
    expect(tile("year", "2003")).to_have_attribute("data-complete", "true")
    expect_archive(tile("year", "2003"), "ready", 1)
    expect_archive(tile("year", "2006"), "empty", 0)
    tile("month", "200305").click()
    expect(tile("month", "200305")).to_have_attribute("data-complete", "true")
    expect_archive(tile("month", "200305"), "ready", 1)
    expect_tile(tile("day", "20030514"), "data", 1, download="ready")
    days = details_panel.locator("[data-coverage-day]")
    expect(days).to_have_count(31)
    expect(details_panel.locator('[data-coverage-day][data-data-status="empty"]')).to_have_count(30)
    assert details_panel.evaluate("element => element.scrollWidth <= element.clientWidth")
    page.screenshot(path=str(root / "historical-period-mobile.png"))
    close_details(scope_button(calendar))


def check_daily_missing(page):
    card = page.locator(".metric-card").filter(has_text="最新日磁力链接")
    trigger = card.locator("#daily-missing-toggle")
    dialog = page.locator("#daily-missing-details")
    rows = dialog.locator("#daily-missing-list li[data-scope]")
    events = "xx/stock/finance/events"
    event_name = "xx / stock / finance / 事件更新"
    expect(card).to_contain_text("已录入 1 / 5")
    expect(card).not_to_contain_text(event_name)
    expect(trigger).to_have_text("缺 4")
    expect(trigger).to_have_attribute("aria-controls", "daily-missing-details")
    expect(dialog).to_be_hidden()
    trigger.press("Enter")
    expect(dialog).to_be_visible()
    expect(rows).to_have_count(4)
    event = rows.filter(has_text=event_name)
    expect(event).to_contain_text("事件更新")
    page.keyboard.press("Escape")
    expect(dialog).to_be_hidden()
    expect(trigger).to_be_focused()

    missing = [events]

    def update(summary):
        summary["latest_daily_magnets"].update(available=5 - len(missing), missing_scopes=missing)

    def respond(route):
        rewrite_overview(route, update)

    summary_url = "**/api/console/overview_status?**"
    refresh = page.get_by_role("button", name="校验本地数据", exact=True)
    page.route(summary_url, respond)
    try:
        refresh.click()
        expect(card).to_contain_text("已录入 4 / 5")
        expect(card).not_to_contain_text(event_name)
        expect(trigger).to_have_text("缺 1")
        trigger.click()
        expect(rows).to_have_count(1)
        expect(rows.first).to_have_attribute("data-scope", events)
        expect(dialog.locator("#daily-missing-search")).to_have_count(0)
        dialog.get_by_role("button", name="关闭", exact=True).click()
        expect(trigger).to_be_focused()

        missing.clear()
        refresh.click()
        expect(card).to_contain_text("已录入 5 / 5")
        expect(trigger).to_have_count(0)
    finally:
        page.unroute(summary_url, respond)
    refresh.click()
    expect(trigger).to_have_text("缺 4")


def check_daily_missing_batch(page):
    card = page.locator(".metric-card").filter(has_text="最新日磁力链接")
    trigger = card.locator("#daily-missing-toggle")
    dialog = page.locator("#daily-missing-details")
    rows = dialog.locator("#daily-missing-list li[data-scope]")

    def update(summary):
        template = next(row for row in summary["datasets"] if row["scope"] == "xx/stock/finance/events")
        scopes = []
        for n in range(1, 36):
            dataset = f"xx/synthetic/source-{n:02}"
            scope = f"{dataset}/events"
            scopes.append(scope)
            summary["datasets"].append(template | {
                "scope": scope, "dataset": dataset, "asset": "synthetic", "data_type": f"source-{n:02}",
                "name": f"合成缺项数据库 {n:02}",
            })
        summary["latest_daily_magnets"].update(available=5, expected=40, missing_scopes=scopes)
        summary["totals"]["registered"] = 40

    def respond(route):
        rewrite_overview(route, update)

    summary_url = "**/api/console/overview_status?**"
    refresh = page.get_by_role("button", name="校验本地数据", exact=True)
    page.route(summary_url, respond)
    try:
        refresh.click()
        expect(card).to_contain_text("已录入 5 / 40")
        expect(trigger).to_have_text("缺 35")
        expect(dialog).to_be_hidden()
        trigger.tap()
        expect(rows).to_have_count(30)
        pager = dialog.locator("#daily-missing-pager")
        pager.get_by_role("button", name="下一页", exact=True).tap()
        expect(rows).to_have_count(5)
        expect(rows.last).to_have_text("xx / synthetic / source-35 / 事件更新")
        dialog.locator("#daily-missing-search").fill("数据库 17")
        expect(rows).to_have_count(1)
        expect(rows.first).to_have_text("xx / synthetic / source-17 / 事件更新")
        assert dialog.evaluate("el => el.scrollWidth <= el.clientWidth + 1")
        dialog.get_by_role("button", name="关闭", exact=True).tap()
        expect(dialog).to_be_hidden()
    finally:
        page.unroute(summary_url, respond)
    refresh.click()
    expect(trigger).to_have_text("缺 4")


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
            browser = pw.chromium.launch(executable_path=os.getenv("FQDB_BROWSER_EXE"))
            page = browser.new_page(viewport={"width": 1366, "height": 900})
            errors = []
            boot_assets = set()

            def collect_boot_asset(request):
                path = urlsplit(request.url).path
                if path.startswith("/static/") and path.endswith((".js", ".css")):
                    boot_assets.add(path)

            page.on("pageerror", lambda exc: errors.append(str(exc)))
            page.on("request", collect_boot_asset)
            try:
                page.goto(addr)
                expect(page.locator("#fqdb-workbench")).to_have_attribute("data-vue-version", "3.5.13")
                expect(page.locator("[data-coverage-row]").first).to_be_visible()
                expect(page.get_by_text("下载活动", exact=True)).to_be_visible()
                page.remove_listener("request", collect_boot_asset)
                assert 3 <= len(boot_assets) <= 6, boot_assets
                assert all(path.startswith("/static/assets/") for path in boot_assets), boot_assets
                assert sum(path.endswith(".css") for path in boot_assets) == 1, boot_assets
                check_daily_missing(page)
                check_explicit_close(page)
                check_loading_retry_and_stale_response(page)
                check_calendar_remains_interactive_while_status_is_delayed(page)
                check_scope_removed_while_calendar_is_open(page)
                page.set_viewport_size({"width": 1440, "height": 1100})
                check_dialog_size(page)
                page.set_viewport_size({"width": 1366, "height": 900})
                check_boards(page, root)
                touch_page = browser.new_page(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True)
                touch_page.on("pageerror", lambda exc: errors.append(str(exc)))
                touch_page.goto(addr)
                check_daily_missing_batch(touch_page)
                check_dialog_size(touch_page, touch=True)
                check_touch(touch_page, root)
                touch_page.set_viewport_size({"width": 390, "height": 460})
                check_dialog_size(touch_page, touch=True, short=True)
                check_downloading_day(page, client)
                check_live_coverage_download(page)
                check_revision_download(browser, root)
                check_theme_toggle(page, touch_page, addr)
                assert not errors, errors
            finally:
                browser.close()
    finally:
        if client.endpoint():
            client.call("shutdown")


if __name__ == "__main__":
    main()
