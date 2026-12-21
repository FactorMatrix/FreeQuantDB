"""Chromium acceptance of magnet catalog discovery, audit and refresh.

Use an empty test root and the existing Playwright browser installation. This
script creates synthetic descriptors and one synthetic local Parquet file.
"""

import argparse
from contextlib import contextmanager
import csv
from datetime import date
import json
import os
from pathlib import Path
import re
from socketserver import BaseRequestHandler, TCPServer
from threading import Thread
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
from playwright.sync_api import expect, sync_playwright

os.environ["FQDB_AUTOSTART"] = "0"

from fqdb.catalog.magnet_manifest import SCHEMA_VERSION, dataset_path, package_path
from fqdb.demo import market_frame, market_schema
from fqdb.publish.paths import immutable_file
from fqdb.publish.publisher import Publisher
from fqdb.schema.market import market_fields
from fqdb.service.client import Client
from gateway_helpers import loopback_config
from fqdb.backend.repositories.metadata import Store
from fqdb.util import atomic_json


def dataset(name, fields, instrument, time):
    return {
        "schema_version": SCHEMA_VERSION,
        "name": name,
        "fields": fields,
        "instrument_column": instrument,
        "time_column": time,
    }


def package(first, last, size, magnet=None):
    body = {
        "start_date": first,
        "end_date": last,
        "rows": 1,
        "instruments": 1,
        "data_days": 1,
        "size_bytes": size,
        "daily_rows": {first: 1},
    }
    return body | ({"magnet": magnet} if magnet else {})


def prepare(root):
    client_root = root / "SYNTHETIC-client"
    mirror = root / "SYNTHETIC-mirror"
    config = loopback_config(client_root)
    config.update(sources=[str(mirror)])
    store = Store(client_root)
    days = ["2026-11-16", "2026-11-17"]
    symbols = ["510300.SH"]
    schema = market_schema("etf", days=days, symbols=symbols)
    store.register(schema)
    Publisher(store).publish(schema.id, "1d", market_frame("etf", "1d", days=days, symbols=symbols))
    local_scope = "xx/index/constituents/daily"
    local_path = package_path(local_scope, "20261118")
    local_file = client_root / "data" / local_path.removesuffix(".json")
    local_file.parent.mkdir(parents=True)
    pq.write_table(
        pa.table({"symbol": ["TEST"], "date": [date(2026, 11, 18)], "weight": [1.0]}),
        local_file,
    )
    atomic_json(
        client_root / "catalog" / dataset_path(local_scope),
        dataset("合成本地数据", ["symbol", "date", "weight"], "symbol", "date"),
    )
    atomic_json(
        client_root / "catalog" / local_path,
        package("2026-11-18", "2026-11-18", local_file.stat().st_size),
    )
    remote_scope = "cn/stock/base/1d"
    remote_index = dataset_path(remote_scope)
    remote_path = package_path(remote_scope, "202610")
    atomic_json(
        mirror / "index.json",
        {"schema_version": SCHEMA_VERSION, "datasets": [remote_index], "packages": [remote_path]},
    )
    atomic_json(
        mirror / remote_index,
        dataset("合成镜像行情", list(market_fields("1d")), "instrument", "trading_date"),
    )
    atomic_json(mirror / "labels.json", {
        "market": {"cn": "样本市场"}, "asset": {"stock": "样本股票"}, "frequency": {"1d": "样本日频"},
    })
    atomic_json(
        mirror / remote_path,
        package("2026-10-08", "2026-10-08", 1200, "magnet:?xt=urn:btih:" + "22" * 20)
        | {"start_date": "2026-10-01", "end_date": "2026-10-31"},
    )
    return Client(client_root), mirror, local_path, remote_path


@contextmanager
def refresh_failure(page, action, status, *, persistent=False):
    """Record each submit and status query while dropping the selected response."""
    calls = {"job_submit": [], "job_status": []}
    pattern = "**/api/action/job_*"

    def intercept(route):
        name = route.request.url.rsplit("/", 1)[-1]
        if name in calls:
            calls[name].append(route.request)
        if name == action and (persistent or len(calls[name]) == 1):
            if status == 503:
                return route.fulfill(status=status, json={"error": "synthetic private request detail"})
            return route.fulfill(status=status, content_type="text/plain", body="synthetic private request detail")
        return route.continue_()

    page.route(pattern, intercept)
    try:
        yield calls
    finally:
        page.unroute(pattern, intercept)


def check_empty_refresh(browser, root):
    # Consume the TLS ClientHello and close before sending a ServerHello.
    class DropTLS(BaseRequestHandler):
        def handle(self):
            self.request.recv(16384)

    with TCPServer(("127.0.0.1", 0), DropTLS) as mirror:
        server = Thread(target=mirror.serve_forever, daemon=True)
        server.start()
        config = loopback_config(root / "SYNTHETIC-empty")
        config.update(sources=[f"https://127.0.0.1:{mirror.server_address[1]}/test-private-path"])
        client = Client(config.root)
        page = browser.new_page()
        try:
            session = client.call("gateway_open")
            page.goto(client.endpoint()["url"] + "/?session=" + session["session_id"])
            page.get_by_role("button", name="更新磁力链接").click()
            output = page.locator("#catalog-refresh-result")
            expect(output.locator(".catalog-result-line")).to_contain_text("TLS 连接中断（EOF）。本地目录为空")
            expect(output.locator("details p")).to_have_text("读取或校验目录索引 index.json 时出错。")
            assert "test-private-path" not in output.text_content()
            page.screenshot(path=str(root / "09-empty-refresh.png"), full_page=True)
            refresh = page.get_by_role("button", name="更新磁力链接")
            with refresh_failure(page, "job_status", 503, persistent=True) as calls:
                refresh.click()
                expect(output).to_contain_text("同步作业已提交，暂时无法读取进度")
                expect(output).to_contain_text("查询同步进度时，网关返回 HTTP 503。")
                expect(output).not_to_contain_text("synthetic private request detail")
                assert len(calls["job_submit"]) == 1
                job_id = calls["job_submit"][0].response().json()["job_id"]
                assert [request.post_data_json["id"] for request in calls["job_status"]] == [job_id] * 3
            with refresh_failure(page, "job_submit", 400, persistent=True) as calls:
                refresh.click()
                expect(output).to_contain_text("暂时无法确认同步作业是否提交")
                expect(output).to_contain_text("提交同步作业时，网关返回 HTTP 400。")
                expect(output).not_to_contain_text("synthetic private request detail")
                assert len(calls["job_submit"]) == 1 and not calls["job_status"]
        finally:
            page.close()
            if client.endpoint():
                client.call("shutdown")
            mirror.shutdown()
            server.join()


def check_catalog_source(page, client, mirror):
    alternate = mirror.with_name("SYNTHETIC-alternate")
    missing = mirror.with_name("SYNTHETIC-missing-mirror")
    original_missing = missing.with_name("SYNTHETIC-source-before-edit")
    scope = "xx/bond/alternate/daily"
    index = dataset_path(scope)
    descriptor = package_path(scope, "20261118")
    atomic_json(alternate / "index.json", {"schema_version": SCHEMA_VERSION, "datasets": [index], "packages": [descriptor]})
    atomic_json(alternate / index, dataset("合成第二数据源", ["symbol", "date", "value"], "symbol", "date"))
    atomic_json(alternate / descriptor, package("2026-11-18", "2026-11-18", 1400, "magnet:?xt=urn:btih:" + "35" * 20))

    page.locator('.sidebar [data-page="datasets"]').click()
    expect(page.get_by_role("textbox", name="磁力链接源地址", exact=True)).to_have_count(0)
    page.locator('.sidebar [data-page="settings"]').click()
    page.locator('[data-settings-tab="sources"]').click()
    add = page.get_by_role("button", name="添加来源", exact=True)
    editor = page.locator("#catalog-source-editor")
    address = editor.get_by_role("textbox", name="磁力链接源地址", exact=True)
    save = editor.get_by_role("button", name="保存", exact=True)
    cancel = editor.get_by_role("button", name="取消", exact=True)

    def row(source):
        return page.locator(f"[data-catalog-source={json.dumps(str(source))}]")

    def action(source, name):
        return row(source).locator(f'[data-source-action="{name}"]')

    default_actions = ("refresh", "test", "edit", "remove")
    other_actions = (*default_actions, "default")

    def expect_actions(source, names):
        expect(row(source).get_by_text("更多", exact=True)).to_have_count(0)
        expect(row(source).locator("[data-source-action]")).to_have_count(len(names))
        for name in names:
            expect(action(source, name)).to_be_visible()

    def task_states():
        return [(item["id"], item["status"]) for item in client.get("/api/status")["tasks"]]

    expect(row(mirror).locator(".catalog-source-default")).to_have_text("默认")
    expect(editor).to_be_hidden()
    expect(add).to_have_count(1)
    expect_actions(mirror, default_actions)
    add.click()
    address.fill(str(missing))
    cancel.click()
    expect(editor).to_be_hidden()
    assert client.config.read()["sources"] == [str(mirror)]
    for source in (alternate, original_missing):
        add.click()
        expect(address).to_have_value("")
        address.fill(str(source))
        with page.expect_response("**/api/action/catalog_source_save") as saved:
            save.click()
        assert saved.value.ok and saved.value.request.post_data_json["source"] == str(source)
        expect(editor).to_be_hidden()
        expect_actions(source, other_actions)

    action(original_missing, "edit").click()
    expect(address).to_have_value(str(original_missing))
    address.fill(str(missing))
    cancel.click()
    expect(editor).to_be_hidden()
    expect(row(original_missing)).to_be_visible()
    assert client.config.read()["sources"] == [str(mirror), str(alternate), str(original_missing)]
    action(original_missing, "edit").click()
    expect(address).to_have_value(str(original_missing))
    address.fill(str(missing))
    with page.expect_response("**/api/action/catalog_source_save") as saved:
        save.click()
    assert saved.value.ok
    assert saved.value.request.post_data_json == {"source": str(missing), "previous": str(original_missing)}
    expect(editor).to_be_hidden()
    expect(row(original_missing)).to_have_count(0)
    expect(row(missing)).to_be_visible()
    configured = [str(mirror), str(alternate), str(missing)]
    assert client.config.read()["sources"] == configured
    catalog = client.config.root / "catalog"
    original = catalog / dataset_path("cn/stock/base/1d")
    original_bytes = original.read_bytes()
    tasks = task_states()
    assert not (catalog / index).exists()

    with page.expect_response("**/api/action/catalog_source_test") as tested:
        expect(action(alternate, "test")).to_have_text("测试链接")
        action(alternate, "test").click()
    assert tested.value.ok and tested.value.request.post_data_json == {"source": str(alternate)}
    assert tested.value.json()["datasets"] == tested.value.json()["packages"] == 1
    expect(row(alternate).locator("[data-source-result]")).to_have_text("链接正常 · 1 个数据集，1 个数据包")
    expect(action(alternate, "test")).to_be_visible()
    with page.expect_response("**/api/action/catalog_source_test") as tested:
        action(missing, "test").click()
    assert not tested.value.ok and tested.value.request.post_data_json == {"source": str(missing)}
    expect(row(missing).locator("[data-source-result]")).to_contain_text("测试链接失败")
    expect(row(alternate).locator("[data-source-result]")).to_have_text("链接正常 · 1 个数据集，1 个数据包")
    assert client.config.read()["sources"] == configured
    assert original.read_bytes() == original_bytes and not (catalog / index).exists()
    assert task_states() == tasks

    with page.expect_response("**/api/action/job_submit") as submitted:
        refresh = action(alternate, "refresh")
        expect(refresh).to_have_text("刷新")
        refresh.click()
    assert submitted.value.ok
    assert submitted.value.request.post_data_json == {"kind": "catalog_refresh", "args": {"source": str(alternate)}}
    expect(row(alternate).locator("[data-source-result]")).to_contain_text("目录已同步")
    assert (catalog / index).is_file() and original.read_bytes() == original_bytes
    assert client.config.read()["sources"] == configured and task_states() == tasks

    with page.expect_response("**/api/action/catalog_source_save") as saved:
        action(alternate, "default").click()
    assert saved.value.ok
    assert client.config.read()["sources"] == [str(alternate), str(mirror), str(missing)]
    expect(row(alternate).locator(".catalog-source-default")).to_have_text("默认")
    page.reload()
    expect(row(alternate).locator(".catalog-source-default")).to_have_text("默认")
    expect(page.locator("[data-catalog-source]")).to_have_count(3)
    page.set_viewport_size({"width": 390, "height": 844})
    assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
    for source, names in ((alternate, default_actions), (mirror, other_actions)):
        expect_actions(source, names)
        for name in names:
            assert action(source, name).evaluate("""el => {
                const rect = el.getBoundingClientRect();
                return rect.left >= 0 && rect.right <= innerWidth;
            }""")
    action(mirror, "edit").click()
    expect(address).to_have_value(str(mirror))
    cancel.click()
    expect(editor).to_be_hidden()
    expect(action(mirror, "edit")).to_be_focused()
    add.click()
    expect(address).to_be_visible()
    assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
    cancel.click()
    expect(editor).to_be_hidden()
    page.set_viewport_size({"width": 1440, "height": 1000})
    with page.expect_response("**/api/action/source_remove") as removed:
        action(missing, "remove").click()
    assert removed.value.ok
    expect(row(missing)).to_have_count(0)
    assert client.config.read()["sources"] == [str(alternate), str(mirror)]
    page.locator('.sidebar [data-page="datasets"]').click()
    rows = page.locator("#dataset-table tr[data-scope]")
    expect(rows).to_have_count(4)
    assert set(rows.evaluate_all("rows => rows.map(row => row.dataset.scope)")) == {
        "cn/stock/base/1d", "cn/etf/base/1d", "xx/index/constituents/daily", scope,
    }
    for row in rows.all():
        expect(row.locator("[data-subscribe]")).to_have_text("订阅")
        expect(row.locator("[data-download]")).to_have_text("下载")
    dialog = page.locator("#download-dialog")
    expect(dialog).to_be_hidden()
    local = page.locator('#dataset-table tr[data-scope="xx/index/constituents/daily"]')
    expect(local.locator("[data-tasks], [data-task], .scope-task-history")).to_have_count(0)
    expect(local.locator("[data-delete-local]")).to_be_visible()
    assert local.evaluate("""row => {
        const viewport = row.closest('.table-scroll').getBoundingClientRect();
        const subscription = row.querySelector('.scope-subscription-start').getBoundingClientRect();
        const actions = row.querySelector('.catalog-transfer-cell').getBoundingClientRect();
        return subscription.right <= actions.left + 1 && actions.right <= viewport.right + 1;
    }"""), "Desktop subscription and operation columns should fit side by side"
    for width in (1440, 390):
        page.set_viewport_size({"width": width, "height": 844})
        cells = page.locator("#dataset-table th, #dataset-table td")
        assert cells.evaluate_all("cells => cells.every(cell => getComputedStyle(cell).textAlign === 'left')"), width
        assert rows.evaluate_all("""rows => rows.every(row => {
            const cell = row.querySelector('.catalog-transfer-cell');
            const actions = cell.querySelector('.dataset-transfer-actions');
            const buttons = [...actions.querySelectorAll('button')].filter(button => button.getClientRects().length);
            const column = cell.getBoundingClientRect();
            const first = buttons[0].getBoundingClientRect(), last = buttons.at(-1).getBoundingClientRect();
            const start = column.left + parseFloat(getComputedStyle(cell).paddingLeft);
            return Math.abs(first.left - start) <= 1
                && first.left >= 0 && last.right <= Math.min(column.right, innerWidth) + 1;
        })"""), f"Dataset actions should start at the column inset and fit at {width}px"
        assert local.evaluate("""row => {
            const rect = selector => row.querySelector(selector).getBoundingClientRect();
            const name = rect('[data-open-dataset]');
            const remove = rect('[data-delete-local]');
            const subscribe = rect('[data-subscribe]');
            const download = rect('[data-download]');
            return name.right <= remove.left && remove.right <= subscribe.left &&
                subscribe.right <= download.left && download.right <= innerWidth;
        }""")
    assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
    local.locator("[data-download]").click()
    expect(dialog).to_be_visible()
    with page.expect_response("**/api/console/plan") as preview:
        dialog.locator("#plan").click()
    assert preview.value.ok
    requested = preview.value.request.post_data_json
    assert (requested["dataset"], requested["frequency"]) == ("xx/index/constituents", "daily")
    dialog.locator("#close-download").click()
    expect(dialog).to_be_hidden()
    expect(local.locator("[data-download]")).to_be_focused()
    page.set_viewport_size({"width": 1440, "height": 1000})


def check_dataset_actions(page):
    table = page.locator("#dataset-table tbody")
    expect(table.locator("[data-subscribe]")).to_have_count(2)
    expect(table.locator("[data-download]")).to_have_count(2)
    dataset_id, frequency = "cn/etf/base", "1d"
    dataset_scope = f"{dataset_id}/{frequency}"
    etf = table.locator(f'tr[data-scope="{dataset_scope}"]')
    dataset_name = etf.locator("[data-open-dataset]").inner_text()
    download = etf.get_by_role("button", name="下载", exact=True)
    plan = page.locator("#download-dialog")
    download.click()
    expect(plan.locator("#download-scope")).to_contain_text(dataset_name)
    plan.get_by_role("button", name="单日", exact=True).click()
    day = "2026-11-16"
    plan.get_by_label("日期").fill(day)
    with page.expect_response("**/api/console/plan") as preview:
        plan.get_by_role("button", name="预览下载计划").click()
    assert preview.value.ok
    request = preview.value.request.post_data_json
    assert (request["dataset"], request["frequency"]) == (dataset_id, frequency)
    assert request["start_date"] == request["end_date"] == day
    expect(plan.locator("#download-plan")).to_contain_text("本地已就绪")
    expect(plan.locator("#sync")).to_be_disabled()
    plan.get_by_role("button", name="关闭", exact=True).click()
    expect(download).to_be_focused()

    editor = page.locator("#subscription-editor")
    etf.get_by_role("button", name="订阅", exact=True).click()
    expect(editor).to_have_attribute("data-scope", dataset_scope)
    expect(editor.locator("#subscription-scope")).to_contain_text(dataset_name)
    with page.expect_response("**/api/action/subscribe") as saved:
        editor.get_by_role("button", name="保存订阅").click()
    assert saved.value.ok
    request = saved.value.request.post_data_json
    assert (request["dataset"], request["frequency"]) == (dataset_id, frequency)
    expect(editor).to_be_hidden()
    expect(etf.locator("[data-subscribe].is-subscribed")).to_have_text("已订阅")

    expect(etf.locator(".scope-subscription-start")).to_contain_text("跟进新发布")
    etf.locator("[data-subscribe].is-subscribed").click()
    editor.get_by_role("button", name="停用", exact=True).click()
    expect(editor.get_by_role("button", name="启用", exact=True)).to_be_visible()
    editor.get_by_role("button", name="关闭", exact=True).click()
    expect(etf.locator("[data-subscribe]:not(.is-subscribed)")).to_have_text("订阅")
    expect(etf.locator(".scope-subscription-start")).to_contain_text("已停用")


def check_dataset_management_tree(page):
    tree = page.locator("#dataset-tree")
    table = page.locator("#dataset-table")
    rows = table.locator("tr[data-scope]")
    stock = table.locator('[data-scope="cn/stock/base/1d"]')
    etf = table.locator('[data-scope="cn/etf/base/1d"]')

    def select(path):
        button = tree.locator(f'[data-catalog-select="{path}"]')
        button.click()
        expect(button).to_have_attribute("aria-pressed", "true")

    page.locator('[data-dataset-status=""]').click()
    expect(rows).to_have_count(3)
    for name in ("本地最新记录", "磁力数据最新记录", "订阅情况"):
        expect(table.get_by_role("columnheader", name=name, exact=True)).to_be_visible()
    assert tree.bounding_box()["x"] < table.bounding_box()["x"]
    expect(tree.locator('[data-catalog-select="cn"]')).to_have_text("样本市场")
    select("cn")
    expect(rows).to_have_count(2)
    expect(tree.locator('[data-catalog-select="cn/stock"]')).to_have_text("样本股票")
    expect(tree.locator('[data-catalog-select="cn/etf"]')).to_have_text("etf")
    select("cn/stock")
    expect(rows).to_have_count(1)
    expect(stock).to_be_visible()
    expect(stock.locator(".scope-transfer-coverage")).to_have_text("—")
    expect(stock).to_contain_text("2026-10-08")
    expect(stock.locator("[data-tasks], [data-task], .scope-task-history")).to_have_count(0)

    select("cn/etf")
    expect(rows).to_have_count(1)
    select("cn/etf/base")
    select("cn/etf/base/1d")
    expect(etf).to_be_visible()
    expect(etf.locator(".scope-transfer-coverage")).to_contain_text("2026-11-16 至 2026-11-17")
    expect(etf.locator("[data-tasks], [data-task], .scope-task-history")).to_have_count(0)
    page.set_viewport_size({"width": 390, "height": 844})
    assert tree.bounding_box()["y"] < table.bounding_box()["y"]
    assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
    editor = page.locator("#subscription-editor")
    etf.get_by_role("button", name="订阅", exact=True).click()
    expect(editor).to_have_attribute("data-scope", "cn/etf/base/1d")
    editor.get_by_role("button", name="关闭", exact=True).click()
    plan = page.locator("#download-dialog")
    etf.get_by_role("button", name="下载", exact=True).click()
    expect(plan.locator("#download-scope")).to_have_text("cn / etf / base / 1d")
    plan.get_by_role("button", name="关闭", exact=True).click()
    page.set_viewport_size({"width": 1440, "height": 1000})

    select("")
    expect(rows).to_have_count(3)
    page.locator('[data-open-dataset="cn/stock/base"]').click()
    page.locator("#catalog-year").select_option("2026")
    page.get_by_role("button", name="10 月", exact=True).click()
    opener = page.get_by_role("button", name="批量下载", exact=True)
    route = page.url
    opener.click()
    expect(plan.locator("#download-scope")).to_contain_text("样本市场 / 样本股票 / base / 样本日频")
    expect(plan.locator('[name="year"]')).to_have_value("2026")
    expect(plan.locator('[name="month"]')).to_have_value("10")
    expect(page).to_have_url(route)
    plan.get_by_role("button", name="关闭", exact=True).click()
    expect(opener).to_be_focused()


def check_delete_local_data(page, client, other_catalog_path):
    root = client.config.root
    first, second = [entry for entry, _ in Store(root).active("cn/etf/base", "1d")]
    catalog = root / "catalog" / package_path("cn/etf/base/1d", first.period)
    local_file = root / first.file
    other_file = root / "data" / other_catalog_path.removesuffix(".json")
    before_catalog = catalog.read_bytes()
    other_bytes = other_file.read_bytes()
    page.locator('.sidebar [data-page="datasets"]').click()
    row = page.locator('#dataset-table tr[data-scope="cn/etf/base/1d"]')
    trigger = row.get_by_role("button", name="删除本地数据", exact=True)
    expect(trigger).to_have_text("删除")
    expect(row.locator("[data-delete-local], [data-subscribe], [data-download]").first).to_have_text("删除")
    dialog = page.locator("#delete-local-dialog")
    confirm = dialog.locator("#delete-local-confirm")
    with page.expect_response("**/api/action/local_delete_preview") as shown:
        trigger.click()
    assert shown.value.ok
    expect(dialog).to_be_visible()
    expect(confirm).to_be_disabled()
    expect(dialog.locator('input[name="package"]')).to_have_count(2)
    dialog.locator("#delete-local-close").click()
    expect(dialog).to_be_hidden()
    assert local_file.is_file() and immutable_file(root, first).is_file()

    with page.expect_response("**/api/action/local_delete_preview") as reopened:
        trigger.click()
    assert reopened.value.ok
    entries = reopened.value.json()["items"]
    selected = next(i for i, item in enumerate(entries) if item["period"] == first.period)
    dialog.locator('input[name="package"]').nth(selected).check()
    expect(confirm).to_be_enabled()
    with page.expect_response("**/api/action/local_delete") as removed:
        confirm.click()
    assert removed.value.ok and removed.value.json()["deleted"] == 1
    expect(dialog).to_be_hidden()
    coverage = row.locator(".scope-transfer-coverage")
    expect(coverage).to_contain_text(second.trading_date)
    expect(coverage).not_to_contain_text(first.trading_date)
    assert not local_file.exists() and not immutable_file(root, first).exists()
    assert (root / second.file).is_file() and other_file.read_bytes() == other_bytes
    assert catalog.read_bytes() == before_catalog


def check_download_management(page, client, task_id):
    store = Store(client.config.root)
    completed = next(entry for entry, _ in store.active("cn/etf/base", "1d"))
    completed_id = store._storage("storage.task_enqueue", id=completed.info_hash, entry=completed.to_dict(), kind="day")
    store._storage("storage.task_set", id=completed_id, values={"status": "complete", "progress": 1})

    page.locator('.sidebar [data-page="overview"]').click()
    page.get_by_role("button", name="查看任务 →").click()
    queue = page.locator("#download-queue")
    expect(queue.locator("[data-task-id]")).to_have_count(2)
    task = queue.locator(f'[data-task-id="{task_id}"]')
    finished = queue.locator(f'[data-task-id="{completed_id}"]')
    expect(task).to_contain_text("2026-10")
    expect(task.get_by_role("progressbar", name="下载进度")).to_be_visible()
    expect(finished).to_contain_text("100%")
    expect(finished.locator("[data-operation]")).to_have_count(1)
    expect(finished.get_by_role("button", name="删除记录", exact=True)).to_be_visible()
    scopes = queue.locator("#download-queue-scope")
    scopes.select_option("cn/etf/base/1d")
    expect(finished).to_be_visible()
    expect(task).to_have_count(0)
    scopes.select_option("")
    expect(task).to_be_visible()

    page.set_viewport_size({"width": 390, "height": 844})
    expect(task.get_by_role("button", name="暂停", exact=True)).to_be_visible()
    assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
    page.set_viewport_size({"width": 1440, "height": 1000})

    def select(state):
        queue.locator(f'[data-download-filter="{state}"]').click()

    def operation(name):
        with page.expect_response("**/api/action/task") as changed:
            task.locator(f'[data-task="{task_id}"][data-operation="{name}"]').click()
        response = changed.value
        assert response.ok, response.text()
        assert response.request.post_data_json == {"id": task_id, "operation": name}
        return response.json()["status"]

    select("complete")
    expect(finished).to_be_visible()
    expect(task).to_have_count(0)
    select("active")
    expect(task).to_be_visible()
    expect(finished).to_have_count(0)
    assert operation("pause") == "paused"
    expect(task.locator('[data-operation="resume"]')).to_be_visible()
    assert operation("resume") == "queued"
    expect(task.locator('[data-operation="cancel"]')).to_be_visible()
    assert operation("cancel") == "cancelled"

    select("cancelled")
    expect(task.locator('[data-operation="retry"]')).to_be_visible()
    assert operation("retry") == "queued"
    select("active")
    assert operation("cancel") == "cancelled"
    expect(task).to_have_count(0)

    page.locator('.sidebar [data-page="overview"]').click()
    attention = page.get_by_role("region", name="需要处理")
    expect(attention).to_have_count(0)
    page.locator('.sidebar [data-page="jobs"]').click()
    expect(queue).to_be_visible()
    store._storage("storage.task_set", id=task_id, values={"status": "failed", "reason": "no_metadata_peers"})
    page.locator('.sidebar [data-page="overview"]').click()
    expect(attention.get_by_role("button")).to_have_count(1)
    attention.get_by_role("button", name="下载失败 1", exact=True).click()
    expect(page.locator('.sidebar [data-page="jobs"]')).to_have_attribute("aria-current", "page")
    expect(queue.locator('[data-download-filter="failed"]')).to_have_attribute("aria-pressed", "true")
    expect(task).to_have_attribute("data-task-status", "failed")
    expect(finished).to_have_count(0)
    store._storage("storage.task_set", id=task_id, values={"status": "cancelled", "reason": None})

    select("all")
    page.once("dialog", lambda dialog: dialog.accept())
    with page.expect_response("**/api/action/task_history_remove") as removed:
        finished.get_by_role("button", name="删除记录", exact=True).click()
    assert removed.value.ok and removed.value.json()["removed"] == 1
    expect(finished).to_have_count(0)
    expect(task).to_be_visible()
    assert store._storage("storage.task_get", id=completed_id)["status"] == "complete"
    assert (store.root / completed.file).is_file()

    page.once("dialog", lambda dialog: dialog.accept())
    with page.expect_response("**/api/action/task_history_clear") as cleared:
        queue.get_by_role("button", name="清空已结束记录", exact=True).click()
    assert cleared.value.ok and cleared.value.json()["removed"] == 1
    expect(task).to_have_count(0)
    assert store._storage("storage.task_get", id=task_id)["status"] == "cancelled"
    queue.get_by_role("link", name="发起下载", exact=True).click()
    expect(page.locator('.sidebar [data-page="datasets"]')).to_have_attribute("aria-current", "page")


def check_query_catalog_tree(page):
    tree = page.locator("#query-catalog-tree")
    scope = page.locator("#query-scope")
    etf = tree.locator('[data-catalog-select="cn/etf/base/1d"]')
    stock = tree.locator('[data-catalog-select="cn/stock/base/1d"]')
    query = page.locator("#query-form")
    expect(tree).to_be_visible()
    expect(page.locator("#context")).to_be_hidden()
    expect(etf).to_have_attribute("aria-pressed", "true")
    expect(etf).to_have_text("1d")
    expect(query.locator('[name="start"]')).to_have_value("2026-11-16")
    expect(query.locator('[name="end"]')).to_have_value("2026-11-16")
    assert tree.bounding_box()["x"] < scope.bounding_box()["x"]

    initial_url = page.url
    requests = []

    def capture_query(request):
        if urlsplit(request.url).path == "/api/query":
            requests.append(request.post_data_json)

    page.on("request", capture_query)
    try:
        stock_branch = tree.locator('[data-catalog-toggle="cn/stock"]')
        expect(stock_branch).to_have_attribute("aria-expanded", "false")
        stock_branch.press("Enter")
        expect(stock_branch).to_have_attribute("aria-expanded", "true")
        tree.locator('[data-catalog-toggle="cn/stock/base"]').click()
        expect(stock).to_be_visible()
        expect(stock).to_have_text("样本日频")
        expect(etf).to_have_attribute("aria-pressed", "true")
        expect(page.locator("#query-table")).to_contain_text("510300.SH")
        assert page.url == initial_url and not requests

        with page.expect_response(lambda response: urlsplit(response.url).path == "/api/console/dataset") as selected:
            stock.click()
        assert selected.value.ok
        assert parse_qs(urlsplit(selected.value.url).query) == {"dataset": ["cn/stock/base"], "frequency": ["1d"]}
        expect(stock).to_have_attribute("aria-pressed", "true")
        expect(scope).to_contain_text("样本市场 / 样本股票 / base / 样本日频")
        expect(page.get_by_text("暂无本地数据", exact=True)).to_be_visible()
        expect(query).to_have_count(0)
        assert not requests

        page.set_viewport_size({"width": 390, "height": 844})
        assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
        assert tree.bounding_box()["y"] < scope.bounding_box()["y"]
        for branch in ("cn", "cn/etf", "cn/etf/base"):
            toggle = tree.locator(f'[data-catalog-toggle="{branch}"]')
            if toggle.get_attribute("aria-expanded") == "false":
                toggle.click()
        with page.expect_response("**/api/query") as result:
            etf.click()
        assert result.value.ok and len(requests) == 1
        assert (requests[0]["dataset"], requests[0]["frequency"]) == ("cn/etf/base", "1d")
        expect(etf).to_have_attribute("aria-pressed", "true")
        expect(page.locator("#query-table")).to_contain_text("510300.SH")
        expect(page.locator("#csv")).to_be_enabled()
    finally:
        page.remove_listener("request", capture_query)
        page.set_viewport_size({"width": 1440, "height": 1000})


def check_query_instruments(browser, root):
    config = loopback_config(root / "SYNTHETIC-query-instruments")
    store = Store(config.root)
    days = ["2026-11-16", "2026-11-17"]
    sh_matches = ["510330.SH", "510331.SH", "510332.SH"]
    sz_matches = ["159901.SZ", "159915.SZ"]
    extra_symbols = [f"{code:06}.SH" for code in range(510100, 510205)]
    late_symbol = "588999.SH"
    symbols = sz_matches + extra_symbols + sh_matches + [late_symbol]
    schema = market_schema("etf", days=days, symbols=symbols)
    store.register(schema)
    Publisher(store).publish(schema.id, "1d", market_frame("etf", "1d", days=days, symbols=symbols))
    client = Client(config.root)
    page = browser.new_page(viewport={"width": 1366, "height": 900})
    errors = []
    requests = []
    lookups = []
    page.on("pageerror", lambda error: errors.append(str(error)))

    def capture_query(request):
        url = urlsplit(request.url)
        if url.path == "/api/query":
            requests.append(request.post_data_json)
        elif url.path == "/api/console/instruments":
            lookups.append(parse_qs(url.query))

    try:
        session = client.call("gateway_open")
        entry = client.endpoint()["url"] + "/?session=" + session["session_id"]
        page.goto(entry)
        page.on("request", capture_query)
        with page.expect_response("**/api/query") as preview:
            page.locator('.sidebar [data-page="query"]').click()
        input_box = page.get_by_role("combobox", name="查询标的")
        expect(input_box).to_have_value("")
        assert preview.value.ok, preview.value.text()
        assert len(requests) == 1 and not lookups
        first_request = requests[0]
        page_size = first_request["limit"]
        assert 0 < page_size < len(symbols)
        assert first_request["instruments"] == [] and first_request["offset"] == 0
        assert first_request["start_date"] == first_request["end_date"] == days[-1]
        first = preview.value.json()
        assert len(first["records"]) == first["next_offset"] == page_size
        assert all(record["trading_date"][:10] == days[-1] for record in first["records"])
        table = page.locator("#query-table")
        expect(table.locator("tbody tr")).to_have_count(page_size)

        with page.expect_response("**/api/query") as next_page:
            page.locator("#next").click()
        assert next_page.value.ok, next_page.value.text()
        second_request = requests[-1]
        assert second_request["instruments"] == [] and second_request["offset"] == page_size
        second = next_page.value.json()["records"]
        second_codes = [record["instrument"] for record in second]
        assert len(second_codes) == min(page_size, len(symbols) - page_size)
        assert set(second_codes).isdisjoint(record["instrument"] for record in first["records"])
        expect(table.get_by_role("cell", name=second_codes[0], exact=True)).to_be_visible()
        with page.expect_response("**/api/query") as export, page.expect_download() as download:
            page.locator("#csv").click()
        assert export.value.ok and export.value.request.post_data_json == (second_request | {"export": True})
        with download.value.path().open(encoding="utf-8", newline="") as file:
            assert [row["instrument"] for row in csv.DictReader(file)] == second_codes
        requests.clear()

        popup = page.get_by_role("listbox")
        options = popup.get_by_role("option")
        toggle = page.locator("#query-instrument-toggle")
        expect(input_box).to_have_attribute("aria-autocomplete", "list")
        expect(input_box).to_have_attribute("aria-expanded", "false")
        expect(toggle).to_have_accessible_name("展开标的列表")
        toggle.click()
        expect(popup).to_be_visible()
        expect(toggle).to_have_accessible_name("收起标的列表")
        toggle.click()
        expect(popup).to_be_hidden()
        expect(input_box).to_have_attribute("aria-expanded", "false")
        page.locator("#query-start").focus()
        input_box.focus()
        expect(input_box).to_have_attribute("aria-expanded", "true")

        input_box.fill("1033")
        expect(input_box).to_have_attribute("aria-expanded", "true")
        expect(options).to_have_text(sh_matches)
        assert input_box.get_attribute("aria-controls") == popup.get_attribute("id")
        input_box.press("Escape")
        expect(input_box).to_have_attribute("aria-expanded", "false")
        expect(input_box).to_have_value("1033")
        expect(popup).to_be_hidden()

        input_box.fill("not-an-instrument")
        expect(options).to_have_count(0)
        input_box.fill("8999.sH")
        expect(options).to_have_text([late_symbol])
        input_box.fill("033")
        expect(options).to_have_text(sh_matches)

        def current_option():
            active = input_box.get_attribute("aria-activedescendant")
            assert active
            option = popup.locator(f'[id="{active}"]')
            expect(option).to_have_attribute("aria-selected", "true")
            return option.inner_text()

        input_box.press("ArrowDown")
        selected = current_option()
        input_box.press("ArrowDown")
        assert current_option() != selected
        input_box.press("ArrowUp")
        assert current_option() == selected
        input_box.press("Enter")
        expect(input_box).to_have_value(selected)
        expect(input_box).to_be_focused()
        expect(popup).to_be_hidden()
        expect(input_box).to_have_attribute("aria-expanded", "false")
        assert not input_box.get_attribute("aria-activedescendant")
        assert not requests

        page.set_viewport_size({"width": 390, "height": 844})
        input_box.fill(f"sZ，{selected}")
        input_box.press("Home")
        page.keyboard.insert_text(".")
        expect(input_box).to_have_value(f".sZ，{selected}")
        expect(options).to_have_text(sz_matches)
        popup.scroll_into_view_if_needed()
        bounds = popup.bounding_box()
        assert bounds and 0 <= bounds["x"] and bounds["x"] + bounds["width"] <= 390, bounds
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth + 1")
        popup.get_by_role("option", name="159915.SZ", exact=True).click()
        expect(popup).to_be_hidden()
        expect(input_box).to_have_attribute("aria-expanded", "false")
        chosen = ["159915.SZ", selected]
        assert [value.strip() for value in re.split("[,，]", input_box.input_value())] == chosen
        assert not requests

        with page.expect_response("**/api/query") as query:
            page.locator('#query-form button[type="submit"]').click()
        assert query.value.ok, query.value.text()
        assert [request["instruments"] for request in requests] == [chosen]
        assert lookups == [{"dataset": ["cn/etf/base"], "frequency": ["1d"]}]
        expect(table.locator("tbody tr")).to_have_count(2)
        for symbol in chosen:
            expect(table.get_by_role("cell", name=symbol, exact=True)).to_be_visible()

        input_box.fill("")
        with page.expect_response("**/api/query") as cleared:
            page.locator('#query-form button[type="submit"]').click()
        assert cleared.value.ok, cleared.value.text()
        assert requests[-1]["instruments"] == [] and requests[-1]["offset"] == 0
        expect(table.locator("tbody tr")).to_have_count(page_size)

        page.locator('.sidebar [data-page="datasets"]').click()
        page.locator(f'[data-open-dataset="{schema.id}"]').click()
        earlier = package_path(f"{schema.id}/1d", days[0].replace("-", ""))
        page.locator(f'#distribution-table [data-package="{earlier}"]').click()
        with page.expect_response("**/api/query") as packaged:
            page.locator("#package-query").click()
        assert packaged.value.ok, packaged.value.text()
        assert requests[-1]["instruments"] == [] and requests[-1]["offset"] == 0
        assert requests[-1]["start_date"] == requests[-1]["end_date"] == days[0]
        assert all(record["trading_date"][:10] == days[0] for record in packaged.value.json()["records"])
        expect(input_box).to_have_value("")
        expect(table.locator("tbody tr")).to_have_count(page_size)
        assert not errors, errors
    finally:
        page.close()
        if client.endpoint():
            client.call("shutdown")


def check_catalog_tree(browser, root):
    client_root = root / "SYNTHETIC-catalog-tree"
    loopback_config(client_root)
    atomic_json(client_root / "catalog" / "labels.json", {
        "market": {"cn": "中国", "xx": "样本境外市场"},
        "asset": {"etf": "ETF", "stock": "股票"},
        "data_type": {"base": "基础行情", "nav": "基金净值"},
        "frequency": {"1d": "日线", "1m": "分钟线"},
    })
    scopes = {
        "cn/etf/base/1d": "合成基金日线",
        "cn/etf/base/1m": "合成基金分钟",
        "cn/etf/nav/1d": "合成基金净值",
        "cn/index/base/1d": "合成指数行情",
        "xx/stock/base/1d": "合成境外股票",
    }
    for scope, name in scopes.items():
        atomic_json(client_root / "catalog" / dataset_path(scope), dataset(name, ["id", "date"], "id", "date"))
        atomic_json(
            client_root / "catalog" / package_path(scope, "20251008"),
            package("2025-10-08", "2025-10-08", 1200),
        )
    client = Client(client_root)
    page = browser.new_page(viewport={"width": 1440, "height": 1000})
    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))

    def select(tree, path):
        button = tree.locator(f'[data-catalog-select="{path}"]')
        button.click()
        expect(button).to_have_attribute("aria-pressed", "true")

    try:
        session = client.call("gateway_open")
        entry = client.endpoint()["url"] + "/?session=" + session["session_id"]
        page.goto(entry)
        coverage_tree = page.locator("#coverage-catalog-tree")
        coverage = page.locator("#coverage-matrix-wrap")
        coverage_rows = coverage.locator("[data-coverage-row]")
        expect(coverage_rows).to_have_count(5)
        assert coverage_tree.bounding_box()["x"] < coverage.bounding_box()["x"]
        market_toggle = coverage_tree.locator('[data-catalog-toggle="cn"]')
        if market_toggle.get_attribute("aria-expanded") == "true":
            market_toggle.press("Enter")
            expect(market_toggle).to_have_attribute("aria-expanded", "false")
        market_toggle.press("Enter")
        expect(market_toggle).to_have_attribute("aria-expanded", "true")
        expect(coverage_rows).to_have_count(5)
        select(coverage_tree, "cn")
        expect(coverage_rows).to_have_count(4)
        select(coverage_tree, "cn/etf")
        expect(coverage_rows).to_have_count(3)
        select(coverage_tree, "cn/etf/base")
        expect(coverage_rows).to_have_count(2)
        select(coverage_tree, "cn/etf/base/1m")
        expect(coverage_rows).to_have_count(1)
        expect(page.locator("#coverage-total")).to_contain_text("1 个数据范围")
        details_button = coverage.locator('[data-coverage-select="cn/etf/base/1m"]')
        details_button.click()
        details = page.locator("#coverage-details")
        expect(details).to_be_visible()
        expect(details.locator("#coverage-selected-name")).to_have_text("中国 / ETF / 基础行情 / 分钟线")
        details.get_by_role("button", name="关闭", exact=True).click()
        expect(details_button).to_be_focused()
        select(coverage_tree, "xx")
        expect(coverage_rows).to_have_count(1)
        expect(coverage_rows).to_have_attribute("data-coverage-row", "xx/stock/base/1d")
        select(coverage_tree, "")
        expect(coverage_rows).to_have_count(5)

        page.locator('.sidebar [data-page="datasets"]').click()
        dataset_tree = page.locator("#dataset-tree")
        table = page.locator("#dataset-table")
        rows = table.locator("tbody tr[data-scope]")
        expect(rows).to_have_count(5)
        assert dataset_tree.bounding_box()["x"] < table.bounding_box()["x"]
        select(dataset_tree, "cn")
        select(dataset_tree, "cn/etf")
        expect(rows).to_have_count(3)
        page.locator("#dataset-search").fill("分钟")
        expect(rows).to_have_count(1)
        expect(rows).to_have_attribute("data-scope", "cn/etf/base/1m")
        page.locator("#dataset-search").fill("境外")
        expect(page.locator("#dataset-count")).to_have_text("0 个数据范围")
        select(dataset_tree, "")
        expect(rows).to_have_count(1)
        expect(rows).to_have_attribute("data-scope", "xx/stock/base/1d")
        page.locator("#dataset-search").fill("")
        expect(rows).to_have_count(5)

        page.set_viewport_size({"width": 390, "height": 844})
        select(dataset_tree, "cn")
        select(dataset_tree, "cn/etf")
        select(dataset_tree, "cn/etf/base")
        page.locator("#frequency-filter").select_option("1m")
        expect(rows).to_have_count(1)
        expect(rows).to_have_attribute("data-scope", "cn/etf/base/1m")
        assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
        for action in ("订阅", "下载"):
            button = rows.get_by_role("button", name=action, exact=True)
            box = button.bounding_box()
            assert 0 <= box["x"] and box["x"] + box["width"] <= 390
        rows.get_by_role("button", name="下载", exact=True).click()
        expect(page.locator("#download-scope")).to_have_text("中国 / ETF / 基础行情 / 分钟线")
        page.locator("#download-dialog").get_by_role("button", name="关闭", exact=True).click()
        rows.get_by_role("button", name="订阅", exact=True).click()
        expect(page.locator("#subscription-editor")).to_have_attribute("data-scope", "cn/etf/base/1m")
        page.locator("#subscription-editor").get_by_role("button", name="关闭", exact=True).click()
        select(dataset_tree, "xx")
        expect(rows).to_have_count(1)
        expect(rows).to_have_attribute("data-scope", "xx/stock/base/1d")
        page.locator('.sidebar [data-page="overview"]').click()
        select(coverage_tree, "xx")
        expect(coverage_rows).to_have_count(1)
        assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
        assert not errors, errors
    finally:
        page.close()
        if client.endpoint():
            client.call("shutdown")


def check_overview_snapshot(browser, client, data):
    page = browser.new_page()
    entry = client.endpoint()["url"] + "/"
    data = {key: value for key, value in data.items() if key != "snapshot"}
    snapshot = {"state": "refreshing", "generation": None, "request": 1, "completed": 0,
                "updated_at": None, "error": None}
    activity = {"ids": [], "failed": 0}
    reads = []
    status_reads = []
    refreshes = []
    redundant = []
    gateway_calls = []
    modules = set()
    published = data["totals"]["published"]
    offline = False

    def summary(route):
        reads.append(route.request.url)
        route.fulfill(json={"datasets": [], "snapshot": snapshot | {"activity": activity}})

    def status(route):
        query = parse_qs(urlsplit(route.request.url).query)
        status_reads.append(query)
        if offline and query.get("activity") == ["true"]:
            return route.abort()
        body = snapshot.copy()
        if query.get("activity") == ["true"]:
            body["activity"] = activity
        if snapshot["generation"] and query.get("generation") != [snapshot["generation"]]:
            body["summary"] = data | {"totals": data["totals"] | {"published": published}}
        route.fulfill(json=body)

    def refresh(route):
        refreshes.append(route.request.post_data_json)
        snapshot.update(state="refreshing", request=3)
        route.fulfill(json=snapshot)

    def track_requests(request):
        path = urlsplit(request.url).path
        if path in {"/api/console/tasks", "/api/console/coverage_downloads"}:
            redundant.append(request.url)
        if path in {"/api/action/gateway_open", "/api/action/gateway_heartbeat"}:
            gateway_calls.append(path)
        if path.startswith("/static/assets/") and path.endswith(".js"):
            modules.add(path.rsplit("/", 1)[-1].rsplit("-", 1)[0])

    summary_url = "**/api/console/summary?include_runtime=false"
    status_url = "**/api/console/overview_status?**"
    button = page.get_by_role("button", name="校验本地数据", exact=True)
    overview = page.locator('.sidebar [data-page="overview"]')
    page.route(summary_url, summary)
    page.route(status_url, status)
    page.route("**/api/action/overview_refresh", refresh)
    page.on("request", track_requests)
    try:
        page.goto(entry)
        notice = page.locator("#summary-status")
        expect(notice).to_have_text("正在生成看板数据…")
        expect(page.locator("#coverage-matrix")).to_have_count(0)
        snapshot.update(state="failed", error="合成目录读取失败", completed=1)
        expect(notice).to_have_text("合成目录读取失败", timeout=9000)
        snapshot.update(state="ready", generation="first", completed=1, error=None)
        expect(page.locator("#coverage-matrix")).to_be_visible(timeout=9000)
        expect(notice).to_be_hidden()
        assert len(reads) == 1
        assert status_reads[-1] == {"activity": ["true"], "generation": ["none"]}
        assert not {"packages", "catalog-refresh", "jobs"} & modules

        snapshot.update(state="refreshing", request=2)
        expect(notice).to_have_text("正在更新看板数据，当前显示上次结果。", timeout=9000)
        expect(page.locator("#coverage-matrix")).to_be_visible()
        assert len(reads) == 1
        assert status_reads[-1] == {"activity": ["true"], "generation": ["first"]}

        page.locator('.sidebar [data-page="datasets"]').click()
        search = page.locator("#dataset-search")
        search.fill("index")
        search.evaluate("el => { el.dataset.originalInput = 'yes'; }")
        with page.expect_response(status_url, timeout=9000):
            snapshot.update(state="ready", generation="second", request=2, completed=2)
            expect(search).to_be_focused()
        expect(search).to_have_attribute("data-original-input", "yes")
        expect(search).to_have_value("index")
        assert status_reads[-1] == {"generation": ["first"]}
        assert len(reads) == 1

        with page.expect_response("**/api/action/overview_refresh"):
            button.click()
            button.click()
        with page.expect_response(status_url, timeout=4000):
            expect(page.locator("#dataset-table")).to_be_visible()
        assert status_reads[-1] == {"generation": ["second"]}
        with page.expect_response(status_url, timeout=4000):
            snapshot.update(state="refreshing", generation="third", completed=3, request=4)
        expect(button).not_to_have_attribute("aria-busy", "true")
        assert refreshes == [{}]

        activity["failed"] = 1
        published += 1
        snapshot.update(state="ready", generation="fourth", request=4, completed=4)
        activity_reads = sum("activity" in query for query in status_reads)
        overview.click()
        failed = page.get_by_role("button", name="下载失败 1", exact=True)
        expect(failed).to_be_visible()
        expect(page.locator("#stats")).to_contain_text(f"{published} 个数据包")
        assert sum("activity" in query for query in status_reads) == activity_reads + 1
        assert status_reads[-1] == {"activity": ["true"], "generation": ["third"]}

        failed.focus()
        activity["failed"] = 0
        expect(page.locator(".overview-activity [data-go='jobs']")).to_be_focused(timeout=9000)
        expect(failed).to_have_count(0)

        page.locator('.sidebar [data-page="datasets"]').click()
        expect(page.locator("#dataset-table")).to_be_visible()
        offline = True
        overview.click()
        expect(page.locator("#stats")).to_contain_text(f"{published} 个数据包")
        offline = False

        page.route("**/api/action/job_submit", lambda route: route.fulfill(json={"job_id": "synthetic"}))
        page.route("**/api/action/job_status", lambda route: route.fulfill(json={"status": "complete", "result": {}}))
        count = len(status_reads)
        snapshot.update(state="ready", generation="fifth", request=5, completed=5)
        page.get_by_role("button", name="更新磁力链接", exact=True).click()
        expect(page.locator("#catalog-refresh-result")).to_contain_text("目录已同步")
        assert len(status_reads) == count + 1
        assert status_reads[-1] == {"activity": ["true"], "generation": ["fourth"]}
        assert refreshes == [{}]
        assert len(reads) == 1 and not redundant
        assert "catalog-refresh" in modules and "jobs" not in modules
        assert gateway_calls == ["/api/action/gateway_open"]
    finally:
        page.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", required=True)
    root = Path(parser.parse_args().data_dir).resolve()
    root.mkdir(parents=True, exist_ok=True)
    if any(root.iterdir()):
        raise SystemExit("Choose an empty synthetic test directory.")
    client, mirror, local_path, remote_path = prepare(root)
    errors = []
    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(executable_path=os.getenv("FQDB_BROWSER_EXE"))
            check_empty_refresh(browser, root)
            check_catalog_tree(browser, root)
            check_query_instruments(browser, root)
            # Issue the short-lived browser ticket only when the page is ready to use it.
            endpoint, session = client.open_gateway()
            entry = endpoint["url"] + "/?session=" + session["session_id"]
            page = browser.new_page(viewport={"width": 1440, "height": 1000})
            page.on("pageerror", lambda error: errors.append(str(error)))
            with page.expect_response("**/api/action/gateway_heartbeat") as verified:
                with page.expect_response("**/api/console/summary?include_runtime=false") as initial:
                    page.goto(entry)
            assert verified.value.ok and verified.value.json()["active"]
            summary = initial.value.json()
            expect(page.locator("#overview-datasets")).to_contain_text("xx / index / constituents / daily")
            if summary.get("snapshot") and summary["snapshot"]["generation"] is None:
                summary = page.request.get(initial.value.url).json()
            totals = summary["totals"]
            assert totals["local_files"] >= totals["coverage_pending"] > 0 and totals["missing"] == 0
            check_overview_snapshot(browser, client, summary)
            attention = page.get_by_role("region", name="需要处理")
            expect(attention).to_have_count(0)
            expect(page.locator("#overview-datasets")).not_to_contain_text("样本市场 / 样本股票 / base / 样本日频")
            overview = page.locator("#overview-datasets")
            expect(overview.get_by_role("columnheader", name="数据层")).to_have_count(0)
            expect(overview).not_to_contain_text("L5 结构行业")
            page.screenshot(path=str(root / "01-offline-overview.png"), full_page=True)
            matrix = page.locator("#coverage-matrix")
            coverage_dialog = page.locator("dialog#coverage-details")
            expect(matrix.locator("tr[data-coverage-row]")).to_have_count(2)
            expect(coverage_dialog).to_be_hidden()
            etf = matrix.locator('tr[data-coverage-row="cn/etf/base/1d"]')
            etf_period = "202611" if date.today().year == 2026 else "2026"
            stock_period = "202610" if date.today().year == 2026 else "2026"
            etf_open = etf.locator(f'button[data-coverage-period="{etf_period}"]')
            etf_open.click()
            expect(coverage_dialog).to_be_visible()
            coverage_dialog.locator('[data-coverage-month="202611"]').click()
            coverage_dialog.locator("#coverage-open-dataset").click()
            expect(page.locator("#catalog-year")).to_have_value("2026")
            expect(page.get_by_role("button", name="11 月", exact=True)).to_have_attribute("aria-pressed", "true")
            expect(page.locator("#distribution-table")).to_contain_text("2026")
            page.locator("#distribution-table [data-package]").first.click()
            page.get_by_role("button", name="校验本地哈希").click()
            expect(page.locator("#package-hash-result")).to_contain_text("SHA-256一致")
            expect(page.locator("#package-hash-result")).to_contain_text("本地 SHA-256")
            page.locator("#close-package").click()

            page.locator('.sidebar [data-page="datasets"]').click()
            expect(page.locator("#dataset-count")).to_have_text("2 个数据范围")
            table = page.locator("#dataset-table")
            expect(table.get_by_role("columnheader", name="数据层")).to_have_count(0)
            expect(page.get_by_role("combobox", name="数据层筛选")).to_have_count(0)
            expect(table).not_to_contain_text("L5 结构行业")
            expect(table.locator('th[aria-sort="ascending"]')).to_have_text("数据集↑")
            assert table.locator("[data-open-dataset]").evaluate_all(
                """buttons => {
                    const names = buttons.map(button => button.textContent);
                    return names.every((name, i) => i === 0 || names[i - 1].localeCompare(name, 'zh-CN') <= 0);
                }"""
            )
            page.locator("#dataset-search").fill("index constituents")
            expect(page.locator("#dataset-table tbody")).to_contain_text("xx / index / constituents / daily")
            expect(page.locator("#dataset-count")).to_have_text("1 个数据范围")
            page.locator("#dataset-search").fill("L5 结构行业")
            expect(page.locator("#dataset-count")).to_have_text("0 个数据范围")
            page.locator("#dataset-search").fill("")
            page.locator("#market-filter").select_option("xx")
            page.locator("#asset-filter").select_option("index")
            page.locator("#frequency-filter").select_option("daily")
            expect(page.locator("#dataset-count")).to_have_text("1 个数据范围")
            expect(table.locator("tbody")).to_contain_text("xx / index / constituents / daily")
            page.locator("#market-filter").select_option("")
            page.locator("#asset-filter").select_option("")
            page.locator("#frequency-filter").select_option("")
            page.locator('[data-dataset-sort="bytes"]').click()
            expect(page.locator("th[aria-sort=descending]")).to_have_text("本地体积↓")
            page.screenshot(path=str(root / "06-dataset-list.png"), full_page=True)
            page.set_viewport_size({"width": 390, "height": 844})
            assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
            expect(page.locator("#exit-gateway")).to_be_visible()
            assert table.locator("tbody tr").first.evaluate("""row => {
                const subscribe = row.querySelector('[data-subscribe]').getBoundingClientRect();
                const download = row.querySelector('[data-download]').getBoundingClientRect();
                return 0 <= subscribe.left && subscribe.right <= download.left && download.right <= innerWidth;
            }""")
            page.screenshot(path=str(root / "07-mobile-dataset-list.png"), full_page=True)
            page.set_viewport_size({"width": 1440, "height": 1000})
            check_dataset_actions(page)

            page.get_by_role("button", name="xx / index / constituents / daily", exact=True).click()
            expect(page.locator(".catalog-tree")).to_contain_text("xx")
            expect(page.locator("#context")).to_be_hidden()
            page.locator("#catalog-year").select_option("2026")
            page.get_by_role("button", name="11 月", exact=True).click()
            expect(page.get_by_role("button", name="11 月", exact=True)).to_have_attribute("aria-pressed", "true")
            expect(page.locator("#distribution-table")).to_contain_text("无磁力链接")
            page.screenshot(path=str(root / "08-dataset-detail.png"), full_page=True)
            expect(page.locator(f'[data-package-download="{local_path}"]')).to_be_disabled()
            page.locator(f'[data-package="{local_path}"]').click()
            expect(page.locator("#package-detail")).not_to_contain_text("待核对")
            page.get_by_role("button", name="校验本地哈希").click()
            expect(page.locator("#package-hash-result")).to_contain_text("缺少可用于比对的文件哈希或种子元数据")
            page.screenshot(path=str(root / "02-local-package.png"), full_page=True)
            page.locator("#close-package").click()
            page.locator('.sidebar [data-page="query"]').click()
            expect(page.locator("#query-table")).to_contain_text("510300.SH")
            page.locator('.sidebar [data-page="datasets"]').click()

            page.route(
                "**/api/console/overview_status?**",
                lambda route: route.fulfill(status=503, json={"error": "synthetic summary unavailable"}),
                times=1,
            )
            page.get_by_role("button", name="更新磁力链接").click()
            expect(page.locator("#catalog-refresh-result")).to_contain_text("目录已同步，页面刷新失败")
            page.get_by_role("button", name="校验本地数据").click()
            page.locator('.sidebar [data-page="overview"]').click()
            expect(page.locator("#overview-datasets")).to_contain_text("样本市场 / 样本股票 / base / 样本日频")
            expect(attention).to_have_count(0)
            with refresh_failure(page, "job_status", 400) as calls:
                page.get_by_role("button", name="更新磁力链接").click()
                expect(page.locator("#catalog-refresh-result")).to_contain_text("目录已同步，无变更")
                assert len(calls["job_submit"]) == 1 and len(calls["job_status"]) >= 2
                job_id = calls["job_submit"][0].response().json()["job_id"]
                assert all(request.post_data_json["id"] == job_id for request in calls["job_status"])
                expect(page.locator("#error")).to_be_hidden()
            expect(matrix.locator("tr[data-coverage-row]")).to_have_count(3)
            stock = matrix.locator('tr[data-coverage-row="cn/stock/base/1d"]')
            stock_open = stock.locator(f'button[data-coverage-period="{stock_period}"]')
            for cell in (stock_open, etf_open):
                expect(cell).to_be_visible()
                assert cell.get_attribute("data-coverage-status") is None
            stock_name = stock.locator('button[data-coverage-select="cn/stock/base/1d"]')
            stock_name.click()
            expect(coverage_dialog.locator("#coverage-detail-total")).to_contain_text(re.compile(r"0\s*/\s*1"))
            coverage_dialog.get_by_role("button", name="关闭", exact=True).click()
            expect(stock_name).to_be_focused()
            page.locator('.sidebar [data-page="datasets"]').click()
            expect(page.locator('.sidebar [data-page="datasets"]')).to_have_attribute("aria-current", "page")
            page.locator('[data-dataset-status="missing"]').click()
            expect(page.locator('[data-dataset-status="missing"]')).to_have_attribute("aria-pressed", "true")
            expect(page.locator('[data-dataset-status="missing"]')).to_contain_text("可下载")
            expect(page.locator("#dataset-count")).to_have_text("1 个数据范围")
            page.locator('[data-dataset-status=""]').click()
            expect(page.locator("#dataset-count")).to_have_text("3 个数据范围")
            page.locator('[data-dataset-status="missing"]').click()
            expect(page.locator("#dataset-count")).to_have_text("1 个数据范围")
            page.get_by_role("button", name="样本市场 / 样本股票 / base / 样本日频", exact=True).click()
            expect(page.locator(f'[data-package-download="{remote_path}"]')).to_be_enabled()
            page.get_by_role("button", name="批量下载", exact=True).click()
            dialog = page.locator("#download-dialog")
            expect(dialog).to_be_visible()
            dialog.get_by_role("button", name="关闭", exact=True).click()
            page.locator('.sidebar [data-page="datasets"]').click()
            stock_dataset = page.locator('#dataset-table [data-scope="cn/stock/base/1d"]')
            stock_dataset.get_by_role("button", name="下载", exact=True).click()
            expect(dialog).to_be_visible()
            page.locator('#download-form [name="start_date"]').fill("2026-10-08")
            page.locator('#download-form [name="end_date"]').fill("2026-10-08")
            page.locator("#plan").click()
            expect(page.locator("#plan-table")).to_contain_text("2026-10")
            expect(page.locator("#sync")).to_be_enabled()
            page.screenshot(path=str(root / "03-download-preview.png"), full_page=True)
            with page.expect_response("**/api/action/sync") as queued:
                dialog.locator("#sync").click()
            assert queued.value.ok
            [task_id] = queued.value.json()["task_ids"]
            assert task_id == "22" * 20
            expect(dialog).to_be_hidden()
            expect(page.locator('.sidebar [data-page="datasets"]')).to_have_attribute("aria-current", "page")
            page.reload()
            check_dataset_management_tree(page)
            check_download_management(page, client, task_id)

            (mirror / "index.json").rename(mirror / "broken-index.json")
            page.get_by_role("button", name="更新磁力链接").click()
            expect(page.locator("#catalog-refresh-result")).to_contain_text("找不到目录源文件。继续使用本地目录")
            expect(page.locator("#catalog-refresh-result details p")).to_be_hidden()
            page.get_by_text("错误详情", exact=True).click()
            expect(page.locator("#catalog-refresh-result details p")).to_be_visible()
            page.get_by_role("button", name="关闭同步提示").click()
            expect(page.locator("#catalog-refresh-result")).to_be_hidden()
            page.locator('.sidebar [data-page="overview"]').click()
            expect(page.locator("#overview-datasets")).to_contain_text("样本市场 / 样本股票 / base / 样本日频")
            page.screenshot(path=str(root / "04-failed-refresh.png"), full_page=True)
            page.locator('[data-open-dataset="cn/etf/base"]').click()
            page.get_by_role("tab", name="字段").click()
            expect(page.locator("#detail-body")).to_contain_text("instrument")
            page.get_by_role("button", name="查询数据", exact=True).click()
            expect(page.locator('.sidebar [data-page="query"]')).to_have_attribute("aria-current", "page")
            expect(page.locator("#query-table")).to_contain_text("510300.SH")
            page.locator('.sidebar [data-page="datasets"]').click()
            page.locator('[data-dataset-status=""]').click()
            page.locator('[data-open-dataset="cn/etf/base"]').click()
            earlier_path = package_path("cn/etf/base/1d", "20261116")
            page.locator(f'[data-package="{earlier_path}"]').click()
            page.locator("#package-query").click()
            expect(page.locator('.sidebar [data-page="query"]')).to_have_attribute("aria-current", "page")
            expect(page.locator('#query-form [name="start"]')).to_have_value("2026-11-16")
            expect(page.locator('#query-form [name="end"]')).to_have_value("2026-11-16")
            expect(page.locator("#query-table")).to_contain_text("510300.SH")
            page.reload()
            expect(page.locator('#query-form [name="start"]')).to_have_value("2026-11-16")
            expect(page.locator("#query-table")).to_contain_text("510300.SH")
            page.screenshot(path=str(root / "05-local-query.png"), full_page=True)
            check_query_catalog_tree(page)
            (mirror / "broken-index.json").rename(mirror / "index.json")
            check_catalog_source(page, client, mirror)
            check_delete_local_data(page, client, local_path)
            page.locator("#exit-gateway").click()
            page.locator("#confirm-shutdown").click()
            expect(page.locator("#connection")).to_contain_text("后台服务已关闭")
            browser.close()
        assert errors == [], errors
        print(
            "Chromium verified searchable catalog, mobile width, coverage filters, package audit, "
            "per-source probe and refresh, subscriptions, local package deletion, download setup, controls, "
            "history removal, failure retention, and query and subscription filters via the catalog tree."
        )
    finally:
        if client.endpoint():
            client.call("shutdown")


if __name__ == "__main__":
    main()
