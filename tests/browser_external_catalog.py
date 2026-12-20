"""Gateway acceptance for independently authored JSON catalogs and Parquet."""

import argparse
from datetime import date, datetime
import os
from pathlib import Path
from shutil import copyfile
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
from playwright.sync_api import expect, sync_playwright

os.environ["FQDB_AUTOSTART"] = "0"

from fqdb.catalog.magnet_manifest import SCHEMA_VERSION, dataset_path, package_path
from fqdb.service.client import Client
from fqdb.publish.catalog import export_public_catalog
from fqdb.util import atomic_json, sha256
from gateway_helpers import loopback_config


EVENT = "synthetic/research/disclosure/per-event"
MARKET = "synthetic/curve/spread-observation/5m"
EVENT_FIELDS = ["entity_key", "reported_on", "disclosure_signal"]
MARKET_FIELDS = ["series_key", "captured_at", "spread_value"]
EVENT_LABELS = {
    "market": "模拟市场 & 自建源",
    "asset": "合成研究",
    "data_type": "独立披露",
    "frequency": "按披露更新",
}
EVENT_TITLE = " / ".join(EVENT_LABELS.values())
MARKET_TYPE_LABEL = "价差分类（目录定义）"
MARKET_TITLE = f"{EVENT_LABELS['market']} / curve / {MARKET_TYPE_LABEL} / 5m"
DAY = "2025-03-03"
PERIOD = "20250303"


def publish(sender, root, scope, index, table):
    source = root / f"{index['kind']}-dataset.json"
    parquet = root / f"{index['kind']}.parquet"
    atomic_json(source, {"schema_version": SCHEMA_VERSION, "fields": table.column_names} | index)
    pq.write_table(table, parquet)
    sender.call("catalog_import", {"source": str(source), "relative": dataset_path(scope)})
    descriptor = package_path(scope, PERIOD)
    result = sender.call("catalog_describe", {"catalog_path": descriptor, "input_path": str(parquet)})
    assert result["package"]["sha256"] == sha256(parquet)
    assert result["package"]["daily_rows"] == {DAY: len(table)}
    return result


def author_catalog(sender, root):
    events = publish(sender, root, EVENT, {
        "name": EVENT.rsplit("/", 1)[0],
        "kind": "event",
        "instrument_column": "entity_key",
        "time_column": "reported_on",
        "period_states": {"2025-03-04": "empty"},
    }, pa.table({
        "entity_key": ["SYNTH-A", "SYNTH-A"],
        "reported_on": [date.fromisoformat(DAY)] * 2,
        "disclosure_signal": ["note-a", "note-b"],
    }))
    market = publish(sender, root, MARKET, {
        "name": "合成独立价差行情",
        "labels": {"data_type": "价差分类（旧索引标签）"},
        "kind": "market",
        "instrument_column": "series_key",
        "time_column": "captured_at",
    }, pa.table({
        "series_key": ["SYNTH-SPREAD", "SYNTH-SPREAD"],
        "captured_at": [datetime(2025, 3, 3, 0, minute, tzinfo=ZoneInfo("Asia/Tokyo")) for minute in (15, 20)],
        "spread_value": [1.25, 4.75],
    }))
    mirror = root / "public-catalog"
    atomic_json(sender.config.root / "catalog" / "labels.json", {
        "market": {"synthetic": EVENT_LABELS["market"], "unrelated": "not selected"},
        "asset": {"research": EVENT_LABELS["asset"]},
        "data_type": {
            "disclosure": EVENT_LABELS["data_type"],
            "spread-observation": MARKET_TYPE_LABEL,
        },
        "frequency": {"per-event": EVENT_LABELS["frequency"]},
    })
    export_public_catalog(sender.config, mirror)
    assert "unrelated" not in (mirror / "labels.json").read_text(encoding="utf-8")
    return mirror, {EVENT: events, MARKET: market}


def dataset_row(page, scope):
    return page.locator(f'#dataset-table tr[data-scope="{scope}"]')


def verify_coverage(page, scope, download):
    page.locator('.sidebar [data-page="overview"]').click()
    page.locator(f'[data-coverage-select="{scope}"]').click()
    details = page.locator("#coverage-details:modal")
    if scope == EVENT:
        expect(details.locator("#coverage-selected-name")).to_have_text(EVENT_TITLE)
    details.locator('[data-coverage-year="2025"]').click()
    details.locator('[data-coverage-month="202503"]').click()
    received = details.locator(f'[data-coverage-day="{PERIOD}"]')
    expect(received).to_have_attribute("data-data-status", "data")
    expect(received).to_have_attribute("data-download-status", download)
    expect(received.locator(".coverage-period-records")).to_have_text("2 条")
    state = {"missing": "未下载", "ready": "就绪"}[download]
    expect(received).to_have_attribute("aria-label", f"2025-03-03 · 2 条 · {state}")
    expect(received).not_to_contain_text(state)
    if scope == EVENT:
        empty = details.locator('[data-coverage-day="20250304"]')
        expect(empty).to_have_attribute("data-data-status", "empty")
        expect(empty).to_have_attribute("aria-label", "2025-03-04 · 0 条 · 无增量")
        expect(empty).not_to_contain_text("无增量")
        assert empty.get_attribute("data-download-status") is None
    absent = details.locator('[data-coverage-day="20250305"]')
    expect(absent).to_have_attribute("data-data-status", "no_data")
    expect(absent).to_have_attribute("aria-label", "2025-03-05 · 无数据")
    expect(absent).not_to_contain_text("无数据")
    assert absent.get_attribute("data-download-status") is None
    page.locator("#coverage-close-details").click()


def download_from_list(page, scope):
    name, frequency = scope.rsplit("/", 1)
    page.locator('.sidebar [data-page="datasets"]').click()
    dataset_row(page, scope).get_by_role("button", name="下载", exact=True).click()
    dialog = page.locator("#download-dialog")
    if scope == EVENT:
        expect(dialog.locator("#download-scope")).to_have_text(EVENT_TITLE)
    dialog.locator('[data-mode="day"]').click()
    dialog.locator('[name="date"]').fill(DAY)
    with page.expect_response("**/api/console/plan") as plan:
        dialog.get_by_role("button", name="预览下载计划").click()
    assert plan.value.ok, plan.value.text()
    payload = plan.value.request.post_data_json
    assert (payload["dataset"], payload["frequency"], payload["start_date"], payload["end_date"]) == (
        name, frequency, DAY, DAY,
    )
    with page.expect_response("**/api/action/sync") as started:
        dialog.get_by_role("button", name="开始磁力下载 · 1 个数据包").click()
    assert started.value.ok, started.value.text()
    expect(page.locator("#download-dialog")).to_be_hidden()
    return started.value.json()


def verify_unavailable_days(page):
    page.locator('.sidebar [data-page="datasets"]').click()
    dataset_row(page, EVENT).get_by_role("button", name="下载", exact=True).click()
    dialog = page.locator("#download-dialog")
    dialog.locator('[data-mode="day"]').click()
    for day, message in (("2025-03-04", "所选日期无增量。"), ("2025-03-05", "所选日期无数据。")):
        dialog.locator('[name="date"]').fill(day)
        dialog.get_by_role("button", name="预览下载计划").click()
        expect(dialog.locator("#download-plan")).to_contain_text(message)
        expect(dialog.locator("#sync")).to_be_disabled()
    dialog.get_by_role("button", name="关闭", exact=True).click()


def verify_fields_and_query(page, receiver, scope, fields):
    dataset, frequency = scope.rsplit("/", 1)
    page.locator('.sidebar [data-page="datasets"]').click()
    dataset_row(page, scope).locator("[data-open-dataset]").click()
    expect(page.locator("#title")).to_have_text(EVENT_TITLE if scope == EVENT else MARKET_TITLE)
    if scope == EVENT:
        expect(page.locator(f'[data-tree-frequency="{frequency}"][data-dataset="{dataset}"]')).to_have_text(
            EVENT_LABELS["frequency"]
        )
    page.get_by_role("tab", name="字段", exact=True).click()
    for field in fields:
        expect(page.locator("#detail-body")).to_contain_text(field)
    endpoint = "/api/console/dataset?" + urlencode({"dataset": dataset, "frequency": frequency})
    schema = receiver.get(endpoint)["schema"]
    assert schema["query_supported"], f"Installed external dataset remains unqueryable: {scope}"
    assert list(schema["fields"]) == fields
    page.locator("#detail-query").click()
    expect(page.locator("#query-scope")).to_have_text(EVENT_TITLE if scope == EVENT else MARKET_TITLE)
    query = page.locator("#query-form")
    expect(query.locator('[name="start"]')).to_have_value(DAY)
    expect(query.locator('[name="end"]')).to_have_value(DAY)
    expect(page.locator("#query-table tbody tr")).to_have_count(2)
    for field in fields:
        expect(page.locator("#query-table").get_by_role("columnheader", name=field, exact=True)).to_be_visible()
    return page.locator("#query-table")


def verify_copied_parquet(browser, root, mirror, package):
    reader = Client(loopback_config(root / "offline-reader").root)
    page = browser.new_page(viewport={"width": 1440, "height": 1000})
    try:
        reader.call("source", {"source": str(mirror)})
        data = reader.config.root / "data" / package["path"].removesuffix(".json")
        data.parent.mkdir(parents=True)
        copyfile(root / "event.parquet", data)
        endpoint, session = reader.open_gateway()
        page.goto(endpoint["url"] + "/?session=" + session["session_id"])
        verify_coverage(page, EVENT, "ready")
        events = verify_fields_and_query(page, reader, EVENT, EVENT_FIELDS)
        expect(events).to_contain_text("note-a")
        expect(events).to_contain_text("note-b")
        assert reader.get("/api/status")["tasks"] == []
    finally:
        page.close()
        if reader.endpoint():
            reader.call("shutdown")


def check_browser(root):
    sender = Client(loopback_config(root / "author").root)
    receiver = Client(loopback_config(root / "reader").root)
    mirror, packages = author_catalog(sender, root)
    try:
        seed = sender.call("provider_start", {"datasets": [EVENT, MARKET]})
        receiver.call("peers_add", {"ip": "127.0.0.1", "port": seed["listen_port"]})
        endpoint, session = receiver.open_gateway()
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(executable_path=os.getenv("FQDB_BROWSER_EXE"))
            try:
                page = browser.new_page(viewport={"width": 1440, "height": 1000})
                errors = []
                page.on("pageerror", lambda error: errors.append(str(error)))
                page.goto(endpoint["url"] + "/?session=" + session["session_id"])
                page.locator('.sidebar [data-page="settings"]').click()
                page.locator('[data-settings-tab="sources"]').click()
                page.get_by_role("button", name="添加来源", exact=True).click()
                editor = page.get_by_role("dialog", name="添加来源", exact=True)
                editor.get_by_role("textbox", name="磁力链接源地址", exact=True).fill(str(mirror))
                with page.expect_response("**/api/action/catalog_source_save") as added:
                    editor.get_by_role("button", name="保存", exact=True).click()
                assert added.value.ok, added.value.text()
                source = page.locator(f'[data-catalog-source="{mirror}"]')
                source.get_by_role("button", name="刷新磁力链接", exact=True).click()
                expect(source.locator("[data-source-result]")).to_contain_text("目录已同步")
                page.locator('.sidebar [data-page="datasets"]').click()
                for scope in packages:
                    expect(dataset_row(page, scope)).to_be_visible()
                event_row = dataset_row(page, EVENT)
                expect(event_row.locator("[data-open-dataset]")).to_have_text(EVENT_TITLE)
                expect(dataset_row(page, MARKET).locator("[data-open-dataset]")).to_have_text(MARKET_TITLE)
                event_row.get_by_role("button", name="订阅", exact=True).click()
                subscription = page.locator("#subscription-editor")
                expect(subscription.locator("#subscription-scope")).to_have_text(EVENT_TITLE)
                expect(subscription.locator("#subscribe-source")).to_have_text(str(mirror))
                subscription.locator("#subscribe-submit").click()
                expect(subscription).to_be_hidden()
                saved = {row["id"]: row["body"] for row in receiver.get("/api/status")["subscriptions"]}
                assert saved[EVENT]["source"] == str(mirror)
                receiver.call("unsubscribe", {"id": EVENT})

                tree = page.locator("#dataset-tree")
                expect(tree.locator('[data-catalog-select="synthetic"]')).to_have_text(EVENT_LABELS["market"])
                expect(tree.locator('[data-catalog-select="synthetic/curve"]')).to_have_text("curve")
                expect(tree.locator('[data-catalog-select="synthetic/research"]')).to_have_text(EVENT_LABELS["asset"])
                tree.locator('[data-catalog-toggle="synthetic/curve"]').click()
                expect(tree.locator('[data-catalog-select="synthetic/curve/spread-observation"]')).to_have_text(
                    MARKET_TYPE_LABEL
                )
                tree.locator('[data-catalog-toggle="synthetic/research"]').click()
                expect(tree.locator('[data-catalog-select="synthetic/research/disclosure"]')).to_have_text(
                    EVENT_LABELS["data_type"]
                )
                expect(page.locator('#frequency-filter option[value="5m"]')).to_have_text("5m")
                expect(page.locator('#frequency-filter option[value="per-event"]')).to_have_text(
                    EVENT_LABELS["frequency"]
                )
                search = page.locator("#dataset-search")
                search.fill(EVENT_LABELS["frequency"])
                expect(dataset_row(page, EVENT)).to_be_visible()
                expect(dataset_row(page, MARKET)).to_have_count(0)
                search.clear()
                verify_unavailable_days(page)
                for scope in packages:
                    verify_coverage(page, scope, "missing")
                    result = receiver.wait(download_from_list(page, scope), timeout=40)
                    assert result["status"] == "complete", result
                    assert result["tasks"][0]["metrics"]["downloaded"] > 0
                    spec = packages[scope]
                    local = receiver.config.root / "data" / spec["path"].removesuffix(".json")
                    assert sha256(local) == spec["package"]["sha256"]
                    page.reload()
                    verify_coverage(page, scope, "ready")
                events = verify_fields_and_query(page, receiver, EVENT, EVENT_FIELDS)
                expect(events).to_contain_text("note-a")
                expect(events).to_contain_text("note-b")
                expect(page.locator("#query-time")).to_have_count(0)
                market = verify_fields_and_query(page, receiver, MARKET, MARKET_FIELDS)
                expect(market).to_contain_text("2025-03-03 00:15:00")
                expect(market).to_contain_text("4.75")
                time = page.locator("#query-time")
                time.locator("summary").click()
                time.locator('[name="start_time"]').fill("2025-03-03T00:20:00+09:00")
                page.locator('#query-form [type="submit"]').click()
                expect(market.locator("tbody tr")).to_have_count(1)
                expect(market).to_contain_text("4.75")

                tree = page.locator("#query-catalog-tree")
                expect(tree.locator(f'[data-catalog-select="{MARKET}"]')).to_have_attribute("aria-pressed", "true")
                tree.locator('[data-catalog-toggle="synthetic/research"]').click()
                tree.locator('[data-catalog-toggle="synthetic/research/disclosure"]').click()
                event_leaf = tree.locator(f'[data-catalog-select="{EVENT}"]')
                expect(event_leaf).to_have_text(EVENT_LABELS["frequency"])
                with page.expect_response("**/api/query") as selected:
                    event_leaf.click()
                assert selected.value.ok
                requested_query = selected.value.request.post_data_json
                assert (requested_query["dataset"], requested_query["frequency"]) == tuple(EVENT.rsplit("/", 1))
                expect(event_leaf).to_have_attribute("aria-pressed", "true")
                expect(events).to_contain_text("note-a")
                expect(events).to_contain_text("note-b")
                expect(page.locator("#query-time")).to_have_count(0)
                assert not errors, errors
                verify_copied_parquet(browser, root, mirror, packages[EVENT])
            finally:
                browser.close()
    finally:
        for client in (sender, receiver):
            if client.endpoint():
                client.call("shutdown")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", required=True)
    root = Path(parser.parse_args().data_dir).resolve()
    root.mkdir(parents=True, exist_ok=True)
    if any(root.iterdir()):
        raise SystemExit("Choose an empty synthetic test directory.")
    check_browser(root)
    print("Chromium verified independently authored datasets, exact BT bytes and descriptor-driven queries.")


if __name__ == "__main__":
    main()
