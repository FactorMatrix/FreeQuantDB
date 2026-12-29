"""Chromium seeding controls on synthetic data and loopback-only BT."""

import argparse
import json
import os
from pathlib import Path
import time

from filelock import FileLock, Timeout
from playwright.sync_api import expect, sync_playwright

os.environ["FQDB_AUTOSTART"] = "0"

from fqdb.bt.torrents import torrent_cache_path
from bt_peer_fixtures import info_hash
from fqdb.catalog.magnet_manifest import SCHEMA_VERSION, dataset_path
from fqdb.catalog.models import Entry
from fqdb.demo import market_frame, market_schema
from fqdb.publish.paths import immutable_file
from fqdb.publish.publisher import Publisher
from fqdb.backend.repositories.metadata import Store
from fqdb.service.client import Client
from fqdb.util import atomic_json, safe_path
from gateway_helpers import loopback_config


def until(predicate, timeout=25):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.1)
    raise AssertionError("Synthetic seeding transition timed out")


def stopped(client):
    if client.endpoint() is not None:
        return False
    try:
        with FileLock(client.config.root / ".state/state/service.lock", timeout=0):
            return not (client.config.root / ".state/state/service.json").exists()
    except Timeout:
        return False


def build(client, *, missing_file=False):
    days, symbols = ["2026-11-13"], ["000100.SZ"]
    schema = market_schema(days=days, symbols=symbols, frequency="1d")
    store = Store(client.config.root)
    store.register(schema)
    source = client.config.root / ".state/imports/SYNTHETIC-seeding.csv"
    market_frame(days=days, symbols=symbols).to_csv(source, index=False)
    result = Publisher(store).publish(f"{schema.id}/1d", source)
    entry = Entry(**result["entries"][0])
    if missing_file:
        safe_path(client.config.root, entry.file).unlink()
        immutable_file(client.config.root, entry).unlink(missing_ok=True)
    assert client.endpoint() is None, "Preparing a fixture must not leave a background service"
    return entry


def configure_limits(page, client):
    form = page.locator("#provider-limit")
    limit = form.get_by_label("纯做种总上传上限（MB/s）", exact=True)
    download = form.get_by_label("总下载上限（MB/s）")
    effective_upload_limit = page.locator("#effective-upload-limit")
    expect(limit).to_have_value("2.5")
    expect(download).to_have_value("0")
    expect(effective_upload_limit).to_have_text("2.5 MB/s")
    limit.fill("0")
    form.get_by_role("button", name="保存限速").click()
    expect(effective_upload_limit).to_have_text("不限速")
    expect(page.locator("#priority-note")).to_contain_text("设置上传总限速后")
    assert client.call("priority_list")["global_upload_limit"] == 0

    limit.fill("1.234567")
    download.fill("3.5")
    form.get_by_role("button", name="保存限速").click()
    expect(effective_upload_limit).to_have_text("1.234567 MB/s")
    expect(page.locator("#priority-note")).not_to_contain_text("设置上传总限速后")
    assert client.config.read()["upload_limit"] == 1_234_567
    assert client.config.read()["download_limit"] == 3_500_000
    assert client.call("priority_list")["global_upload_limit"] == 1_234_567

    priority = page.locator("#provider-priority")
    rules = page.locator("#provider-rules")
    for ip in ("127.0.0.2", "::1"):
        priority.get_by_label("节点 IP").fill(ip)
        priority.get_by_role("button", name="添加优先 IP").click()
        expect(rules.get_by_text(ip, exact=True)).to_be_visible()
    status = client.call("priority_list")
    assert len(status["rules"]) == 2
    assert all(rule["level"] == "high" and rule["enabled"] for rule in status["rules"])
    assert len({rule["class_id"] for rule in status["rules"]}) == 1
    expect(page.locator("#priority-note")).to_contain_text("重连后生效")
    return rules


def check_daily_schedule(page, client, evidence):
    dialog = page.locator("#subscription-editor")
    form = dialog.locator("#subscribe-form")
    scope = dialog.locator("#subscription-scope")
    submit = form.locator("#subscribe-submit")
    toggle = dialog.locator("#subscribe-toggle")
    download = form.locator('[name="download"]')
    daily_id, minute_id = "cn/stock/base/1d", "cn/stock/base/1m"
    daily = page.locator(f'#dataset-table tr[data-scope="{daily_id}"]')
    minute = page.locator(f'#dataset-table tr[data-scope="{minute_id}"]')
    mirror = client.config.read()["sources"][0]

    def saved_schedules():
        return {row["id"]: row["body"] for row in client.get("/api/status")["subscriptions"]}

    page.locator('.sidebar [data-page="settings"]').click()
    page.locator('[data-settings-tab="sources"]').click()
    page.locator("#catalog-schedule").click()
    expect(dialog).to_be_visible()
    expect(scope).to_have_text("仅同步目录")
    expect(form.locator("#subscribe-source")).to_have_text(mirror)
    expect(download).to_be_hidden()
    expect(form.locator(".subscription-range")).to_be_hidden()
    expect(submit).to_have_text("保存定时同步")
    submit.click()
    expect(dialog).to_be_hidden()
    catalog = saved_schedules()["catalog"]
    assert "dataset" not in catalog and catalog["download"] is False and catalog["interval"] == 3 * 3600

    page.locator('.sidebar [data-page="datasets"]').click()
    expect(daily.get_by_role("button", name="下载", exact=True)).to_be_visible()
    expect(daily.locator("[data-tasks], [data-task], .scope-task-history")).to_have_count(0)
    daily.get_by_role("button", name="订阅", exact=True).click()
    expect(dialog).to_be_visible()
    expect(dialog).to_have_attribute("data-scope", daily_id)
    expect(scope).to_contain_text(daily.locator("[data-open-dataset]").inner_text())
    expect(form.locator('select[name="dataset"], select[name="frequency"]')).to_have_count(0)
    expect(form.locator("#subscribe-source-label")).to_have_text("当前数据源")
    expect(submit).to_have_text("保存订阅")
    form.locator('[name="schedule"]').select_option("daily")
    at = form.locator('[name="at"]')
    at.fill("19:15:37")
    form.locator('[name="timezone"]').fill("Asia/Shanghai")
    expect(download).to_be_hidden()
    expect(form.get_by_label("开始日期")).to_be_hidden()
    submit.click()
    expect(dialog).to_be_hidden()
    expect(daily.locator("[data-subscribe].is-subscribed")).to_have_text("已订阅")
    assert saved_schedules()[daily_id]["download"] is True
    page.reload()
    daily.locator("[data-subscribe]").click()
    expect(at).to_have_value("19:15:37")
    expect(form.locator('[name="timezone"]')).to_have_value("Asia/Shanghai")
    expect(download).to_be_checked()
    expect(toggle).to_have_text("停用")
    toggle.click()
    expect(toggle).to_have_text("启用")
    at.fill("08:45:22")
    form.locator(".subscription-range summary").click()
    form.get_by_label("开始日期").fill("2026-11-10")
    expect(submit).to_have_text("保存修改")
    submit.click()
    expect(dialog).to_be_hidden()
    expect(daily.locator("[data-subscribe]:not(.is-subscribed)")).to_have_text("订阅")
    expect(daily.locator(".scope-subscription-start")).to_contain_text("2026-11-10")
    page.reload()
    daily.locator("[data-subscribe]").click()
    expect(at).to_have_value("08:45:22")
    expect(toggle).to_have_text("启用")
    changed = saved_schedules()[daily_id]
    assert changed["at"] == "08:45:22" and changed["timezone"] == "Asia/Shanghai"
    assert changed["enabled"] is False and changed["download"] is True
    assert changed["start_date"] == "2026-11-10"
    dialog.get_by_role("button", name="关闭").click()

    # A second frequency on the same dataset preserves all of its original CLI options.
    schema = market_schema(days=["2025-03-03"])
    client.call("register", schema.to_dict())
    saved = {
        "dataset": schema.id, "frequency": "1m", "download": False, "enabled": False,
        "year": 2025, "month": 3, "granularity": "month", "allow_daily_fallback": True,
        "source": mirror, "interval": 7200, "start_date": "2025-03-01",
    }
    client.call("subscribe", saved)
    page.reload()
    expect(daily).to_be_visible()
    minute.locator("[data-subscribe]").click()
    expect(dialog).to_have_attribute("data-scope", minute_id)
    expect(download).to_be_visible()
    expect(download).not_to_be_checked()
    expect(form.locator("#subscribe-source-label")).to_have_text("任务指定数据源")
    form.locator('[name="interval"]').fill("4")
    submit.click()
    expect(dialog).to_be_hidden()
    minute.locator("[data-subscribe]").click()
    expect(toggle).to_have_text("启用")
    toggle.click()
    expect(toggle).to_have_text("停用")
    expect(minute.locator("[data-subscribe].is-subscribed")).to_have_text("已订阅")
    updated = saved_schedules()
    for field, value in (saved | {"interval": 14400, "enabled": True}).items():
        assert updated[minute_id][field] == value
    assert updated[daily_id]["enabled"] is False and updated["catalog"]["download"] is False
    page.screenshot(path=str(evidence / "daily-schedule.png"), full_page=True)
    dialog.locator("#subscribe-delete").click()
    expect(dialog).to_be_hidden()
    expect(daily.locator("[data-subscribe]:not(.is-subscribed)")).to_have_text("订阅")
    remaining = saved_schedules()
    assert set(remaining) == {daily_id, "catalog"}
    assert remaining[daily_id]["at"] == "08:45:22" and remaining["catalog"]["interval"] == 3 * 3600

    # A saved subscription can outlive the catalog scope and still be removable.
    orphan = "xx/stock/missing/daily"
    orphan_catalog = client.config.root / "catalog" / dataset_path(orphan)
    atomic_json(orphan_catalog, {
        "schema_version": SCHEMA_VERSION, "name": "合成旧目录",
        "fields": ["symbol", "date"], "instrument_column": "symbol", "time_column": "date",
    })
    client.call("subscribe", {
        "dataset": "xx/stock/missing", "frequency": "daily", "enabled": False, "download": False,
    })
    orphan_catalog.unlink()
    page.reload()
    old_scope = page.locator(f'#dataset-table tr[data-scope="{orphan}"]')
    expect(old_scope.locator(".scope-subscription-start")).to_contain_text("已停用")
    expect(old_scope.locator("[data-open-dataset]")).to_have_count(0)
    old_scope.get_by_role("button", name="订阅", exact=True).click()
    expect(dialog).to_have_attribute("data-scope", orphan)
    dialog.locator("#subscribe-delete").click()
    expect(old_scope).to_have_count(0)
    assert set(saved_schedules()) == {daily_id, "catalog"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", required=True, type=Path)
    root = parser.parse_args().data_dir.expanduser().resolve()
    if root.exists() and any(root.iterdir()):
        raise SystemExit("Use a new empty SYNTHETIC test directory")
    root.mkdir(parents=True, exist_ok=True)
    evidence = root / "browser-evidence"
    evidence.mkdir()
    mirror = root / "SYNTHETIC-catalog"
    atomic_json(mirror / "index.json", {"schema_version": SCHEMA_VERSION, "datasets": [], "packages": []})
    clients = {name: Client(root / ("SYNTHETIC-" + name)) for name in ("empty", "ready", "missing")}
    for client in clients.values():
        loopback_config(client.config.root).update(upload_limit=2_500_000, sources=[str(mirror)])
    expected_entry = build(clients["ready"])
    build(clients["missing"], missing_file=True)
    checks, errors, failed_api = [], [], []
    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(executable_path=os.getenv("FQDB_BROWSER_EXE"))
            for name, client in clients.items():
                page = browser.new_page(viewport={"width": 1440, "height": 1000})
                runtime_reads = []
                page.on(
                    "request",
                    lambda request: runtime_reads.append(request.url)
                    if request.url.endswith("/api/console/runtime")
                    else None,
                )
                page.on("pageerror", lambda error: errors.append(str(error)))
                page.on(
                    "response",
                    lambda response: (
                        failed_api.append({"url": response.url, "status": response.status})
                        if "/api/" in response.url and response.status >= 400
                        else None
                    ),
                )
                endpoint, session = client.open_gateway()
                page.goto(endpoint["url"] + "/?session=" + session["session_id"] + "#/datasets")
                expect(page.locator("#catalog-schedule")).to_have_count(0)
                expect(page.locator("#provider-state")).to_have_count(0)
                expect(page.locator("#sharing-onboarding")).to_be_visible()
                expect(page.locator("#sharing-onboarding")).to_contain_text("已默认开启后台 P2P 共享")
                assert runtime_reads == []
                page.locator("#sharing-onboarding-dismiss").click()
                expect(page.locator("#sharing-onboarding")).to_be_hidden()
                if name == "ready":
                    page.screenshot(path=str(evidence / "datasets.png"), full_page=True)
                page.locator('.sidebar [data-page="jobs"]').click()
                tabs = page.get_by_role("navigation", name="下载管理分类")
                tabs.get_by_role("link", name="共享与限速", exact=True).click()
                expect(page.locator("#provider-state")).to_have_text("后台共享已开启")
                expect(page.locator("#provider-sharing-note")).to_have_text(
                    "提示：FreeQuantDB 基于 BT/P2P 协议，默认开启后台共享且默认不限速上传（不限制做种时间与分享率），关闭网页或退出终端后后台仍会持续做种并消耗上传流量。可随时在此暂停共享或调整上传上限。"
                )
                expect(page.locator("#subscription-editor")).to_be_hidden()
                toggle = page.locator("#provider-toggle")
                expect(toggle).to_have_text("暂停共享")
                expect(page.locator("#provider-metrics")).to_contain_text("0 MB/s")
                if name == "ready":
                    import libtorrent as lt

                    def expect_active_seed():
                        # Wait for the native piece audit before checking the next UI refresh.
                        until(lambda: any(
                            row["id"] == expected_entry.info_hash and row["seeding"]
                            for row in client.get("/api/status")["transfers"]
                        ))
                        expect(page.locator("#provider-message")).to_have_text("等待节点")

                    expect_active_seed()
                    metrics = page.locator("#provider-metrics .metric-card")
                    expect(metrics.filter(has_text="可共享数据包")).to_contain_text("1")
                    cached = torrent_cache_path(client.config.root, expected_entry)
                    assert info_hash(lt.torrent_info(str(cached))) == expected_entry.info_hash
                    rules = configure_limits(page, client)
                    page.screenshot(path=str(evidence / "seeding-waiting.png"), full_page=True)
                    rules.get_by_role("button", name="删除 127.0.0.2").click()
                    expect(rules.get_by_text("127.0.0.2", exact=True)).not_to_be_visible()
                    assert [rule["ip"] for rule in client.call("priority_list")["rules"]] == ["::1"]
                    toggle.click()
                    expect(page.locator("#provider-state")).to_have_text("后台共享已暂停")
                    expect(metrics.filter(has_text="可共享数据包")).to_contain_text("1")
                    assert client.get("/api/status")["transfers"] == []
                    assert client.config.read()["auto_seed"] is False
                    page.screenshot(path=str(evidence / "seeding-paused.png"), full_page=True)
                    toggle.click()
                    expect(page.locator("#provider-state")).to_have_text("后台共享已开启")
                    expect_active_seed()
                    check_daily_schedule(page, client, evidence)
                    checks.extend([
                        "Gateway restores the original synthetic torrent without waiting for a user click.",
                        "Both transfer limits save in bytes per second, including unlimited.",
                        "IPv4 and IPv6 rules share a high-priority native class and can be deleted.",
                        "Page pauses and resumes seeding and persists the pause preference.",
                        "Schedules persist catalog-only and scoped automatic downloads and preserve existing check-only settings.",
                    ])
                else:
                    expect(page.locator("#provider-message")).to_have_text("暂无可共享数据")
                    assert client.get("/api/status")["transfers"] == []
                    if name == "missing":
                        expect(page.locator("#provider-issues")).to_contain_text("可下载")
                    checks.append(f"{name}: page accurately shows unavailable data and zero upload rate.")
                    page.screenshot(path=str(evidence / (name + ".png")), full_page=True)
                page.close()
            browser.close()
        assert errors == [] and failed_api == [], (errors, failed_api)
        result = {
            "synthetic_only": True,
            "checks": checks,
            "javascript_errors": errors,
            "failed_api": failed_api,
        }
        (evidence / "results.json").write_text(json.dumps(result, ensure_ascii=False, indent=2))
        print(json.dumps({"checks": len(checks), "evidence": str(evidence)}, ensure_ascii=False, indent=2))
    finally:
        for client in clients.values():
            if client.endpoint() is not None:
                client.call("shutdown")
            until(lambda: stopped(client))


if __name__ == "__main__":
    main()
