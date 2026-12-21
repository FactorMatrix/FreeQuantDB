"""Real Chromium gateway lifecycle acceptance, using a new empty synthetic root."""

import argparse
import json
from pathlib import Path
import re
import os
import secrets
import shlex
import signal
import socket
import subprocess
import sys
import time
import tomllib
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright

# Use the explicit synthetic Gateway managed below.
os.environ["FQDB_AUTOSTART"] = "0"

from fqdb.catalog.magnet_manifest import SCHEMA_VERSION
from fqdb.service.client import Client
from fqdb.backend.spring import manage
from fqdb.util import atomic_json
from gateway_helpers import loopback_config


def until(predicate, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.1)
    raise AssertionError("Synthetic gateway lifecycle transition timed out")


def check_forum_brand_and_feedback(page, management):
    forum = "https://factormatrix.club/"
    logo = page.get_by_role("link", name="FreeQuantDB", exact=True).locator("img")
    expect(logo).to_be_visible()
    assert logo.evaluate("img => img.complete && img.naturalWidth === 180")
    favicon = page.locator('link[rel="icon"]')
    expect(favicon).to_have_attribute("type", "image/png")
    response = page.request.get(favicon.evaluate("link => link.href"))
    assert response.ok and response.headers["content-type"] == "image/png"
    feedback = management.get_by_role("link", name="意见反馈", exact=True)
    expect(feedback).to_have_attribute("href", forum)
    viewport = page.viewport_size
    for width in (390, 320):
        page.set_viewport_size({"width": width, "height": 844})
        assert management.get_by_role("link").evaluate_all("""links => links.every((link, index) => {
            const box = link.getBoundingClientRect();
            const label = document.createRange();
            label.selectNodeContents([...link.childNodes].find(node => node.nodeType === Node.TEXT_NODE && node.textContent.trim()));
            const text = label.getBoundingClientRect();
            return box.left <= text.left && text.right <= box.right && box.right <= innerWidth
                && (index === 0 || links[index - 1].getBoundingClientRect().right <= box.left);
        })"""), f"Management links must fit at {width}px"
    page.set_viewport_size(viewport)
    selected = page.url
    page.context.route(forum, lambda route: route.fulfill(status=200, content_type="text/html", body="<title>Forum</title>"))
    try:
        with page.expect_popup() as opened:
            feedback.click()
        popup = opened.value
        expect(popup).to_have_url(forum)
        assert popup.evaluate("window.opener === null")
        popup.close()
        expect(page).to_have_url(selected)
    finally:
        page.context.unroute(forum)


def check_windows_easytier(page, url):
    settings_api = "**/api/console/settings"
    status_api = "**/api/action/easytier_public_status"
    toggle_api = "**/api/action/easytier_public_set"
    list_api = "**/api/action/easytier_client_profiles"
    get_api = "**/api/action/easytier_client_profile_get"
    save_api = "**/api/action/easytier_client_profile_save"
    remove_api = "**/api/action/easytier_client_profile_remove"
    public_route = {"ip": "10.77.0.2", "port": 31000, "hops": 1, "latency_ms": 12, "active": True}
    private_route = {"ip": "10.78.0.3", "port": 31001, "hops": 2, "latency_ms": None, "active": False}
    status = {
        "supported": True, "enabled": True, "starting": False, "connected": True,
        "error": None, "peers": 1, "profile_id": "public", "network_name": "synthetic-public",
        "virtual_ip": "10.77.0.1", "updated_at": "2026-01-01T12:00:00Z", "seed_nodes": [public_route],
    }
    profiles = {
        "public": {"id": "public", "name": "FreeQuantDB 公开组网"},
        "backup": {"id": "backup", "name": "备用组网", "ipv4_subnet": "10.79.0.0/24", "auth_mode": "shared_password"},
    }
    values = {
        "name": "自定义组网", "ipv4_subnet": "10.78.0.0/24", "auth_mode": "credential",
        "credentials": "C:/synthetic/auth.toml", "bootstrap": ["tcp://bootstrap.example:11010"],
        "virtual_ip": "10.78.0.2/24", "peer_file": "C:/synthetic/seed-node.json",
    }
    auth_toml = 'network_name = "synthetic-custom"\ncredential = "synthetic-imported-token"\n'

    def windows_settings(route):
        response = route.fetch()
        route.fulfill(response=response, json=response.json() | {"easytier_can_join_public": True})

    def toggle_public(route):
        request = route.request.post_data_json
        if request["enabled"]:
            assert request["profile_id"] in ("custom", "public")
            custom = request["profile_id"] == "custom"
            status.update(
                profile_id=request["profile_id"], connected=True, enabled=True, peers=1,
                virtual_ip="10.78.0.2" if custom else "10.77.0.1",
                seed_nodes=[private_route if custom else public_route],
            )
        else:
            assert request == {"enabled": False}
            status.update(enabled=False, connected=False, peers=0, virtual_ip=None, seed_nodes=[])
        route.fulfill(json=status)

    def save_profile(route):
        request = route.request.post_data_json
        profile_id = request.pop("id", "custom")
        assert profile_id == "custom"
        if profile_id not in profiles:
            assert request.pop("auth_toml") == auth_toml and "credentials" not in request
            request["credentials"] = values["credentials"]
            assert request == values
        else:
            assert request == values | {"name": "已重命名组网"}
        profiles[profile_id] = request | {"id": profile_id}
        route.fulfill(json={"profile": profiles[profile_id]})

    def remove_profile(route):
        assert route.request.post_data_json == {"id": "backup"}
        profiles.pop("backup")
        route.fulfill(json={"profiles": list(profiles.values())})

    routes = {
        settings_api: windows_settings,
        status_api: lambda route: route.fulfill(json=status),
        toggle_api: toggle_public,
        list_api: lambda route: route.fulfill(json={"profiles": list(profiles.values())}),
        get_api: lambda route: route.fulfill(json={"profile": profiles[route.request.post_data_json["id"]]}),
        save_api: save_profile,
        remove_api: remove_profile,
    }
    for pattern, handler in routes.items():
        page.route(pattern, handler)
    try:
        page.goto(url + "#/settings?tab=easytier")
        panel = page.locator('[data-settings-section="easytier"]')
        workspace = panel.locator("#easytier-workspace")
        join = panel.get_by_role("button", name="加入节点", exact=True)
        create = workspace.get_by_role("button", name="新增连接配置", exact=True)
        manage = workspace.get_by_role("button", name="管理连接配置", exact=True)
        toggle = workspace.locator("#easytier-join-toggle")
        selected = workspace.locator("#easytier-connection-profile")
        form = workspace.locator("#easytier-client-form")
        connections = workspace.locator("#easytier-connections")
        custom = workspace.locator('[data-easytier-client-profile="custom"]')
        backup = workspace.locator('[data-easytier-client-profile="backup"]')
        expect(panel.locator("[data-easytier-role]")).to_have_text(["加入节点", "创建节点", "管理自建节点"])
        expect(join).to_have_attribute("aria-pressed", "true")
        expect(toggle).to_have_text("退出组网")
        expect(selected).to_have_value("public")
        expect(workspace.locator("#easytier-join-status")).to_have_text("可用做种节点 1 个")
        expect(workspace.locator("#easytier-connection-ip")).to_have_text("10.77.0.1")
        expect(connections.locator("tbody td")).to_have_text(["10.77.0.2:31000", "直达 · 1 跳", "12 ms", "已连接"])

        create.click()
        expect(join).to_have_attribute("aria-pressed", "true")
        form.get_by_text("粘贴入网信息", exact=True).click()
        form.locator("#easytier-client-invite").fill(json.dumps({
            key: values[key] for key in ("name", "ipv4_subnet", "auth_mode", "bootstrap")
        }))
        form.get_by_role("button", name="填入组网参数").click()
        form.get_by_text("高级设置", exact=True).click()
        for name in ("virtual_ip", "peer_file"):
            form.locator(f'[name="{name}"]').fill(values[name])
        expect(form.locator("#easytier-client-auth")).to_contain_text("独立凭据 TOML")
        file = form.get_by_label("入网认证文件", exact=True)
        file.set_input_files({"name": "invalid.txt", "mimeType": "text/plain", "buffer": b"synthetic"})
        assert not file.evaluate("element => element.checkValidity()")
        form.get_by_role("button", name="清除已选文件").click()
        file.set_input_files({"name": "member.toml", "mimeType": "text/plain", "buffer": auth_toml.encode()})
        assert file.evaluate("element => element.checkValidity()")
        form.get_by_role("button", name="创建连接配置").click()
        expect(selected).to_have_value("custom")
        assert "synthetic-imported-token" not in page.content()
        expect(toggle).to_have_text("切换组网")
        expect(workspace.locator("#easytier-connection-network")).to_have_text("FreeQuantDB 公开组网")
        with page.expect_response(toggle_api) as switched:
            toggle.click()
        assert switched.value.request.post_data_json == {"enabled": True, "profile_id": "custom"}
        expect(workspace.locator("#easytier-connection-network")).to_have_text("自定义组网")
        expect(connections.locator("tbody td")).to_have_text(["10.78.0.3:31001", "中继 · 2 跳", "—", "未连接"])

        manage.click()
        expect(join).to_have_attribute("aria-pressed", "true")
        expect(workspace.locator("[data-easytier-client-profile]")).to_have_count(3)
        expect(custom.get_by_role("button", name="删除")).to_be_disabled()
        custom.get_by_role("button", name="编辑").click()
        expect(form.locator('[name="virtual_ip"]')).to_have_value("10.78.0.2/24")
        form.locator('[name="name"]').fill("已重命名组网")
        form.get_by_role("button", name="保存配置").click()
        expect(custom).to_contain_text("已重命名组网")
        page.once("dialog", lambda dialog: dialog.accept())
        backup.get_by_role("button", name="删除").click()
        expect(backup).to_have_count(0)
        custom.get_by_role("button", name="选择组网").click()
        expect(toggle).to_have_text("退出组网")
        with page.expect_response(toggle_api) as changed:
            toggle.click()
        assert changed.value.ok
        expect(toggle).to_have_text("加入组网")
    finally:
        for pattern in routes:
            page.unroute(pattern)
    page.goto(url + "#/settings?tab=transfer")
    expect(page.locator('[data-settings-section="transfer"]')).to_be_visible()


def check_easytier_native_host(page, url, public_manifest):
    status_api = "**/api/action/easytier_host_status"
    start_api = "**/api/action/easytier_host_start"
    stop_api = "**/api/action/easytier_host_stop"
    public_api = "**/api/action/easytier_public_refresh"
    save_api = "**/api/action/easytier_network_save"
    invite_api = "**/api/action/easytier_host_invite"
    auth_api = "**/api/action/easytier_host_shared_auth"
    list_api = "**/api/action/easytier_host_credential_list"
    issue_api = "**/api/action/easytier_host_credential_issue"
    revoke_api = "**/api/action/easytier_host_credential_revoke"
    hosts = {}
    independent = set()
    credentials = []
    password = secrets.token_urlsafe()
    member_secret = "synthetic-member-token"
    name = "合成原生组网"

    def read_status(route):
        request = route.request.post_data_json
        if request.get("id"):
            route.fulfill(json={"host": hosts[request["id"]]})
        else:
            route.fulfill(json={"hosts": list(hosts.values())})

    def start(route):
        host = hosts[route.request.post_data_json["id"]]
        port = None if host["id"] in independent else 30999
        host.update(state="online", virtual_ip="10.77.0.1", port=port, connected_peers=2)
        route.fulfill(json={"host": host})

    def stop(route):
        host = hosts[route.request.post_data_json["id"]]
        host.update(state="stopped", virtual_ip=None, port=None, connected_peers=None)
        route.fulfill(json={"host": host})

    def remember_network(route):
        response = route.fetch()
        assert response.ok, response.text()
        network = response.json()
        assert network["native"] is True and not network.get("command")
        hosts[network["id"]] = {
            "id": network["id"], "state": "stopped", "virtual_ip": None, "port": None, "connected_peers": None, "error": None,
        }
        if network["auth_mode"] == "credential":
            independent.add(network["id"])
        route.fulfill(response=response)

    def issue(route):
        request = route.request.post_data_json
        assert request == {"id": request["id"], "ttl": 86400, "reusable": False}
        assert hosts[request["id"]]["state"] == "online"
        credential = {"id": "member-1", "expires_at": "2026-01-01T12:00:00Z", "reusable": False}
        credentials.append(credential)
        route.fulfill(json={"auth": {"network_name": "合成独立网络", "credential": member_secret}, "credential": credential})

    def revoke(route):
        assert route.request.post_data_json["credential_id"] == "member-1"
        credentials.clear()
        route.fulfill(json={"revoked": True})

    atomic_json(public_manifest, {"schema_version": 1, "bootstrap": ["tcp://public.example:11010"]})
    invitation = {
        "name": name, "network_name": name, "bootstrap": ["tcp://public.example:11010"],
        "ipv4_subnet": "10.77.0.0/24", "node": {"ip": "10.77.0.1", "port": 30999}, "auth_mode": "shared_password",
    }
    routes = {
        status_api: read_status, start_api: start, stop_api: stop, save_api: remember_network,
        invite_api: lambda route: route.fulfill(json=invitation),
        auth_api: lambda route: route.fulfill(json={"auth": {"network_name": name, "network_secret": password}}),
        list_api: lambda route: route.fulfill(json={"credentials": credentials}),
        issue_api: issue, revoke_api: revoke,
    }
    for pattern, handler in routes.items():
        page.route(pattern, handler)
    try:
        page.goto(url + "#/settings?tab=easytier&mode=create")
        form = page.locator("#easytier-form")
        expect(form.locator('[name="instance_dir"], [name="catalog"]')).to_have_count(0)
        expect(form.locator('[name="virtual_ip"]')).to_have_value("10.77.0.1/24")
        expect(form.get_by_role("checkbox", name="使用公共备用节点")).to_be_checked()
        form.locator('[name="name"]').fill(name)
        form.locator('#easytier-network-password').fill(password)
        with page.expect_response(public_api) as refreshed, page.expect_response(save_api) as saved:
            form.get_by_role("button", name="保存新网络").click()
        assert refreshed.value.ok and saved.value.ok
        result = saved.value.json()
        assert saved.value.request.post_data_json == {
            "name": name,
            "profile": {"auth_mode": "shared_password", "virtual_ip": "10.77.0.1/24", "bootstrap": [], "public_bootstrap": True},
            "auth": {"network_name": name, "network_secret": password},
        }
        assert password not in saved.value.text() and password not in Path(result["path"]).read_text()
        status = page.locator("#easytier-host-state")
        toggle = page.locator("#easytier-host-toggle")
        expect(status).to_have_text("已停止")
        expect(toggle).to_have_text("启动做种")
        expect(page.locator("#easytier-command")).to_be_hidden()
        toggle.click()
        expect(status).to_have_text("做种中")
        expect(form.get_by_role("button", name="保存配置")).to_be_disabled()
        expect(page.locator("#easytier-host-address")).to_have_text("10.77.0.1:30999")
        expect(page.locator("#easytier-host-peers")).to_have_text("2")
        page.context.grant_permissions(["clipboard-read", "clipboard-write"])
        with page.expect_response(invite_api):
            page.get_by_role("button", name="复制入网信息").click()
        expect(page.locator("#toast")).to_have_text("入网信息已复制。")
        assert json.loads(page.evaluate("navigator.clipboard.readText()")) == invitation
        with page.expect_download() as shared_file:
            page.get_by_role("button", name="下载共享认证文件").click()
        assert tomllib.loads(shared_file.value.path().read_text()) == {"network_name": name, "network_secret": password}
        assert password not in page.content()
        page.locator("#easytier-back").click()
        row = page.locator(f'[data-easytier-network="{result["id"]}"]')
        expect(row.locator("[data-easytier-host-state]")).to_have_text("做种中")
        row.get_by_role("button", name="查看或编辑").click()
        expect(toggle).to_have_text("停止做种")
        toggle.click()
        expect(status).to_have_text("已停止")
        expect(form.get_by_role("button", name="保存配置")).to_be_enabled()
        expect(page.locator("#easytier-host-address")).to_have_text("—")
        page.get_by_role("button", name="创建节点", exact=True).click()
        expect(form.get_by_role("button", name="保存新网络")).to_be_visible()
        form.locator('[name="name"]').fill("合成独立网络")
        form.get_by_role("button", name="独立入网凭据", exact=True).click()
        form.get_by_role("button", name="保存新网络").click()
        expect(status).to_have_text("已停止")
        toggle.click()
        expect(status).to_have_text("组网在线")
        expect(page.locator("#easytier-host-ip")).to_have_text("10.77.0.1")
        expect(page.locator("#easytier-host-address")).to_have_text("—")
        section = page.locator("#easytier-host-credentials")
        section.get_by_text("独立入网凭据", exact=True).click()
        expect(section.get_by_text("暂无已签发的凭据", exact=True)).to_be_visible()
        with page.expect_download() as member_file:
            section.get_by_role("button", name="签发并下载").click()
        assert tomllib.loads(member_file.value.path().read_text()) == {"network_name": "合成独立网络", "credential": member_secret}
        expect(section.get_by_text("member-1", exact=True)).to_be_visible()
        assert member_secret not in page.content()
        page.once("dialog", lambda dialog: dialog.accept())
        section.get_by_role("button", name="撤销", exact=True).click()
        expect(section.get_by_text("暂无已签发的凭据", exact=True)).to_be_visible()
        toggle.click()
        expect(section).to_be_hidden()
        page.get_by_role("button", name="加入节点", exact=True).click()
        page.get_by_role("button", name="独立实例设置", exact=True).click()
        expect(form.get_by_role("textbox", name="独立实例目录")).to_be_visible()
        page.get_by_role("button", name="返回组网连接", exact=True).click()
        expect(page.locator("#easytier-connection-profile")).to_be_visible()
    finally:
        for pattern in routes:
            page.unroute(pattern)


def check_easytier_settings(page, evidence, public_manifest):
    from fqdb.easytier.profile import load_profile as _profile

    tab = page.locator('[data-settings-tab="easytier"]')
    with page.expect_response("**/api/action/easytier_profile_get") as loaded:
        tab.click()
    assert loaded.value.ok and loaded.value.request.post_data_json == {"role": "join"}
    assert loaded.value.json()["public_config"] is None
    form = page.locator("#easytier-form")
    address = form.locator('[name="virtual_ip"]')
    command = page.locator("#easytier-command")
    join = page.get_by_role("button", name="加入节点", exact=True)
    create = page.get_by_role("button", name="创建节点", exact=True)
    manage = page.get_by_role("button", name="管理自建节点", exact=True)
    public_join = form.get_by_role("button", name="公开组网", exact=True)
    custom_join = form.get_by_role("button", name="自定义组网", exact=True)
    use_public = form.get_by_role("checkbox", name="使用公共备用节点", exact=True)
    refresh_public = page.get_by_role("button", name="刷新公共节点", exact=True)
    public_status = page.locator("#easytier-public-status")
    public_config = {
        "schema_version": 1,
        "bootstrap": ["tcp://public-a.example:12345", "wss://public-b.example"],
        "network_name": "synthetic-public-mesh",
        "network_secret": secrets.token_urlsafe(),
        "ipv4_subnet": "10.76.10.0/24",
    }
    public_secret = public_config["network_secret"]
    secret = secrets.token_urlsafe()
    credentials = evidence / "synthetic-auth.toml"
    credentials.write_text(f'network_name = "synthetic"\nnetwork_secret = "{secret}"\n')
    credentials.chmod(0o600)
    join_secret = secrets.token_urlsafe()
    join_credentials = evidence / "synthetic-credential.toml"
    join_credentials.write_text(f'network_name = "synthetic"\ncredential = "{join_secret}"\n')
    join_credentials.chmod(0o600)
    host_values = {
        "auth_mode": "shared_password",
        "virtual_ip": "10.71.42.3/24",
        "bootstrap": "tcp://bootstrap.example:11010\nudp://bootstrap.example:11010",
        "credentials": str(credentials),
        "instance_dir": str(evidence / "host's isolated instance"),
        "catalog": str(evidence / "catalog"),
    }
    join_values = host_values | {
        "auth_mode": "credential",
        "virtual_ip": "10.71.42.6/24",
        "bootstrap": "wss://another-bootstrap.example",
        "credentials": str(join_credentials),
        "instance_dir": str(evidence / "joiner's isolated instance"),
        "peer_file": str(evidence / "seed-node.json"),
        "package": "synthetic/research/disclosure/per-event/2097/2097.parquet.json",
    }

    def field(name):
        return form.locator(f'[name="{name}"]')

    def fill(values):
        for name, value in values.items():
            if name == "auth_mode":
                auth_choice = form.locator(f'[data-easytier-auth="{value}"]')
                if auth_choice.count():
                    auth_choice.click()
                else:
                    field(name).select_option(value)
            else:
                field(name).fill(value)

    def expect_values(values):
        for name, value in values.items():
            expect(field(name)).to_have_value(value)

    def public_summary():
        return {key: value for key, value in public_config.items() if key != "network_secret"} | {
            "join_supported": True,
        }

    def save(values, *, name=None, identity=None, public=False, generated_auth=None):
        action = "easytier_profile_save" if name is None else "easytier_network_save"
        with page.expect_response(f"**/api/action/{action}") as saved:
            page.locator("#easytier-save").click()
        response = saved.value
        assert response.ok, response.text()
        expected_profile = values | {"bootstrap": values["bootstrap"].splitlines()}
        if public:
            expected_profile["public_bootstrap"] = True
        expected_request = {"profile": expected_profile}
        if name is None:
            expected_request["role"] = "join"
        else:
            expected_request["name"] = name
        if identity:
            expected_request["id"] = identity
        if generated_auth is not None:
            expected_request["auth"] = generated_auth
        assert response.request.post_data_json == expected_request
        body = response.json()
        assert body["public_config"] == public_summary()
        path = Path(body["path"])
        if name is None:
            assert path.name == "easytier-join.toml"
        else:
            assert body["id"] and body["name"] == name and body["auth_mode"] == values["auth_mode"]
            if identity:
                assert body["id"] == identity
        contents = path.read_text()
        if generated_auth is not None:
            expected_profile["credentials"] = body["profile"]["credentials"]
            auth_path = path.parent / expected_profile["credentials"]
            assert auth_path.is_file() and auth_path.stat().st_mode & 0o777 == 0o600
            credential = tomllib.loads(auth_path.read_text())
            assert credential["network_name"] == generated_auth["network_name"]
            generated_secret = credential["network_secret"]
            assert generated_secret and generated_secret not in contents + response.text() + response.request.post_data
        else:
            auth_path = Path(values["credentials"])
        assert tomllib.loads(contents) == (expected_profile | ({"display_name": name} if name else {}))
        profile, ip = _profile(path)
        assert str(ip) == values["virtual_ip"]
        assert profile["credentials"] == auth_path.resolve()
        assert profile["auth_mode"] == values["auth_mode"]
        assert profile["bootstrap"] == (
            expected_profile["bootstrap"] + (public_config["bootstrap"] if public else [])
        )
        if name is None:
            assert profile["peer_file"] == Path(values["peer_file"])
            assert profile["package"] == values["package"]
        else:
            assert not profile.get("peer_file") and not profile.get("package")
        assert not Path(values["instance_dir"]).exists()
        visible_content = contents + response.text() + response.request.post_data
        assert all(value not in visible_content for value in (secret, join_secret, public_secret))
        expect(command).to_have_value(body["command"])
        argv = shlex.split(body["command"])
        assert argv[argv.index("--config") + 1] == str(path)
        assert argv[0] == "sudo"
        help_output = subprocess.check_output([*argv[1:], "--help"], text=True)
        assert "fqdb easytier run" in help_output and "--config" in help_output
        return body, contents

    def network_row(network):
        return page.locator(f'[data-easytier-network="{network["id"]}"]')

    try:
        expect(join).to_have_attribute("aria-pressed", "true")
        expect(public_join).to_have_attribute("aria-pressed", "true")
        expect(command).to_be_hidden()
        expect(public_status).to_contain_text("暂无公共节点缓存")
        expect(page.locator("#easytier-public-join-help")).to_contain_text("终端")
        for name in ("virtual_ip", "peer_file", "credentials", "auth_mode", "bootstrap"):
            expect(field(name)).to_be_hidden()
        public_instance = str(evidence / "public instance")
        field("instance_dir").fill(public_instance)
        atomic_json(public_manifest, public_config)
        with (
            page.expect_response("**/api/action/easytier_public_refresh") as fetched,
            page.expect_response("**/api/action/easytier_profile_save") as public_saved,
        ):
            page.locator("#easytier-save").click()
        assert fetched.value.ok and fetched.value.json()["public_config"] == public_summary()
        assert public_saved.value.ok, public_saved.value.text()
        public_profile = {"public_network": True, "instance_dir": public_instance}
        assert public_saved.value.request.post_data_json == {"role": "join", "profile": public_profile}
        public_result = public_saved.value.json()
        public_path = Path(public_result["path"])
        assert public_result["public_config"] == public_summary()
        assert tomllib.loads(public_path.read_text()) == public_profile and not Path(public_instance).exists()
        resolved, subnet = _profile(public_path)
        assert str(subnet) == public_config["ipv4_subnet"] and resolved["bootstrap"] == public_config["bootstrap"]
        assert public_secret not in public_saved.value.text() and public_secret not in page.content()
        expect(command).to_have_value(public_result["command"])
        page.reload()
        expect(public_join).to_have_attribute("aria-pressed", "true")
        expect(field("instance_dir")).to_have_value(public_instance)
        expect(command).to_have_value(public_result["command"])

        custom_join.click()
        expect(custom_join).to_have_attribute("aria-pressed", "true")
        expect(field("auth_mode")).to_be_visible()
        expect(field("auth_mode")).to_have_value("shared_password")
        expect(field("name")).to_have_count(0)
        expect(field("peer_file")).to_have_js_property("required", True)
        expect(field("package")).to_have_js_property("required", False)
        fill({name: value for name, value in join_values.items() if name != "peer_file"})
        expect(page.locator("#easytier-auth-help")).to_contain_text("credential")
        assert field("peer_file").evaluate("(el) => el.validity.valueMissing")
        field("peer_file").fill(join_values["peer_file"])
        manage.click()
        expect(page.get_by_text("本机尚未组建网络。", exact=True)).to_be_visible()
        create.click()
        expect(create).to_have_attribute("aria-pressed", "true")
        expect(field("auth_mode")).to_have_value("shared_password")
        expect(form.get_by_role("button", name="共享网络密码", exact=True)).to_have_attribute("aria-pressed", "true")
        expect(form.get_by_role("button", name="独立入网凭据", exact=True)).to_be_visible()
        expect(field("credentials")).to_be_hidden()
        password = form.locator("#easytier-network-password")
        expect(password).to_be_visible()
        password.fill("synthetic-unsubmitted-password")
        manage.click()
        expect(page.get_by_text("本机尚未组建网络。", exact=True)).to_be_visible()
        create.click()
        expect(password).to_have_value("")
        form.get_by_role("checkbox", name="使用已有认证文件").check()
        expect(password).to_be_hidden()
        expect(field("credentials")).to_be_visible()
        expect(field("peer_file")).to_have_count(0)
        expect(field("package")).to_have_count(0)
        expect(command).to_be_hidden()
        expect(use_public).not_to_be_checked()
        expect(public_status).to_contain_text("当前公共节点：2 个")
        fill(host_values)
        shared_name = "合成共享网络"
        field("name").fill(shared_name)
        expect(page.locator("#easytier-auth-help")).to_contain_text("相同的网名和密码")
        use_public.check()
        for nodes in (public_config["bootstrap"], [*public_config["bootstrap"], "udp://public-c.example:12345"]):
            public_config["bootstrap"] = nodes
            atomic_json(public_manifest, public_config)
            with page.expect_response("**/api/action/easytier_public_refresh") as refreshed:
                refresh_public.click()
            assert refreshed.value.ok and refreshed.value.request.post_data_json == {}
            assert refreshed.value.json()["public_config"] == public_summary()
            expect(public_status).to_contain_text(f"当前公共节点：{len(nodes)} 个")
            expect_values(host_values)
            expect(use_public).to_be_checked()
        page.locator("#refresh").click()
        expect(field("instance_dir")).to_have_value(host_values["instance_dir"])
        page.locator('[data-settings-tab="nodes"]').click()
        expect(page.locator("#peer-node-form")).to_be_visible()
        tab.click()
        expect_values(join_values)
        expect(use_public).not_to_be_checked()
        create.click()
        expect_values(host_values)
        expect(field("name")).to_have_value(shared_name)
        expect(use_public).to_be_checked()
        shared, shared_contents = save(host_values, name=shared_name, public=True)
        expect(manage).to_have_attribute("aria-pressed", "true")
        expect(page).to_have_url(re.compile(r"#/settings\?tab=easytier&mode=manage&network=" + shared["id"] + "$"))

        create.click()
        expect(field("name")).to_have_value("")
        credential_name = "合成凭据网络"
        credential_values = host_values | {
            "auth_mode": "credential",
            "virtual_ip": "10.72.42.3/24",
            "instance_dir": str(evidence / "credential instance"),
        }
        del credential_values["credentials"]
        field("name").fill(credential_name)
        fill(credential_values)
        expect(form.get_by_role("button", name="独立入网凭据", exact=True)).to_have_attribute("aria-pressed", "true")
        expect(password).to_be_hidden()
        expect(field("credentials")).to_be_hidden()
        expect(page.locator("#easytier-auth-help")).to_contain_text("逐个撤销")
        expect(page.locator("#easytier-auth-guide")).to_be_visible()
        credential_net, credential_contents = save(
            credential_values, name=credential_name, generated_auth={"network_name": credential_name}
        )
        assert credential_net["id"] != shared["id"]
        assert Path(credential_net["path"]) != Path(shared["path"])

        join.click()
        expect_values(join_values)
        expect(use_public).not_to_be_checked()
        joined, join_contents = save(join_values)
        page.context.grant_permissions(["clipboard-read", "clipboard-write"])
        page.locator("#easytier-copy").click()
        assert page.evaluate("navigator.clipboard.readText()") == joined["command"]
        with page.expect_response("**/api/action/easytier_profile_get") as reloaded:
            page.reload()
        assert reloaded.value.ok and reloaded.value.request.post_data_json == {"role": "join"}
        assert reloaded.value.json()["public_config"] == public_summary()
        expect(custom_join).to_have_attribute("aria-pressed", "true")
        expect_values(join_values)
        expect(command).to_have_value(joined["command"])
        expect(use_public).not_to_be_checked()

        manage.click()
        expect(page.locator("[data-easytier-network]")).to_have_count(2)
        expect(network_row(shared)).to_contain_text(shared_name)
        expect(network_row(shared)).to_contain_text("共享网络密码")
        expect(network_row(credential_net)).to_contain_text(credential_name)
        expect(network_row(credential_net)).to_contain_text("独立入网凭据")
        network_row(credential_net).locator("[data-easytier-copy]").click()
        assert page.evaluate("navigator.clipboard.readText()") == credential_net["command"]
        with page.expect_response("**/api/action/easytier_network_get") as editing:
            network_row(shared).locator("[data-easytier-edit]").click()
        assert editing.value.ok and editing.value.request.post_data_json == {"id": shared["id"]}
        expect_values(host_values)
        expect(command).to_have_value(shared["command"])
        expect(use_public).to_be_checked()
        assert Path(shared["path"]).read_text() == shared_contents
        updated_name = "已改名的合成网络"
        field("name").fill(updated_name)
        shared, shared_contents = save(host_values, name=updated_name, identity=shared["id"], public=True)
        page.reload()
        expect(field("name")).to_have_value(updated_name)
        expect(command).to_have_value(shared["command"])
        assert all(value not in page.content() for value in (secret, join_secret, public_secret))
        page.screenshot(path=str(evidence / "easytier-settings.png"), full_page=True)
        page.set_viewport_size({"width": 390, "height": 844})
        page.locator("#easytier-back").click()
        expect(network_row(shared)).to_contain_text(updated_name)
        for button in (join, create, manage):
            expect(button).to_be_visible()
        for network in (shared, credential_net):
            expect(network_row(network).locator("[data-easytier-edit]")).to_be_visible()
            expect(network_row(network).locator("[data-easytier-copy]")).to_be_visible()
        assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
        network_row(shared).locator("[data-easytier-edit]").click()
        expect(command).to_have_value(shared["command"])
        assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
        assert command.evaluate("(el) => el.scrollHeight <= el.clientHeight + 1")
        page.screenshot(path=str(evidence / "easytier-settings-mobile.png"), full_page=True)
        page.set_viewport_size({"width": 1440, "height": 1000})
        address.fill("10.0.2.5/24")
        with page.expect_response("**/api/action/easytier_network_save") as invalid:
            page.locator("#easytier-save").click()
        submitted = invalid.value.request.post_data_json
        assert submitted["id"] == shared["id"] and submitted["profile"]["virtual_ip"] == "10.0.2.5/24"
        assert invalid.value.status == 400, invalid.value.text()
        assert Path(shared["path"]).read_text() == shared_contents
        assert Path(credential_net["path"]).read_text() == credential_contents
        assert Path(joined["path"]).read_text() == join_contents
        expect(page.locator("#error")).to_be_visible()
        join.click()
        expect_values(join_values)
    finally:
        credentials.unlink(missing_ok=True)
        join_credentials.unlink(missing_ok=True)


def check_background_reopen(pw, client, start_foreground, evidence):
    gateway = [sys.executable, "-m", "fqdb", "gateway", "--data-dir", str(client.config.root)]
    output = subprocess.check_output([*gateway, "--background", "--no-browser"], text=True, timeout=30)
    endpoint = client.endpoint()
    link = re.search(r"http://\S+", output).group()
    assert link.startswith(endpoint["url"] + "/?session=")

    browser = pw.chromium.launch(executable_path=os.getenv("FQDB_BROWSER_EXE"))
    try:
        page = browser.new_page()
        page.goto(link)
        expect(page.locator("#connection")).to_contain_text("本地服务在线")
        page.locator('.sidebar [data-page="settings"]').click()
        expect(page.locator("#settings-tabs")).to_be_visible()
        saved_link = page.url
        assert "session=" not in saved_link
        foreground, temporary_link = start_foreground()
        try:
            temporary = browser.new_page()
            temporary.goto(temporary_link)
            expect(temporary.locator("#connection")).to_contain_text("本地服务在线")
            temporary.close()
            assert foreground.wait(timeout=15) == 0
        finally:
            if foreground.poll() is None:
                foreground.terminate()
                foreground.wait(timeout=10)
    finally:
        browser.close()

    time.sleep(6)  # The foreground tab's unload grace is three seconds.
    assert client.endpoint()["pid"] == endpoint["pid"]
    browser = pw.chromium.launch(executable_path=os.getenv("FQDB_BROWSER_EXE"))
    try:
        for address in (saved_link, link, endpoint["url"] + "/?session=expired-synthetic-link#/settings"):
            page = browser.new_page()
            assert page.goto(address).status == 401
            page.close()
        context = browser.new_context()
        first, second = context.new_page(), context.new_page()
        first.goto(client.start_gateway())
        second.goto(saved_link)
        for tab in (first, second):
            expect(tab.locator("#connection")).to_contain_text("本地服务在线")
            assert "session=" not in tab.url
        port = urlsplit(link).port
        restore = f"fqdb gateway --background --port {port}"
        first.get_by_role("button", name="彻底关闭", exact=True).click()
        dialog = first.locator("#shutdown-dialog")
        expect(dialog).to_be_visible()
        expect(dialog.locator("#shutdown-restart-preview")).to_have_text(restore)
        expect(dialog.locator("#confirm-shutdown")).to_be_enabled()
        dialog.get_by_role("button", name="取消").click()
        expect(dialog).to_be_hidden()
        assert client.endpoint()["pid"] == endpoint["pid"]
        second.reload()
        expect(second.locator("#connection")).to_contain_text("本地服务在线")
        first.route("**/api/health", lambda route: route.fulfill(json={"container": True}), times=1)
        first.locator("#exit-gateway").click()
        expect(dialog.locator("#shutdown-container-note")).to_contain_text("docker compose stop fqdb")
        container_commands = dialog.locator("#shutdown-restart-preview")
        expect(container_commands).to_contain_text("docker compose up -d --wait fqdb")
        expect(container_commands).to_contain_text("docker compose exec fqdb fqdb gateway --url-only")
        expect(dialog.locator("#confirm-shutdown")).to_be_hidden()
        dialog.get_by_role("button", name="取消").click()
        first.locator("#exit-gateway").click()
        expect(dialog.locator("#confirm-shutdown")).to_be_enabled()
        dialog.screenshot(path=str(evidence / "shutdown-confirmation.png"))
        with first.expect_response("**/api/action/shutdown") as shutdown:
            dialog.locator("#confirm-shutdown").click()
        assert shutdown.value.ok
        for tab in (first, second):
            expect(tab.locator("#title")).to_have_text("后台服务已关闭", timeout=20000)
            expect(tab.locator("#restart-command")).to_have_text(restore)
        command = shlex.split(first.locator("#restart-command").inner_text())
        first.screenshot(path=str(evidence / "background-stopped.png"), full_page=True)
        until(lambda: client.endpoint() is None)
        if os.name == "posix":
            until(lambda: not manage("worker.alive", {"pid": endpoint["pid"]}))
        with socket.socket() as probe:
            probe.settimeout(2)
            assert probe.connect_ex(("127.0.0.1", port)) != 0
        output = subprocess.check_output([sys.executable, "-m", *command, "--no-browser"], text=True, timeout=30)
        restored_link = re.search(r"http://\S+", output).group()
        assert restored_link != link and restored_link.startswith(endpoint["url"] + "/?session=")
        restored_pid = client.endpoint()["pid"]
        assert restored_pid != endpoint["pid"]
        # Changing just the fragment in the stopped document does not reload the server.
        assert first.reload().status == 401
        first.goto(restored_link)
        first.goto(saved_link)
        expect(first.locator("#connection")).to_contain_text("本地服务在线")
    finally:
        browser.close()
    subprocess.run([*gateway, "--stop"], check=True, capture_output=True, timeout=30)
    until(lambda: client.endpoint() is None and not (client.config.root / ".state/state/service.json").exists())
    return {"port": port, "stopped_pid": endpoint["pid"], "restored_pid": restored_pid}


def check_storage_settings(browser, root):
    source, target = (root / name for name in ("SYNTHETIC-storage-source", "SYNTHETIC-storage-target"))
    clients = [Client(loopback_config(path).root) for path in (source, target)]
    selection = root / "storage-selection.json"
    env = os.environ | {"FQDB_AUTOSTART": "0", "FQDB_USER_CONFIG": str(selection)}
    sample = source / "data" / "example.txt"
    sample.write_text("synthetic folder listing")
    (sample.parent / "empty-folder").mkdir()
    page = browser.new_page()
    layout_overrides = {"desktop_choose": False, "desktop_open": False}

    def override_layout(route):
        response = route.fetch()
        route.fulfill(response=response, json=response.json() | layout_overrides)

    try:
        output = subprocess.check_output(
            [sys.executable, "-m", "fqdb", "gateway", "--data-dir", str(source), "--background", "--no-browser"],
            env=env, text=True, timeout=30,
        )
        entry = re.search(r"http://\S+", output).group()
        page.route("**/api/console/layout", override_layout)
        with page.expect_response("**/api/console/layout") as layout:
            page.goto(entry.replace("127.0.0.1", "localhost") + "#/settings?tab=storage")
        panel = page.locator('[data-settings-section="storage"]')
        current = panel.locator("#storage-current")
        edit = panel.get_by_role("button", name="编辑", exact=True)
        field = panel.get_by_role("textbox", name="当前数据根目录", exact=True)
        save = panel.get_by_role("button", name="保存数据目录")
        choose = panel.get_by_role("button", name="选择文件夹")
        open_folder = panel.get_by_role("button", name="打开行情文件夹")
        expect(current).to_be_visible()
        expect(current).to_have_text(str(source))
        expect(panel.get_by_role("textbox")).to_have_count(0)
        expect(edit).to_be_enabled()
        expect(save).to_be_hidden()
        expect(choose).to_be_hidden()
        expect(page.get_by_text(str(source), exact=True)).to_have_count(1)
        expect(page.locator("#storage-default")).to_have_count(0)
        expect(page.get_by_text("默认数据目录", exact=True)).to_have_count(0)
        expect(page.get_by_text(layout.value.json()["default_data_dir"], exact=True)).to_have_count(0)
        expect(page.locator("#layout-result")).to_contain_text(str(source / "data"))
        open_folder.click()
        dialog = page.get_by_role("dialog", name="行情文件夹")
        expect(dialog).to_contain_text(sample.name)
        expect(dialog.get_by_role("button", name="使用这个文件夹")).to_have_count(0)
        dialog.get_by_role("button", name="empty-folder").click()
        expect(dialog).to_contain_text("没有可显示的文件或文件夹")
        dialog.get_by_role("button", name="关闭").click()

        edit.click()
        expect(current).to_be_hidden()
        expect(field).to_have_value(str(source))
        expect(panel.get_by_role("textbox")).to_have_count(1)
        field.fill(str(target))
        switch_requests = []

        def track_switch(request):
            if request.url.endswith("/storage_switch"):
                switch_requests.append(request.url)

        page.on("request", track_switch)
        panel.get_by_role("button", name="取消", exact=True).click()
        expect(current).to_be_visible()
        expect(current).to_have_text(str(source))
        expect(panel.get_by_role("textbox")).to_have_count(0)
        assert switch_requests == []
        page.remove_listener("request", track_switch)
        assert json.loads(selection.read_text())["data_dir"] == str(source)
        assert clients[1].endpoint() is None
        edit.click()
        expect(field).to_have_value(str(source))
        field.fill("relative-folder")
        save.click()
        expect(page.locator("#error")).to_contain_text("绝对路径")
        refresh = page.get_by_role("button", name="校验本地数据")
        delayed_refresh = []
        page.route("**/api/action/overview_refresh", lambda route: delayed_refresh.append(route), times=1)
        with page.expect_request("**/api/action/overview_refresh"):
            refresh.click()
        expect(refresh).to_have_attribute("aria-busy", "true")
        expect(field).to_have_value("relative-folder")

        layout_overrides.update(desktop_choose=True, desktop_open=True)
        with page.expect_response("**/api/console/layout"):
            page.get_by_role("button", name="刷新目录信息").click()
        expect(page.locator("#storage-hint")).to_contain_text("绝对路径")
        chooser_results = iter([None, str(target)])
        page.route("**/api/action/storage_choose", lambda route: route.fulfill(json={"path": next(chooser_results)}))
        page.route("**/api/action/storage_open", lambda route: route.fulfill(json={"opened": True}))
        with page.expect_response("**/api/action/storage_choose"):
            page.get_by_role("button", name="选择文件夹").click()
        expect(field).to_have_value("relative-folder")
        page.get_by_role("button", name="选择文件夹").click()
        expect(field).to_have_value(str(target))
        with page.expect_response("**/api/action/storage_open"):
            page.get_by_role("button", name="打开行情文件夹").click()
        expect(page.get_by_role("dialog")).to_have_count(0)
        page.route("**/api/action/storage_open", lambda route: route.fulfill(status=400, json={"error": "桌面不可用"}))
        page.get_by_role("button", name="打开行情文件夹").click()
        dialog = page.get_by_role("dialog", name="行情文件夹")
        expect(dialog).to_contain_text(sample.name)
        dialog.get_by_role("button", name="关闭").click()
        panel.get_by_role("button", name="取消", exact=True).click()

        layout_overrides["storage_can_switch"] = False
        page.get_by_role("button", name="刷新目录信息").click()
        expect(edit).to_be_hidden()
        expect(current).to_be_visible()
        expect(panel.get_by_role("textbox")).to_have_count(0)
        expect(choose).to_be_hidden()
        expect(save).to_be_hidden()
        expect(open_folder).to_be_disabled()
        layout_overrides.update(storage_can_switch=True, desktop_choose=False, desktop_open=False)
        page.get_by_role("button", name="刷新目录信息").click()
        edit.click()
        choose.click()
        dialog = page.get_by_role("dialog", name="选择数据文件夹")
        expect(dialog.locator("#storage-folder")).to_have_text(str(source))
        delayed_refresh.pop().continue_()
        expect(refresh).not_to_have_attribute("aria-busy", "true")
        expect(dialog).to_be_visible(timeout=3000)
        dialog.get_by_role("button", name="上一级").click()
        dialog.get_by_role("button", name=target.name, exact=True).click()
        dialog.get_by_role("button", name="使用这个文件夹").click()
        expect(field).to_have_value(str(target))
        assert json.loads(selection.read_text())["data_dir"] == str(source)
        assert clients[1].endpoint() is None
        save.click()
        expect(current).to_have_text(str(target), timeout=30000)
        expect(current).to_be_visible()
        expect(panel.get_by_role("textbox")).to_have_count(0)
        expect(edit).to_be_enabled()
        assert urlsplit(page.url).hostname == "localhost"
        assert urlsplit(page.url).port == urlsplit(clients[1].endpoint()["url"]).port != urlsplit(entry).port
        assert urlsplit(page.url).fragment == "/settings?tab=storage"
        assert json.loads(selection.read_text())["data_dir"] == str(target)
        edit.click()
        expect(current).to_be_hidden()
        expect(field).to_have_value(str(target))
        with page.expect_response("**/api/action/storage_switch") as same:
            save.click()
        assert same.value.ok and same.value.json()["url"] is None
        expect(current).to_be_visible()
        expect(panel.get_by_role("textbox")).to_have_count(0)
        expect(current).to_have_text(str(target))
        layout_overrides["default_data_dir"] = str(target)
        with page.expect_response("**/api/console/layout"):
            page.get_by_role("button", name="刷新目录信息").click()
        expect(current).to_have_text(str(target))
        expect(page.get_by_text(str(target), exact=True)).to_have_count(1)
        expect(page.get_by_text("默认数据目录", exact=True)).to_have_count(0)
    finally:
        page.close()
        for client in clients:
            if client.endpoint():
                client.call("shutdown")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", required=True, type=Path)
    root = parser.parse_args().data_dir.resolve()
    if root.exists() and any(root.iterdir()):
        raise SystemExit("Use a new empty SYNTHETIC test directory")
    root.mkdir(parents=True, exist_ok=True)
    os.environ["FQDB_USER_CONFIG"] = str(root / "gateway-user.json")
    public_catalog = root / "SYNTHETIC-public-catalog" / "index.json"
    atomic_json(public_catalog, {"schema_version": SCHEMA_VERSION, "datasets": [], "packages": []})
    os.environ["FQDB_DEFAULT_CATALOG_SOURCE"] = str(public_catalog)
    evidence = root / "browser-evidence"
    evidence.mkdir()
    client = Client(root / "SYNTHETIC-data")
    loopback_config(client.config.root)
    log_path = evidence / "gateway.log"
    checks, errors = [], []

    def start_gateway():
        with log_path.open("w") as log:
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "fqdb",
                    "gateway",
                    "--no-browser",
                    "--data-dir",
                    str(client.config.root),
                ],
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        url = until(lambda: re.search(r"(http://\S+)", log_path.read_text()))[1]
        return process, url

    process = None
    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch(executable_path=os.getenv("FQDB_BROWSER_EXE"))
            page = browser.new_page(viewport={"width": 1440, "height": 1000})
            page.on("pageerror", lambda error: errors.append(str(error)))
            process, url = start_gateway()
            page.goto(url)
            expect(page.locator("#connection")).to_contain_text("本地服务在线")
            url = url.split("?", 1)[0]
            groups = page.get_by_role("navigation", name="主导航").locator(".nav-group")
            expect(groups.locator(".nav-caption")).to_have_text(["数据", "管理"])
            expect(groups.nth(0).get_by_role("link")).to_have_text(["看板", "数据集", "查询"])
            expect(groups.nth(1).get_by_role("link")).to_have_text(["下载管理", "设置", "意见反馈"], use_inner_text=True)
            check_forum_brand_and_feedback(page, groups.nth(1))
            page.goto(url + "#/validation")
            expect(page.locator("#title")).to_have_text("看板")
            expect(page.locator('.sidebar [data-page="overview"]')).to_have_attribute("aria-current", "page")
            for retired in ("downloads", "schedules"):
                page.goto(url + f"#/{retired}")
                expect(page.locator("#title")).to_have_text("看板")
                expect(page.locator('.sidebar [data-page="overview"]')).to_have_attribute("aria-current", "page")
            for name in ("overview", "datasets", "query", "jobs", "settings"):
                page.locator(f'.sidebar [data-page="{name}"]').click()
                expect(page.locator("#view")).not_to_contain_text("当前页面尚未加载完成")
                expect(page.locator("#view")).not_to_contain_text("正在读取本地状态…")
                if name == "datasets":
                    expect(page.locator("#source-form, #catalog-schedule, #provider-status")).to_have_count(0)
                    expect(page.locator("#download-dialog")).to_be_hidden()
                    expect(page.locator("#subscription-editor")).to_be_hidden()
                elif name == "jobs":
                    tabs = page.get_by_role("navigation", name="下载管理分类")
                    current_tab = tabs.locator('[aria-current="page"]')
                    sharing_panel = page.locator("#provider-status")
                    expect(tabs.get_by_role("link")).to_have_text(["下载任务", "后台作业", "共享与限速"])
                    expect(current_tab).to_have_text("下载任务")
                    expect(page.locator("#download-queue")).to_be_visible()
                    expect(sharing_panel).to_have_count(0)
                    expect(page.locator('.sidebar [data-page="jobs"]')).to_have_attribute("aria-current", "page")
                    expect(page.locator("#section-nav")).to_be_hidden()
                    tabs.get_by_role("link", name="后台作业", exact=True).click()
                    expect(current_tab).to_have_text("后台作业")
                    expect(page.locator("#jobs-list")).to_be_visible()
                    expect(sharing_panel).to_have_count(0)
                    tabs.get_by_role("link", name="共享与限速", exact=True).click()
                    expect(page).to_have_url(url + "#/jobs?tab=sharing")
                    expect(current_tab).to_have_text("共享与限速")
                    expect(sharing_panel).to_be_visible()
                    expect(page.locator("#download-queue, #jobs-list")).to_have_count(0)
                    expect(page.locator('.sidebar [data-page="jobs"]')).to_have_attribute("aria-current", "page")
                    page.reload()
                    expect(current_tab).to_have_text("共享与限速")
                    expect(sharing_panel).to_be_visible()
                    tabs.get_by_role("link", name="下载任务", exact=True).click()
                    expect(current_tab).to_have_text("下载任务")
                    expect(page.locator("#download-queue")).to_be_visible()
                    expect(sharing_panel).to_have_count(0)
            expect(page.locator('[data-settings-tab="sources"]')).to_be_visible()
            assert set(page.locator("[data-settings-tab]").all_text_contents()) == {
                "任务参数", "下载节点", "磁力链接源", "EasyTier", "存储"
            }
            page.goto(url + "#/settings?tab=sources")
            expect(page).to_have_url(url + "#/settings?tab=sources")
            expect(page.get_by_role("heading", name="磁力链接源", exact=True)).to_be_visible()
            add_source = page.get_by_role("button", name="添加来源", exact=True)
            expect(add_source).to_be_visible()
            expect(page.locator("#source-form")).to_be_hidden()
            source = page.locator("[data-catalog-source]")
            expect(source).to_have_count(1)
            expect(source).to_have_attribute("data-catalog-source", str(public_catalog))
            expect(source.get_by_text("更多", exact=True)).to_have_count(0)
            expect(source.locator("[data-source-action]")).to_have_count(3)
            for action, label in (("refresh", "刷新"), ("test", "测试链接"), ("edit", "编辑地址")):
                button = source.locator(f'[data-source-action="{action}"]')
                expect(button).to_have_text(label)
                expect(button).to_be_visible()
            expect(page.get_by_role("button", name="定时同步目录", exact=True)).to_be_visible()
            expect(page.get_by_text("本地导入", exact=True)).to_be_visible()
            settings_api = "**/api/console/settings"
            page.route(settings_api, lambda route: route.fulfill(status=503, json={"error": "offline"}))
            page.reload()
            expect(page.locator("#catalog-source-status")).to_have_text("磁力链接源读取失败")
            page.unroute(settings_api)
            page.get_by_role("button", name="重新读取").click()
            expect(add_source).to_be_enabled()
            page.get_by_role("button", name="定时同步目录", exact=True).click()
            expect(page.locator("#subscribe-form")).to_be_visible()
            page.keyboard.press("Escape")
            expect(page.locator("#subscription-editor")).to_be_hidden()
            page.locator('[data-settings-tab="transfer"]').click()
            expect(page.locator('[data-settings-section="transfer"]')).to_be_visible()
            expect(page.locator("#subscription-editor")).to_be_hidden()
            expect(page.locator("#register-form, #logs")).to_have_count(0)
            check_windows_easytier(page, url)
            checks.append("The join panel shows seed routes and supports creating, switching and managing separate connection profiles.")
            if sys.platform == "linux":
                def isolated_settings(route):
                    response = route.fetch()
                    route.fulfill(response=response, json=response.json() | {
                        "easytier_can_join_public": False, "easytier_can_host": False,
                    })

                page.route(settings_api, isolated_settings)
                try:
                    check_easytier_settings(page, evidence, public_catalog.with_name("easytier.json"))
                finally:
                    page.unroute(settings_api)
                checks.append("EasyTier joins public and custom networks and manages separate local networks.")
                checks.append("EasyTier refreshes public nodes without changing manual nodes or saved profiles.")
                check_easytier_native_host(page, url, public_catalog.with_name("easytier.json"))
                checks.append("Native EasyTier creates and manages a host that uses verified data from the current root.")
            page.locator('.sidebar [data-page="overview"]').click()
            page.screenshot(path=str(evidence / "gateway-open.png"), full_page=True)
            checks.append(
                "The workbench keeps subscription controls on datasets and the legacy quality URL. "
                "Download management uses three sibling tabs and preserves the sharing URL on reload."
            )
            page.reload()
            expect(page.locator("#connection")).to_contain_text("本地服务在线")
            time.sleep(4)
            assert client.endpoint() is not None
            checks.append("Browser refresh preserves its gateway within the unload grace period.")
            page.locator("#exit-gateway").click()
            expect(page.locator("#shutdown-dialog")).to_be_visible()
            page.locator("#confirm-shutdown").click()
            expect(page.locator("#title")).to_have_text("后台服务已关闭", timeout=20000)
            page.screenshot(path=str(evidence / "gateway-closed.png"), full_page=True)
            assert process.wait(timeout=15) == 0
            until(
                lambda: (
                    client.endpoint() is None
                    and not (client.config.root / ".state/state/service.json").exists()
                )
            )
            checks.append("Confirmed shutdown stops the foreground gateway and worker.")

            process, url = start_gateway()
            page.goto(url)
            expect(page.locator("#connection")).to_contain_text("本地服务在线")
            owner = client.endpoint()
            page.close()
            assert process.wait(timeout=15) == 0
            assert client.endpoint()["pid"] == owner["pid"]
            client.call("shutdown")
            until(lambda: client.endpoint() is None)
            checks.append("Closing a tab keeps the Java service available until explicit shutdown.")

            for terminate in (False, True):
                process, url = start_gateway()
                page = browser.new_page(viewport={"width": 1440, "height": 1000})
                page.goto(url)
                expect(page.locator("#connection")).to_contain_text("本地服务在线")
                if terminate:
                    os.kill(client.endpoint()["pid"], signal.SIGTERM)
                else:
                    client.call("shutdown")
                assert process.wait(timeout=15) == 0
                until(
                    lambda: (
                        client.endpoint() is None
                        and not (client.config.root / ".state/state/service.json").exists()
                    )
                )
                page.close()
                checks.append(
                    "Worker SIGTERM closes active browser streams without retaining a process."
                    if terminate
                    else "Explicit service shutdown closes active browser streams without retaining a process."
                )
            check_storage_settings(browser, root)
            checks.append("The storage editor browses headless folders and switches isolated roots only after saving.")
            browser.close()
            shutdown_check = check_background_reopen(pw, client, start_gateway, evidence)
            checks.append("The background Gateway reopens at the same URL after the terminal and browser exit.")
            checks.append(
                "Cancellation keeps the worker running. Confirmed shutdown stops its process and port "
                "for both tabs, and the displayed command restores the URL."
            )
        assert errors == [], errors
        (evidence / "results.json").write_text(
            json.dumps({"synthetic_only": True, "checks": checks, "errors": errors, "shutdown": shutdown_check}, indent=2)
        )
        print(json.dumps({"checks": len(checks), "errors": errors, "evidence": str(evidence)}, indent=2))
    finally:
        if process is not None and process.poll() is None:
            process.terminate()
            process.wait(timeout=10)
        if client.endpoint() is not None:
            client.call("shutdown")


if __name__ == "__main__":
    main()
