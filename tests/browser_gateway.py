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
from fqdb.service.daemon import process_alive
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


def check_easytier_public_controls(page, url):
    settings_api = "**/api/console/settings"
    status_api = "**/api/action/easytier_public_status"
    toggle_api = "**/api/action/easytier_public_set"
    status = {"supported": True, "enabled": True, "starting": False, "connected": True, "peers": 1, "error": None}

    def windows_settings(route):
        response = route.fetch()
        route.fulfill(response=response, json=response.json() | {"easytier_can_join_public": True})

    def toggle_public(route):
        assert route.request.post_data_json == {"enabled": False}
        status.update(enabled=False, connected=False, peers=0)
        route.fulfill(json=status)

    page.route(settings_api, windows_settings)
    page.route(status_api, lambda route: route.fulfill(json=status))
    page.route(toggle_api, toggle_public)
    try:
        page.goto(url + "#/settings?tab=easytier")
        panel = page.locator('[data-settings-section="easytier"]')
        workspace = panel.locator("#easytier-workspace")
        join = panel.get_by_role("button", name="加入节点", exact=True)
        create = panel.get_by_role("button", name="创建节点", exact=True)
        manage = panel.get_by_role("button", name="管理自建节点", exact=True)
        toggle = workspace.locator("#easytier-join-toggle")
        expect(panel.locator("[data-easytier-role]")).to_have_text(["加入节点", "创建节点", "管理自建节点"])
        expect(join).to_have_attribute("aria-pressed", "true")
        expect(toggle).to_have_text("退出公开组网")
        expect(workspace.locator("#easytier-join-status")).to_have_text("可用做种节点 1 个")

        for button in (create, manage):
            button.click()
            expect(button).to_have_attribute("aria-pressed", "true")
            expect(workspace).to_contain_text("Linux")
            expect(workspace.get_by_role("link").first).to_be_visible()
            expect(workspace.locator("form")).to_have_count(0)
            expect(toggle).to_have_count(0)

        join.click()
        expect(toggle).to_have_text("退出公开组网")
        with page.expect_response(toggle_api) as changed:
            toggle.click()
        assert changed.value.ok
        expect(toggle).to_have_text("加入公开组网")
    finally:
        for route in (settings_api, status_api, toggle_api):
            page.unroute(route)
    page.goto(url + "#/settings?tab=transfer")
    expect(page.locator('[data-settings-section="transfer"]')).to_be_visible()


def check_easytier_settings(page, evidence, public_manifest):
    from fqdb.easytier import _profile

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

    def save(values, *, name=None, identity=None, public=False):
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
        assert tomllib.loads(contents) == (expected_profile | ({"display_name": name} if name else {}))
        profile, ip = _profile(path)
        assert str(ip) == values["virtual_ip"]
        assert profile["credentials"] == Path(values["credentials"])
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
        field("name").fill(credential_name)
        fill(credential_values)
        expect(page.locator("#easytier-auth-help")).to_contain_text("逐个撤销")
        expect(page.locator("#easytier-auth-guide")).to_be_visible()
        credential_net, credential_contents = save(credential_values, name=credential_name)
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
    assert link.rstrip("/") == endpoint["url"]

    browser = pw.chromium.launch()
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
    browser = pw.chromium.launch()
    try:
        for address in (saved_link, link, link.rstrip("/") + "/?session=expired-synthetic-link#/settings"):
            page = browser.new_page()
            page.goto(address)
            expect(page.locator("#connection")).to_contain_text("本地服务在线")
            expect(page.locator("#exit-gateway")).to_be_visible()
            assert "session=" not in page.url
            page.close()
        context = browser.new_context()
        first, second = context.new_page(), context.new_page()
        for tab in (first, second):
            tab.goto(link)
            expect(tab.locator("#connection")).to_contain_text("本地服务在线")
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
            until(lambda: not process_alive(endpoint["pid"]))
        with socket.socket() as probe:
            probe.settimeout(2)
            assert probe.connect_ex(("127.0.0.1", port)) != 0
        output = subprocess.check_output([sys.executable, "-m", *command, "--no-browser"], text=True, timeout=30)
        assert re.search(r"http://\S+", output).group() == link
        restored_pid = client.endpoint()["pid"]
        assert restored_pid != endpoint["pid"]
        # Changing just the fragment in the stopped document does not reload the server.
        first.reload()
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
        page.get_by_role("button", name="刷新本地").click()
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
        url = until(lambda: re.search(r"FQDB gateway: (http://\S+)", log_path.read_text()))[1]
        return process, url

    process = None
    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch()
            page = browser.new_page(viewport={"width": 1440, "height": 1000})
            page.on("pageerror", lambda error: errors.append(str(error)))
            process, url = start_gateway()
            page.goto(url)
            expect(page.locator("#connection")).to_contain_text("本地服务在线")
            groups = page.get_by_role("navigation", name="主导航").locator(".nav-group")
            expect(groups.locator(".nav-caption")).to_have_text(["数据", "管理"])
            expect(groups.nth(0).get_by_role("link")).to_have_text(["看板", "数据集", "查询"])
            expect(groups.nth(1).get_by_role("link")).to_have_text(["传输", "设置"], use_inner_text=True)
            page.goto(url + "#/validation")
            expect(page.locator("#title")).to_have_text("看板")
            expect(page.locator('.sidebar [data-page="overview"]')).to_have_attribute("aria-current", "page")
            for name in ("overview", "datasets", "query", "downloads", "settings"):
                page.locator(f'.sidebar [data-page="{name}"]').click()
                expect(page.locator("#view")).not_to_contain_text("当前页面尚未加载完成")
                expect(page.locator("#view")).not_to_contain_text("正在读取本地状态…")
                if name == "downloads":
                    expect(page.locator("#source-form, #catalog-schedule")).to_have_count(0)
                    tabs = page.locator("#section-nav")
                    expect(tabs.get_by_role("link")).to_have_text(["数据传输", "后台作业"])
                    expect(page.locator(".transfer-dataset-row")).to_have_count(0)
                    expect(page.locator("#download-dialog")).to_be_hidden()
                    expect(page.locator("#transfer-settings")).to_be_visible()
                    expect(page.locator("#provider-state")).to_have_count(0)
                    page.goto(url + "#/schedules")
                    expect(page).to_have_url(url + "#/downloads")
                    expect(page.locator("#subscription-editor")).to_be_hidden()
                    expect(page.locator('.sidebar [data-page="downloads"]')).to_have_attribute("aria-current", "page")
                    page.locator('#section-nav [data-page="jobs"]').click()
                    expect(page.locator("#jobs-list")).to_be_visible()
                    expect(page.locator('.sidebar [data-page="downloads"]')).to_have_attribute("aria-current", "page")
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
            page.goto(url + "#/downloads?tab=catalog-schedule")
            expect(page).to_have_url(re.compile(r"#/settings\?tab=sources"))
            expect(page.locator("#subscribe-form")).to_be_visible()
            page.keyboard.press("Escape")
            expect(page.locator("#subscription-editor")).to_be_hidden()
            page.locator('[data-settings-tab="transfer"]').click()
            expect(page.locator('[data-settings-section="transfer"]')).to_be_visible()
            expect(page.locator("#subscription-editor")).to_be_hidden()
            expect(page.locator("#register-form, #logs")).to_have_count(0)
            check_easytier_public_controls(page, url)
            checks.append("Windows public join retains the create and manage entries with host requirements.")
            if sys.platform == "linux":
                check_easytier_settings(page, evidence, public_catalog.with_name("easytier.json"))
                checks.append("EasyTier joins public and custom networks and manages separate local networks.")
                checks.append("EasyTier refreshes public nodes without changing manual nodes or saved profiles.")
            page.locator('.sidebar [data-page="overview"]').click()
            page.screenshot(path=str(evidence / "gateway-open.png"), full_page=True)
            checks.append(
                "Five navigation links open the workbench, with jobs in transfers and the legacy quality URL on the board."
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
            page.close()
            assert process.wait(timeout=15) == 0
            until(
                lambda: (
                    client.endpoint() is None
                    and not (client.config.root / ".state/state/service.json").exists()
                )
            )
            checks.append("Closing the browser tab releases its lease and stops the empty worker.")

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
