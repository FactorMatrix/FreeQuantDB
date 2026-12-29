"""Tests for the stdlib MCP stdio server and bundled Agent Skill CLI."""

from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys

from fqdb.ai import SKILL_FILE, read_skill
from fqdb.ai.mcp import McpServer, PROTOCOL_VERSION, SKILL_RESOURCE_URI, run_stdio
from fqdb.service.client import Client
from gateway_helpers import loopback_config
from magnet_helpers import mirror
from test_contracts import DAYS, STOCK, setup_store


def _rpc(method, params=None, msg_id=1):
    payload = {"jsonrpc": "2.0", "id": msg_id, "method": method}
    if params is not None:
        payload["params"] = params
    return payload


def test_mcp_protocol_resources_and_error_handling(data_root):
    server = McpServer(data_dir=data_root)

    init = server.handle_message(_rpc("initialize", {"clientInfo": {"name": "test"}}, msg_id=1))
    assert init["result"]["protocolVersion"] == PROTOCOL_VERSION
    assert init["result"]["serverInfo"]["name"] == "fqdb"
    assert "tools" in init["result"]["capabilities"]
    assert "resources" in init["result"]["capabilities"]

    assert server.handle_message({"jsonrpc": "2.0", "method": "notifications/initialized"}) is None
    assert server.handle_message(_rpc("ping", msg_id=2)) == {"jsonrpc": "2.0", "id": 2, "result": {}}

    tools = server.handle_message(_rpc("tools/list", msg_id=3))["result"]["tools"]
    names = {tool["name"] for tool in tools}
    assert {
        "status",
        "list_datasets",
        "dataset_schema",
        "catalog_entries",
        "load_market_data",
        "download_market_data",
        "refresh_catalog",
    } <= names

    resources = server.handle_message(_rpc("resources/list", msg_id=4))["result"]["resources"]
    assert [item["uri"] for item in resources] == [SKILL_RESOURCE_URI]
    skill = server.handle_message(_rpc("resources/read", {"uri": SKILL_RESOURCE_URI}, msg_id=5))
    assert skill["result"]["contents"][0]["text"] == read_skill()
    assert SKILL_FILE.is_file()

    unknown_method = server.handle_message(_rpc("unknown/method", msg_id=6))
    assert unknown_method["error"]["code"] == -32601

    unknown_tool = server.handle_message(_rpc("tools/call", {"name": "no_such_tool", "arguments": {}}, msg_id=7))
    assert unknown_tool["error"]["code"] == -32602


def test_mcp_market_queries_and_offline_safety(data_root):
    setup_store(data_root)
    server = McpServer(data_dir=data_root)

    status = server.handle_message(_rpc("tools/call", {"name": "status", "arguments": {}}, msg_id=10))
    body = status["result"]["structuredContent"]
    assert body["service_running"] is False
    assert body["data_dir"] == str(data_root)
    assert "cn/stock/base/1d" in body["datasets"]
    assert Client(data_root).endpoint() is None

    datasets = server.handle_message(
        _rpc("tools/call", {"name": "list_datasets", "arguments": {}}, msg_id=11)
    )["result"]["structuredContent"]
    assert any(item["id"] == "cn/stock/base/1d" for item in datasets["datasets"])

    schema = server.handle_message(
        _rpc("tools/call", {"name": "dataset_schema", "arguments": {"scope": "cn/stock/base/1d"}}, msg_id=12)
    )["result"]["structuredContent"]
    assert schema["scope"] == "cn/stock/base/1d" and "close" in schema["fields"]

    # Populate local catalog/ from a synthetic mirror without touching BT network.
    source_dir = mirror(data_root)
    (data_root / "catalog").mkdir(parents=True, exist_ok=True)
    for item in source_dir.rglob("*"):
        if item.is_file():
            target = data_root / "catalog" / item.relative_to(source_dir)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(item.read_bytes())

    entries = server.handle_message(
        _rpc("tools/call", {"name": "catalog_entries", "arguments": {"scope": "cn/stock/base"}}, msg_id=13)
    )["result"]["structuredContent"]
    assert entries["total_entries"] >= 1
    assert entries["entries"][0]["scope"] == "cn/stock/base/1d"

    loaded = server.handle_message(
        _rpc(
            "tools/call",
            {
                "name": "load_market_data",
                "arguments": {
                    "scope": "cn/stock/base/1d",
                    "start_date": DAYS[0],
                    "end_date": DAYS[1],
                    "instruments": STOCK[0],
                    "fields": ["close"],
                    "limit": 1,
                },
            },
            msg_id=14,
        )
    )["result"]
    assert loaded["isError"] is False
    data = loaded["structuredContent"]
    assert data["scope"] == "cn/stock/base/1d"
    assert data["returned_rows"] == 1
    assert data["total_rows"] >= 1
    assert "close" in data["columns"]
    assert data["rows"][0]["instrument"] == STOCK[0]
    # Verify offline read did not start a background service.
    assert Client(data_root).endpoint() is None

    # Missing range with default auto_download=False returns tool error cleanly instead of downloading.
    missing = server.handle_message(
        _rpc(
            "tools/call",
            {"name": "load_market_data", "arguments": {"scope": "cn/stock/base/1d", "start_date": "1990-01-02", "end_date": "1990-01-03"}},
            msg_id=15,
        )
    )["result"]
    assert missing["isError"] is True
    assert Client(data_root).endpoint() is None


def test_mcp_stdio_and_cli_skill_commands(data_root, tmp_path):
    stdin = StringIO(
        "{bad json\n"
        + json.dumps(_rpc("initialize", msg_id=1)) + "\n"
        + json.dumps(_rpc("tools/call", {"name": "status", "arguments": {}}, msg_id=2)) + "\n"
    )
    stdout = StringIO()
    run_stdio(data_dir=data_root, stdin=stdin, stdout=stdout)
    lines = [json.loads(line) for line in stdout.getvalue().splitlines() if line.strip()]
    assert lines[0]["error"]["code"] == -32700
    assert lines[1]["id"] == 1 and lines[1]["result"]["serverInfo"]["name"] == "fqdb"
    assert lines[2]["id"] == 2 and lines[2]["result"]["structuredContent"]["data_dir"] == str(data_root)

    env = os.environ.copy()
    env["FQDB_AUTOSTART"] = "0"
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "python/src")
    cli_mcp = subprocess.run(
        [sys.executable, "-m", "fqdb", "mcp", "-d", str(data_root)],
        input=json.dumps(_rpc("initialize", msg_id=9)) + "\n",
        text=True,
        capture_output=True,
        env=env,
        timeout=30,
    )
    assert cli_mcp.returncode == 0, cli_mcp.stderr
    assert json.loads(cli_mcp.stdout.strip())["result"]["serverInfo"]["name"] == "fqdb"
    assert Client(data_root).endpoint() is None

    skill_dest = tmp_path / "skills-home"
    bad_home = tmp_path / "bad-home"
    (bad_home / ".fqdb").mkdir(parents=True)
    (bad_home / ".fqdb/config.json").write_text('{"layout": 1}', encoding="utf-8")
    skill_env = env | {"HOME": str(bad_home)}
    installed = subprocess.run(
        [sys.executable, "-m", "fqdb", "skill", "--install", str(skill_dest)],
        text=True,
        capture_output=True,
        env=skill_env,
        timeout=30,
    )
    assert installed.returncode == 0, installed.stderr
    assert (skill_dest / "fqdb/SKILL.md").read_text(encoding="utf-8") == read_skill()

    # Running worker status via MCP when daemon is active reports service_running=True cleanly.
    client = Client(loopback_config(data_root))
    client.ensure()
    try:
        live = McpServer(data_dir=data_root).handle_message(
            _rpc("tools/call", {"name": "status", "arguments": {}}, msg_id=20)
        )["result"]["structuredContent"]
        assert live["service_running"] is True
    finally:
        client.call("shutdown")
