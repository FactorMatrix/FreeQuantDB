"""Stdlib JSON-RPC 2.0 MCP stdio server delegating to FreeQuantDB's Java-backed SDK."""

from __future__ import annotations

from datetime import date, datetime
import json
import math
from pathlib import Path
import sys
from typing import Any

from fqdb import __version__
from fqdb.ai import read_skill
from fqdb.backend.repositories.metadata import Store
from fqdb.backend.spring import manage
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.config import Config
from fqdb.query import dataset_schema, download, list_datasets, load
from fqdb.service.client import Client
from fqdb.util import day

PROTOCOL_VERSION = "2024-11-05"
SKILL_RESOURCE_URI = "fqdb://skill"
DEFAULT_ROW_LIMIT = 200
MAX_ROW_LIMIT = 5000


def _json_scalar(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, float):
        return None if (math.isnan(value) or math.isinf(value)) else value
    if isinstance(value, int):
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if hasattr(value, "item") and callable(value.item):
        try:
            return _json_scalar(value.item())
        except Exception:
            pass
    if hasattr(value, "isoformat") and callable(value.isoformat):
        try:
            if str(value) == "NaT":
                return None
            return value.isoformat()
        except Exception:
            pass
    return value if isinstance(value, str) else str(value)


def _data_root_arg(arguments: dict[str, Any], default_dir: Path | None) -> Path | None:
    raw = arguments.get("data_dir")
    if raw is None:
        return default_dir
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("data_dir must be a non-empty directory path")
    return Path(raw)


def _tool_definitions() -> list[dict[str, Any]]:
    data_dir_prop = {"type": "string", "description": "Optional data root directory overriding server default."}
    return [
        {
            "name": "status",
            "description": "Inspect FreeQuantDB local root, worker status, and dataset counts without starting a background service.",
            "inputSchema": {
                "type": "object",
                "properties": {"data_dir": data_dir_prop},
                "additionalProperties": False,
            },
        },
        {
            "name": "list_datasets",
            "description": "List registered datasets and supported frequencies in the local FreeQuantDB root.",
            "inputSchema": {
                "type": "object",
                "properties": {"data_dir": data_dir_prop},
                "additionalProperties": False,
            },
        },
        {
            "name": "dataset_schema",
            "description": "Inspect fields, column types, time column, and frequencies for a dataset.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "dataset": {"type": "string", "description": "Dataset id or scoped path, e.g. cn/stock/base or cn/etf/base/1m."},
                    "data_dir": data_dir_prop,
                },
                "required": ["dataset"],
                "additionalProperties": False,
            },
        },
        {
            "name": "catalog_entries",
            "description": "Browse local catalog package entries filtered by dataset, frequency, or date range without starting a worker.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "dataset": {"type": "string", "description": "Optional dataset id filter, e.g. cn/stock/base."},
                    "frequency": {"type": "string", "description": "Optional frequency filter, e.g. 1d, 1m."},
                    "start_date": {"type": "string", "description": "Optional inclusive start date (YYYY-MM-DD)."},
                    "end_date": {"type": "string", "description": "Optional inclusive end date (YYYY-MM-DD)."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": MAX_ROW_LIMIT, "description": "Maximum entries to return (default 200)."},
                    "data_dir": data_dir_prop,
                },
                "additionalProperties": False,
            },
        },
        {
            "name": "load_market_data",
            "description": "Load quantitative market data via FreeQuantDB Java query engine. Defaults to auto_download=false (offline-first).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "dataset": {"type": "string", "description": "Dataset path with optional frequency, e.g. cn/etf/base/1m."},
                    "start": {"type": "string", "description": "Optional inclusive start date (YYYY-MM-DD)."},
                    "end": {"type": "string", "description": "Optional inclusive end date (YYYY-MM-DD)."},
                    "instruments": {
                        "oneOf": [{"type": "string"}, {"type": "array", "items": {"type": "string"}}],
                        "description": "Optional instrument code or list of codes, e.g. 510050.SH.",
                    },
                    "factos": {
                        "oneOf": [{"type": "string"}, {"type": "array", "items": {"type": "string"}}],
                        "description": "Optional factor/column names to return alongside instrument and time columns.",
                    },
                    "fields": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Optional exact column projection.",
                    },
                    "adjust": {"type": "string", "description": "Adjustment mode (default: none)."},
                    "allow_partial": {"type": "boolean", "description": "Allow returning locally available subset when some days are missing."},
                    "start_time": {"type": "string", "description": "Optional intraday start timestamp/time filter."},
                    "end_time": {"type": "string", "description": "Optional intraday end timestamp/time filter."},
                    "auto_download": {"type": "boolean", "description": "Fetch missing packages via BT if not locally present (default: false)."},
                    "timeout": {"type": "number", "description": "Optional download timeout in seconds."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": MAX_ROW_LIMIT, "description": "Maximum rows to serialize in response (default 200)."},
                    "data_dir": data_dir_prop,
                },
                "required": ["dataset"],
                "additionalProperties": False,
            },
        },
        {
            "name": "download_market_data",
            "description": "Explicitly download published packages covering a date range via the FreeQuantDB worker.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "dataset": {"type": "string", "description": "Dataset path with optional frequency, e.g. cn/stock/base/1d."},
                    "start": {"type": "string", "description": "Optional inclusive start date (YYYY-MM-DD)."},
                    "end": {"type": "string", "description": "Optional inclusive end date (YYYY-MM-DD)."},
                    "instruments": {
                        "oneOf": [{"type": "string"}, {"type": "array", "items": {"type": "string"}}],
                        "description": "Optional instrument code or list for validation/selection.",
                    },
                    "background": {"type": "boolean", "description": "Queue download in background without waiting (default: false)."},
                    "timeout": {"type": "number", "description": "Optional wait timeout in seconds."},
                    "data_dir": data_dir_prop,
                },
                "required": ["dataset"],
                "additionalProperties": False,
            },
        },
        {
            "name": "refresh_catalog",
            "description": "Synchronize magnet catalog descriptors from configured or supplied source.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "source": {"type": "string", "description": "Optional catalog source URL or directory."},
                    "data_dir": data_dir_prop,
                },
                "additionalProperties": False,
            },
        },
    ]


class McpServer:
    """Minimal JSON-RPC 2.0 MCP server delegating market/catalog calls to Java-backed fqdb APIs."""

    def __init__(self, data_dir: str | Path | None = None):
        self.data_dir = Path(data_dir) if data_dir is not None else None

    def _bound_limit(self, value: Any) -> int:
        if value is None:
            return DEFAULT_ROW_LIMIT
        if isinstance(value, bool) or not isinstance(value, int) or value < 1 or value > MAX_ROW_LIMIT:
            raise ValueError(f"limit must be an integer between 1 and {MAX_ROW_LIMIT}")
        return value

    def _call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        root = _data_root_arg(arguments, self.data_dir)
        if name == "status":
            config = Config(root).ensure()
            client = Client(config)
            if client.endpoint() is not None:
                status = client.get("/api/status")
                return {
                    "service_running": True,
                    "data_dir": str(config.root),
                    "provider": status.get("provider"),
                    "background_active": status.get("background_active"),
                    "datasets_count": len(status.get("datasets", ())),
                    "tasks_count": len(status.get("tasks", ())),
                    "transfers_count": len(status.get("transfers", ())),
                    "provision": status.get("provision"),
                }
            store = Store(config.root, check_available=config.check_available)
            return {
                "service_running": False,
                "data_dir": str(config.root),
                "provider": False,
                "provider_configured": config.read()["provider"],
                "datasets": [item["id"] for item in store.datasets()],
                "active_entries_count": len(store.entries()),
            }

        if name == "list_datasets":
            config = Config(root).ensure()
            store = Store(config.root, check_available=config.check_available)
            ids = list_datasets(data_dir=config.root)
            descriptors = {item["id"]: item for item in store.datasets()}
            return {
                "data_dir": str(config.root),
                "datasets": [
                    {
                        "id": dataset_id,
                        "frequencies": descriptors[dataset_id].get("frequencies", []),
                        "time_column": descriptors[dataset_id].get("time_column"),
                        "description": descriptors[dataset_id].get("description"),
                    }
                    for dataset_id in ids
                ],
            }

        if name == "dataset_schema":
            return dataset_schema(arguments["dataset"], data_dir=root)

        if name == "catalog_entries":
            config = Config(root).ensure()
            limit = self._bound_limit(arguments.get("limit"))
            packages = MagnetCatalog(config.root).scan(readonly=True)["packages"]
            start_date = arguments.get("start_date")
            end_date = arguments.get("end_date")
            selected = manage("catalog.entries", {
                "dataset": arguments.get("dataset") or None,
                "frequency": arguments.get("frequency") or None,
                "first": day(start_date) if start_date else None,
                "last": day(end_date) if end_date else None,
                "packages": [
                    {key: pkg[key] for key in ("dataset", "frequency", "start_date", "end_date")}
                    for pkg in packages
                ],
            })
            matched = [packages[index] for index in selected]
            return {
                "data_dir": str(config.root),
                "total_entries": len(matched),
                "truncated": len(matched) > limit,
                "entries": matched[:limit],
            }

        if name == "load_market_data":
            limit = self._bound_limit(arguments.get("limit"))
            frame = load(
                arguments["dataset"],
                start=arguments.get("start"),
                end=arguments.get("end"),
                instruments=arguments.get("instruments"),
                factos=arguments.get("factos"),
                fields=arguments.get("fields"),
                data_dir=root,
                adjust=arguments.get("adjust", "none"),
                allow_partial=bool(arguments.get("allow_partial", False)),
                start_time=arguments.get("start_time"),
                end_time=arguments.get("end_time"),
                auto_download=bool(arguments.get("auto_download", False)),
                timeout=arguments.get("timeout"),
            )
            total_rows = len(frame)
            sliced = frame.iloc[:limit]
            columns = list(sliced.columns)
            rows = [
                {column: _json_scalar(value) for column, value in zip(columns, record)}
                for record in sliced.itertuples(index=False, name=None)
            ]
            return {
                "dataset": arguments["dataset"],
                "columns": columns,
                "dtypes": {column: str(dtype) for column, dtype in sliced.dtypes.items()},
                "total_rows": total_rows,
                "returned_rows": len(rows),
                "truncated": total_rows > limit,
                "rows": rows,
            }

        if name == "download_market_data":
            return download(
                arguments["dataset"],
                start=arguments.get("start"),
                end=arguments.get("end"),
                instruments=arguments.get("instruments"),
                data_dir=root,
                background=bool(arguments.get("background", False)),
                timeout=arguments.get("timeout"),
            )

        if name == "refresh_catalog":
            config = Config(root).ensure()
            source = arguments.get("source")
            payload = {"source": str(source)} if source is not None else {}
            return Client(config).call("catalog_refresh", payload)

        raise KeyError(f"Unknown tool: {name}")

    def handle_message(self, message: dict[str, Any]) -> dict[str, Any] | None:
        msg_id = message.get("id")
        method = message.get("method")
        if not isinstance(method, str):
            return self._error(msg_id, -32600, "Invalid Request: missing string method")
        params = message.get("params") or {}
        if not isinstance(params, dict):
            return self._error(msg_id, -32602, "Invalid params: expected object")

        if method.startswith("notifications/"):
            return None

        if method == "initialize":
            return self._result(msg_id, {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {"tools": {}, "resources": {}},
                "serverInfo": {"name": "fqdb", "version": __version__},
            })
        if method == "ping":
            return self._result(msg_id, {})
        if method == "tools/list":
            return self._result(msg_id, {"tools": _tool_definitions()})
        if method == "tools/call":
            tool_name = params.get("name")
            arguments = params.get("arguments") or {}
            if not isinstance(tool_name, str) or not isinstance(arguments, dict):
                return self._error(msg_id, -32602, "Invalid tools/call parameters")
            try:
                payload = self._call_tool(tool_name, arguments)
                return self._result(msg_id, {
                    "content": [{"type": "text", "text": json.dumps(payload, ensure_ascii=False, default=str)}],
                    "structuredContent": payload,
                    "isError": False,
                })
            except KeyError as exc:
                return self._error(msg_id, -32602, str(exc))
            except Exception as exc:
                return self._result(msg_id, {
                    "content": [{"type": "text", "text": f"{type(exc).__name__}: {exc}"}],
                    "isError": True,
                })
        if method == "resources/list":
            return self._result(msg_id, {
                "resources": [{
                    "uri": SKILL_RESOURCE_URI,
                    "name": "fqdb-skill",
                    "description": "FreeQuantDB Agent Skill usage and dataset reference",
                    "mimeType": "text/markdown",
                }],
            })
        if method == "resources/read":
            uri = params.get("uri")
            if uri != SKILL_RESOURCE_URI:
                return self._error(msg_id, -32602, f"Unknown resource URI: {uri}")
            return self._result(msg_id, {
                "contents": [{
                    "uri": SKILL_RESOURCE_URI,
                    "mimeType": "text/markdown",
                    "text": read_skill(),
                }],
            })
        return self._error(msg_id, -32601, f"Method not found: {method}")

    @staticmethod
    def _result(msg_id: Any, result: dict[str, Any]) -> dict[str, Any] | None:
        if msg_id is None:
            return None
        return {"jsonrpc": "2.0", "id": msg_id, "result": result}

    @staticmethod
    def _error(msg_id: Any, code: int, message: str) -> dict[str, Any] | None:
        if msg_id is None:
            return None
        return {"jsonrpc": "2.0", "id": msg_id, "error": {"code": code, "message": message}}


def run_stdio(data_dir: str | Path | None = None, *, stdin=None, stdout=None) -> None:
    """Serve MCP JSON-RPC 2.0 requests line-by-line until EOF."""
    reader = sys.stdin if stdin is None else stdin
    writer = sys.stdout if stdout is None else stdout
    server = McpServer(data_dir=data_dir)
    for raw in reader:
        line = raw.strip()
        if not line:
            continue
        try:
            request = json.loads(line)
        except json.JSONDecodeError as exc:
            reply = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": f"Parse error: {exc}"}}
        else:
            if not isinstance(request, dict):
                reply = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32600, "message": "Invalid Request: expected JSON object"},
                }
            else:
                reply = server.handle_message(request)
        if reply is not None:
            writer.write(json.dumps(reply, ensure_ascii=False) + "\n")
            writer.flush()
