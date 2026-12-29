"""Data-root, dashboard and local publication commands."""

from functools import partial
import json
from pathlib import Path


def _init(client, _):
    config = client.config
    settings = config.read()
    return {
        "data_dir": str(config.root),
        "provider": settings["auto_seed"],
        "layout": config.layout,
        "settings": settings,
    }


def _gateway(client, args):
    from ..web import run

    if args["stop"]:
        return client.call("shutdown")
    run(
        open_browser=not args["no_browser"],
        port=args["port"],
        url_only=args["url_only"],
        background=args["background"],
    )


def _service(client, args):
    endpoint = client.endpoint()
    if args["operation"] == "stop":
        return client.call("shutdown") if endpoint else {"status": "stopped"}
    return {"status": "running" if endpoint else "stopped", "url": endpoint["url"] if endpoint else None}


def _status(client, _):
    if client.endpoint() is None:
        return {
            "service_running": False,
            "data_dir": str(client.config.root),
            "provider": False,
            "provider_configured": client.config.read()["auto_seed"],
        }
    return client.get("/api/status")


def _read_view(client, _, *, path, key=None):
    result = client.get(path)
    return result if key is None else result[key]


def _settings(client, args):
    updates = {}
    if args["discovery"] is not None:
        updates["discovery"] = args["discovery"] == "on"
    if args["listen"] is not None:
        updates["listen"] = args["listen"]
    if args["upload_limit"] is not None:
        updates["upload_limit"] = args["upload_limit"]
    if args["download_limit"] is not None:
        updates["download_limit"] = args["download_limit"]
    return client.call("settings", updates) if updates else client.config.read()


def _register_dataset(client, args):
    return client.call("register", json.loads(Path(args["descriptor"]).read_text()))


def _publish(client, args):
    from ..backend.repositories.metadata import Store
    from ..publish.publisher import Publisher

    publisher = Publisher(Store(client.config.root, check_available=client.config.check_available))
    args["granularity"] = args["granularity"] or "day"
    aggregate = args.pop("aggregate")
    dates_file = args.pop("trading_dates_file")
    if aggregate:
        args.pop("version")
        if args.pop("input_path") is not None or dates_file:
            raise ValueError(
                "--aggregate reads verified daily packages; omit input_path and trading-dates-file"
            )
        return publisher.aggregate(**args)
    if dates_file:
        args["trading_dates"] = json.loads(Path(dates_file).read_text())
    if not args["input_path"]:
        raise ValueError("publish requires input_path or --aggregate")
    return publisher.publish(**args)


def _mcp(client, _):
    from ..ai.mcp import run_stdio

    run_stdio(data_dir=client.config.root)


def _skill(_, args):
    from ..ai import SKILL_FILE, install_skill, read_skill

    if args["install"] is not None:
        installed = install_skill(args["install"], overwrite=args["overwrite"])
        return {"installed": str(installed), "source": str(SKILL_FILE)}
    if args["path"]:
        if args["json"]:
            return {"path": str(SKILL_FILE)}
        print(SKILL_FILE)
        return None
    content = read_skill()
    if args["json"]:
        return {"path": str(SKILL_FILE), "content": content}
    print(content, end="" if content.endswith("\n") else "\n")
    return None


def register(cli):
    cli.add("init", "Save a default data root; other commands initialize automatically", _init)
    gateway = cli.add("gateway", "Open the management web UI on this computer", _gateway)
    gateway.add_argument("--no-browser", action="store_true", help="Print the URL without opening a browser")
    mode = gateway.add_mutually_exclusive_group()
    mode.add_argument("--url-only", action="store_true", help="Print a short-lived browser link and exit")
    mode.add_argument("--background", action="store_true", help="Keep the URL open after the command exits")
    mode.add_argument("--stop", action="store_true", help="Turn off background access to the workbench")
    gateway.add_argument("--port", type=int, default=0)
    service = cli.add("service", "Inspect or stop the active worker", _service)
    service.add_argument("operation", choices=["stop", "status"])
    cli.add("status", "Show local status without starting a service", _status)
    settings = cli.add("settings", "Inspect or configure BitTorrent discovery, listener, and rate limits", _settings)
    settings.add_argument(
        "--discovery", choices=("on", "off"), help="Enable or disable DHT and peer discovery"
    )
    settings.add_argument(
        "--listen", help="BitTorrent listen address. With discovery on, 0.0.0.0:PORT opens IPv4 and IPv6."
    )
    settings.add_argument(
        "--upload-limit",
        type=int,
        help="Global seeding upload cap in bytes per second (0 = unlimited)",
    )
    settings.add_argument(
        "--download-limit",
        type=int,
        help="Global download cap in bytes per second (0 = unlimited)",
    )
    cli.add("logs", "Show recent worker logs", partial(_read_view, path="/api/logs"))
    cli.add("datasets", "List registered datasets", partial(_read_view, path="/api/status", key="datasets"))
    cli.add(
        "register", "Register a dataset description from a local JSON file", _register_dataset
    ).add_argument("descriptor")
    publish = cli.add("publish", "Validate and publish local data packages", _publish)
    publish.add_argument("scope", help="Catalog scope path such as cn/stock/base/1d or cn/stock/base/1m")
    publish.add_argument("input_path", nargs="?")
    publish.add_argument("--version", type=int, default=1)
    publish.add_argument(
        "--granularity", choices=["day", "month", "year"], help="Package granularity (default: day)"
    )
    publish.add_argument("--period", help="YYYY, YYYYMM or YYYYMMDD matching the selected granularity")
    publish.add_argument("--trading-dates-file", help="JSON per-row source trading dates for minute input")
    publish.add_argument("--complete", action="store_true", help="Seal the ended period after coverage validation")
    publish.add_argument("--as-of", help="Last checked date within the package, as YYYY-MM-DD")
    publish.add_argument(
        "--aggregate", action="store_true", help="Build a verified month from days or a year from months and days"
    )
    cli.add("mcp", "Run an AI stdio MCP endpoint for local market data", _mcp)
    skill = cli.add("skill", "Print or install the bundled FreeQuantDB Agent Skill", _skill)
    skill.add_argument("--path", action="store_true", help="Print the path to SKILL.md")
    skill.add_argument("--install", metavar="DIRECTORY", help="Install fqdb/SKILL.md under DIRECTORY")
    skill.add_argument("--overwrite", action="store_true", help="Overwrite an existing SKILL.md on install")
    skill.add_argument("--json", action="store_true", help="Output skill metadata as JSON")
