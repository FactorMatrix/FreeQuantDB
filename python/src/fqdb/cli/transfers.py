"""Download scope, validation and task commands."""

from argparse import SUPPRESS
from functools import partial

from .. import jobs
from ..backend.spring import wait_native_job
from .upgrade import handle_update


def _scope_args(parser, *, subscription=False):
    dataset = {"nargs": "?"} if subscription else {}
    parser.add_argument("scope", help="Catalog scope path such as cn/stock/base/1d or cn/stock/base/1m", **dataset)
    parser.add_argument("--start-date")
    parser.add_argument("--end-date")
    if not subscription:
        parser.add_argument("--year", type=int)
        parser.add_argument("--month", type=int)


def _package_options(parser):
    parser.add_argument(
        "--granularity",
        choices=["auto", "day", "month", "year"],
        help="Select available packages covering the range (default), or request a specific package kind",
    )
    parser.add_argument(
        "--daily-fallback",
        dest="allow_daily_fallback",
        action="store_true",
        help="Explicitly use daily seeds if the requested month/year package is unavailable",
    )


def _action(client, args, *, action):
    return client.call(action, args)


def _transfer(client, args, *, command):
    client.config.check_available()
    if args.get("background"):
        client.ensure()
    return wait_native_job("cli.transfer", {
        "root": str(client.config.root), "command": command, "body": args,
    })["value"]


def _repair(client, args):
    execute = args.pop("execute")
    report = client.call("check", args)
    result = client.call("repair", {"report": report, "dry_run": not execute})
    return client.wait(result) if execute else result


def _jobs(_, args):
    if args["operation"] == "list":
        return jobs.list()
    if not args["id"]:
        raise ValueError("jobs status/cancel requires a job id")
    handler = jobs.status if args["operation"] == "status" else jobs.cancel
    return handler(args["id"])


def register(cli):
    plan = cli.add("plan", "Preview a download without transferring data", partial(_transfer, command="plan"))
    _scope_args(plan)
    _package_options(plan)
    for name, description in (
        ("sync", "Download the selected data range"),
        ("download", "Download a day, month, year or custom range"),
    ):
        download = cli.add(name, description, partial(_transfer, command=name))
        _scope_args(download)
        _package_options(download)
        download.add_argument("--background", action="store_true")
    check = cli.add("check", "Check local files and data quality", partial(_action, action="check"))
    _scope_args(check)
    check.add_argument("--deep", action="store_true")
    repair = cli.add("repair", "Preview repairs; --execute downloads the required files", _repair)
    _scope_args(repair)
    repair.add_argument("--deep", action="store_true")
    repair.add_argument("--execute", action="store_true")
    update = cli.add("update", "Check/upgrade FreeQuantDB, or refresh the magnet catalog with --source", partial(handle_update, catalog_transfer=_transfer))
    update.add_argument("--check", action="store_true", help="Check GitHub Releases for a newer version")
    update.add_argument("--version", help="Install a specific release version")
    update.add_argument("--channel", choices=["stable", "beta"], help="Release channel to query")
    update.add_argument("--wait", action="store_true", help="Wait for an active upgrade to finish")
    update.add_argument("--source", help="Refresh the local magnet catalog from an alternative mirror")
    subscribe = cli.add(
        "subscribe",
        "Schedule catalog checks and optional downloads after Gateway starts",
        partial(_action, action="subscribe"),
    )
    _scope_args(subscribe, subscription=True)
    _package_options(subscribe)
    subscribe.add_argument(
        "--interval", type=int, default=SUPPRESS, help="Seconds between checks (defaults to the service interval)"
    )
    subscribe.add_argument("--at")
    subscribe.add_argument("--timezone", default="UTC")
    subscribe.add_argument(
        "--download", action="store_true", help="Automatically download new packages in the selected scope"
    )
    task = cli.add(
        "task", "Pause, resume, cancel or retry a selected download", partial(_action, action="task")
    )
    task.add_argument("id")
    task.add_argument("operation", choices=["pause", "resume", "cancel", "retry"])
    jobs_command = cli.add("jobs", "List, inspect or cancel submitted jobs", _jobs)
    jobs_command.add_argument("operation", choices=["list", "status", "cancel"])
    jobs_command.add_argument("id", nargs="?")
