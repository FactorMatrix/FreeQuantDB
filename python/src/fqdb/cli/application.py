"""Argument parsing, data-root selection, and command execution."""

from __future__ import annotations

import argparse
import json
import sys

from ..backend.spring import manage
from ..startup import autostart_enabled, select_client
from . import catalogs, local, sharing, transfers


def _data_dir_argument(parser):
    parser.add_argument(
        "-d",
        "--data-dir",
        metavar="DIRECTORY",
        help="Use and save this data root (otherwise configured root or ~/.fqdb)",
    )


class CommandLine:
    def __init__(self):
        self.root_options = argparse.ArgumentParser(prog="fqdb", add_help=False, allow_abbrev=False)
        _data_dir_argument(self.root_options)
        self.parser = argparse.ArgumentParser(
            prog="fqdb",
            description="Manage local data from the command line, web UI or Python.",
            epilog="Start with: python -m fqdb gateway. Use COMMAND -h to see its options.",
            parents=[self.root_options],
            allow_abbrev=False,
        )
        self.commands = self.parser.add_subparsers(dest="command", required=True)

    def add(self, name, description, handler):
        command = self.commands.add_parser(
            name, help=description, description=description, parents=[self.root_options], allow_abbrev=False
        )
        command.set_defaults(handler=handler)
        return command

    def run(self, argv):
        # Parse the shared option separately so it also works after a subcommand.
        root, rest = self.root_options.parse_known_args(argv)
        args = vars(self.parser.parse_args(rest))
        handler = args.pop("handler")
        command = args.pop("command")
        args.pop("data_dir")
        try:
            if command == "skill":
                if root.data_dir is not None:
                    raise ValueError("fqdb skill does not use --data-dir")
                result = handler(None, args)
                if result is not None:
                    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
                return
            if command == "easytier":
                if root.data_dir is not None:
                    raise ValueError("Use the EasyTier instance directory in its local profile")
                if args["operation"] == "init":
                    from fqdb.easytier.worker import initialize

                    print(initialize(args["directory"]))
                else:
                    from ..easytier import run

                    try:
                        run(args["config"], args["worker_user"])
                    except KeyboardInterrupt:
                        return
                return
            if isinstance(args.get("dataset"), str):
                args.update(manage("manifest.cli_scope", {
                    "scope": args["dataset"], "dailyDefault": command in {"publish", "sources"},
                }))
            selection = manage("worker.cli", {
                "command": command, "operation": args.get("operation"), "stop": args.get("stop", False),
                "root": root.data_dir is not None, "automatic": autostart_enabled(),
            })
            client, _ = select_client(root.data_dir, **selection)
            result = handler(client, args)
            if result is not None:
                print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
        except Exception as exc:
            self.parser.exit(1, f"{self.parser.prog}: {exc}\n")


def main(argv=None):
    command_line = CommandLine()
    for group in (local, transfers, sharing, catalogs):
        group.register(command_line)
    overlay = command_line.add("easytier", "Use an isolated Linux EasyTier BT instance", None)
    commands = overlay.add_subparsers(dest="operation", required=True)
    commands.add_parser("init", help="Initialize an empty instance directory").add_argument("directory")
    start = commands.add_parser("run", help="Run until interrupted, using a local profile")
    start.add_argument("--config", required=True)
    start.add_argument("--worker-user", help="Unprivileged local account (default: invoking sudo user)")
    command_line.run(sys.argv[1:] if argv is None else argv)
