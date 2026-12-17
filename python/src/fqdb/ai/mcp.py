"""SDK transport for Spring's MCP stdio server."""

import json
import sys

from fqdb.backend.spring import wait_native_job
from fqdb.catalog.magnet import default_catalog_source
from fqdb.config import _selection
from fqdb.service.client import Client

PROTOCOL_VERSION = "2024-11-05"
SKILL_RESOURCE_URI = "fqdb://skill"


class McpServer:
    def __init__(self, data_dir=None):
        self.data_dir = data_dir

    def _line(self, line):
        selection = _selection(self.data_dir) | {"default_source": default_catalog_source()}
        args = {"line": line, "root": selection["explicit"] or selection["process"] or selection["environment"],
                "selection": selection}
        result = wait_native_job("mcp.request", args)
        if "start" in result:
            # No transfer has been submitted yet. Launch only on Java's explicit request.
            try:
                Client(result["start"]).ensure()
            except Exception as exc:
                args["start_error"] = str(exc)
            args["attempted"] = True
            result = wait_native_job("mcp.request", args)
        return result["response"]

    def handle_message(self, message):
        return self._line(json.dumps(message, ensure_ascii=False))


def run_stdio(data_dir=None, *, stdin=None, stdout=None):
    reader = sys.stdin if stdin is None else stdin
    writer = sys.stdout if stdout is None else stdout
    server = McpServer(data_dir)
    for line in reader:
        response = server._line(line)
        if response is not None:
            writer.write(json.dumps(response, ensure_ascii=False) + "\n")
            writer.flush()
