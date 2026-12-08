"""Socket-activated control for one locally managed EasyTier seed service."""

import argparse
from contextlib import suppress
from ipaddress import IPv4Address, IPv4Network
import json
import os
from pathlib import Path
import re
import socket
import struct
import subprocess


DEFAULT_SERVICE = "fqdb-public-easytier.service"
DEFAULT_CONTAINER = "fqdb-public-easytier-seed-1"
MAX_REQUEST = 1024


def _run(*command):
    return subprocess.run(command, capture_output=True, check=True, text=True, timeout=3)


def _address(profile, container):
    try:
        result = _run("docker", "exec", container, "cat", "/tmp/fqdb-easytier-ready.json")
        endpoint = json.loads(result.stdout)
        ip, port = IPv4Address(endpoint["ip"]), endpoint["port"]
        if ip in IPv4Network(profile["ipv4_subnet"]) and type(port) is int and 1 <= port <= 65535:
            return str(ip), port
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError):
        pass
    return None, None


def _status(profile, service, container):
    result = _run("systemctl", "show", "--property=ActiveState,UnitFileState", service)
    fields = dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)
    state = fields["ActiveState"]
    ip, port = _address(profile, container) if state == "active" else (None, None)
    return {
        "enabled": fields["UnitFileState"] == "enabled",
        "network_name": profile["network_name"],
        "ip": ip,
        "port": port,
        "starting": state in ("activating", "deactivating") or (state == "active" and ip is None),
        "error": "组网服务启动失败，请重试。" if state == "failed" else None,
    }


def _operate(request, profile, service, container):
    if request == {"action": "status"}:
        return _status(profile, service, container)
    if (
        isinstance(request, dict) and request.keys() == {"action", "enabled"}
        and request["action"] == "set" and type(request["enabled"]) is bool
    ):
        command = "enable" if request["enabled"] else "disable"
        _run("systemctl", "--no-block", command, "--now", service)
        return _status(profile, service, container)
    raise ValueError("Invalid request")


def _serve(client, allowed_uid, profile, service, container):
    peer = client.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
    _, uid, _ = struct.unpack("3i", peer)
    if uid != allowed_uid:
        return
    client.settimeout(2)
    try:
        with client.makefile("rb") as stream:
            data = stream.readline(MAX_REQUEST + 1)
        if not data.endswith(b"\n") or len(data) > MAX_REQUEST:
            raise ValueError("Invalid request")
        status = _operate(json.loads(data), profile, service, container)
        reply = {"ok": True, "status": status}
    except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
        reply = {"ok": False, "error": "无法管理公开组网，请稍后重试。"}
    with suppress(OSError):
        client.sendall(json.dumps(reply, ensure_ascii=False).encode() + b"\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--client-uid", required=True, type=int)
    parser.add_argument("--profile", required=True, type=Path)
    parser.add_argument("--service", default=DEFAULT_SERVICE)
    parser.add_argument("--container", default=DEFAULT_CONTAINER)
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.@-]*\.service", args.service):
        parser.error("expected a systemd service name")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", args.container):
        parser.error("expected a Docker container name")
    profile = json.loads(args.profile.read_text())
    with socket.socket(fileno=os.dup(0)) as client:
        _serve(client, args.client_uid, profile, args.service, args.container)
