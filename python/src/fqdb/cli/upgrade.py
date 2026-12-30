"""Unified software upgrade handler shared by `fqdb update` CLI and `fqdb.update()` SDK."""

from __future__ import annotations

import time

from ..backend.spring import manage


def run_update(client, *, check=False, version=None, channel=None, wait=False):
    """Check GitHub Releases or start a verified FreeQuantDB software upgrade."""
    client.config.check_available()
    endpoint = client.endpoint()
    settings = client.config.read()
    if channel:
        settings = {**settings, "upgrade_channel": channel}

    if endpoint is not None:
        if check:
            return client._post(endpoint, "upgrade_check", {}, timeout=30)
        payload = {}
        if version:
            payload["version"] = version
        if channel:
            payload["channel"] = channel
        result = client._post(endpoint, "upgrade_start", payload, timeout=60)
        if wait and result.get("started"):
            return _wait_for_upgrade(client)
        return result

    if check:
        return manage("upgrade.check", {
            "root": str(client.config.root),
            "settings": settings,
            "force": True,
        })
    result = manage("upgrade.start", {
        "root": str(client.config.root),
        "settings": settings,
        "version": version,
        "channel": channel,
        "port": 0,
    })
    if wait and result.get("started"):
        return _wait_for_upgrade(client)
    return result


def handle_update(client, args):
    return run_update(
        client,
        check=bool(args.get("check")),
        version=args.get("version"),
        channel=args.get("channel"),
        wait=bool(args.get("wait")),
    )


def _wait_for_upgrade(client, timeout: float = 300.0):
    deadline = time.monotonic() + timeout
    active = {"starting", "stopping", "verifying", "installing", "restarting", "verifying_health", "rolling_back"}
    last = None
    while time.monotonic() < deadline:
        last = manage("upgrade.status", {
            "root": str(client.config.root),
            "settings": client.config.read(),
        })
        prog = last.get("progress") or {}
        state = prog.get("state")
        if state and state not in active:
            return last
        time.sleep(1.0)
    return last
