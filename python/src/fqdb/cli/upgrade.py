"""CLI handler for `fqdb update` (version check/upgrade with legacy --source catalog refresh)."""

from __future__ import annotations

import time

from ..backend.spring import manage, wait_native_job


def handle_update(client, args, *, catalog_transfer):
    # Preserve backwards compatibility: `fqdb update --source <mirror>` refreshes the magnet catalog.
    if args.get("source"):
        return catalog_transfer(client, {"source": args["source"]}, command="update")

    check_only = bool(args.get("check"))
    version = args.get("version")
    channel = args.get("channel")
    wait = bool(args.get("wait"))
    # If the user ran bare `fqdb update` with no flags and a catalog is already configured,
    # still check/upgrade only when explicitly requested via --check/--version/--channel/--wait,
    # OR let `fqdb update` perform version check & upgrade when appropriate.
    client.config.check_available()
    endpoint = client.endpoint()
    settings = client.config.read()
    if channel:
        settings = {**settings, "upgrade_channel": channel}

    if endpoint is not None:
        if check_only:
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

    if check_only:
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
