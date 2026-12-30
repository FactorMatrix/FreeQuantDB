"""Python bridge for user-controlled seeding and upload priority."""

from .backend.spring import manage
from .layout import runtime_path
from .startup import autostart_enabled

from fqdb import api


def start(scopes=None, upload_limit=None, **options):
    """Explicitly prepare/share local data until stop(); no data returns disabled.

    Omitted options retain configured scopes/limits; a fresh root shares all
    eligible local packages. No gateway or prior CLI initialization is needed.
    """
    args = dict(options)
    if scopes is not None:
        args["scopes"] = [scopes] if isinstance(scopes, str) else list(scopes)
    if upload_limit is not None:
        args["upload_limit"] = upload_limit
    client = api.client()
    result = client.call("provider_start", args)
    if autostart_enabled():
        client.activate(explicit=True)
    return result


def run(scopes=None, upload_limit=None, *, data_dir=None, **options):
    """Run a scoped foreground sharing session until Ctrl+C or script exit.

    No eligible local data returns promptly with a truthful preparation result.
    data_dir uses init() and saves that directory as the Python/CLI selection.
    """
    import os
    import time

    if data_dir is not None:
        api.init(data_dir)
    client = api.client()
    parent_pid = os.getpid()
    result = start(scopes, upload_limit, parent_pid=parent_pid, **options)
    if not result["provider"]:
        return result | {"enabled": False}
    try:
        while client.endpoint() is not None:
            status = client.get("/api/status")
            if not manage("seeding.foreground", {
                "enabled": status["provider"], "parent": parent_pid, "owner": status.get("provider_parent_pid"),
            }):
                break
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        if client.endpoint() is not None:
            client.call("provider_stop", {"parent_pid": parent_pid})
    return result | {
        "provider": False,
        "enabled": False,
        "provision": result["provision"] | manage("seeding.foreground", {"closed": True}),
    }


def stop():
    """Pause sharing and keep it paused across background activations."""
    client = api.client()
    from filelock import FileLock, Timeout
    import time
    from fqdb.util import FQDBError

    deadline = time.monotonic() + 45
    while client.endpoint() is None:
        try:
            with FileLock(runtime_path(client.config.root, "state") / "service.lock", timeout=0):
                view = manage("seeding.offline", {"stop": True})
                change = view.pop("settings_change")
                return view | {"settings": client.config.update(**change)}
        except Timeout:
            # A stopped HTTP server may still be releasing native BT resources.
            # Wait rather than letting Client.call create a replacement owner.
            if time.monotonic() >= deadline:
                raise FQDBError("Existing service is still starting or stopping; retry when it has settled")
            time.sleep(0.1)
    return client.call("provider_stop") | {"enabled": False, "service_running": True}


def status():
    client = api.client()
    if client.endpoint() is None:
        settings = client.config.read()
        return manage("seeding.offline", {"rules": settings.get("priority_rules", [])}) | {"settings": settings}
    raw = client.get("/api/status")
    status = {k: raw[k] for k in ("provider", "transfers", "settings")}
    return status | {
        "provision": raw["provision"],
        "enabled": status["provider"],
        "service_running": True,
        "priority": client.call("priority_list"),
    }


def set_priority(ip, level="high", *, enabled=True, note="", reconnect=False):
    return api.client().call(
        "priority_set", {"ip": ip, "level": level, "enabled": enabled, "note": note, "reconnect": reconnect}
    )


def priorities():
    return status()["priority"]


def remove_priority(ip):
    return api.client().call("priority_remove", {"ip": ip})


def enable_priority(ip, enabled=True):
    return api.client().call("priority_enable", {"ip": ip, "enabled": enabled})
