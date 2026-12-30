from __future__ import annotations

from .service.client import Client
from .startup import autostart_enabled, select_client


def init(data_dir=None):
    connection, outgoing = select_client(data_dir, persist=True, activate=autostart_enabled())
    config = connection.config
    current = config.read()
    result = {"data_dir": str(config.root), "provider": current["auto_seed"], "layout": config.layout}
    if outgoing:
        result["previous_backgrounds"] = outgoing
    return result


def settings(**updates):
    """Read or update data-root transfer settings (rates in bytes/sec; 0 = unlimited)."""
    connection = client()
    return connection.call("settings", updates) if updates else connection.config.read()


def client():
    return Client()


def sync(
    scope,
    start_date=None,
    end_date=None,
    *,
    year=None,
    month=None,
    granularity=None,
    allow_daily_fallback=False,
    background=False,
    timeout=300,
):
    connection = client()
    result = connection.call(
        "sync",
        {
            "scope": scope,
            "start_date": start_date,
            "end_date": end_date,
            "year": year,
            "month": month,
            "granularity": granularity,
            "allow_daily_fallback": allow_daily_fallback,
        },
    )
    return result if background else connection.wait(result, timeout)


def update(*, check=False, version=None, channel=None, wait=False):
    """Check for or apply a FreeQuantDB software upgrade (use fqdb.catalog.refresh() for catalog sync)."""
    from .cli.upgrade import run_update

    return run_update(client(), check=check, version=version, channel=channel, wait=wait)


def get_price(
    instruments=None,
    start_date=None,
    end_date=None,
    *,
    scope="cn/stock/base/1d",
    adjust_type="none",
    limit=None,
    offset=0,
    **options,
):
    """Convenience reader for local market price bars; delegates directly to load(scope, ...)."""
    from .query import load

    frame = load(
        scope,
        start_date,
        end_date,
        instruments=instruments,
        adjust=adjust_type,
        auto_download=False,
        **options,
    )
    return frame.iloc[offset:None if limit is None else offset + limit].reset_index(drop=True)


class Report(dict):
    @property
    def summary(self):
        return self["summary"]


def check(scope, **options):
    return Report(client().call("check", {"scope": scope, **options}))


def repair(report, dry_run=True, background=False, timeout=300):
    connection = client()
    result = connection.call("repair", {"report": report, "dry_run": dry_run})
    return result if dry_run or background else connection.wait(result, timeout)


def register_dataset(descriptor):
    if hasattr(descriptor, "to_scope_dicts"):
        return {scope: client().call("register", body) for scope, body in descriptor.to_scope_dicts().items()}
    return client().call("register", descriptor)


def get_schema(scope, *, data_dir=None, physical_types=None):
    """Query the structured schema.json v1 definition for a dataset scope via the Java backend."""
    import json
    from pathlib import Path
    from .backend.spring import wait_native_job

    root = Path(data_dir).expanduser().resolve() if data_dir else client().config.root
    index_path = root / "catalog" / scope / "index.json"
    fields = []
    if index_path.is_file():
        fields = list(json.loads(index_path.read_text(encoding="utf-8")).get("fields") or [])
    return wait_native_job("catalog.schema", {
        "root": str(root),
        "scope": scope,
        "fields": fields,
        "physical_types": dict(physical_types or {}),
    })["value"]


def add_source(source):
    return client().call("source", {"source": str(source)})


def subscribe(scope=None, *, interval=None, download=False, **options):
    """Save a catalog check or opt into downloads for a canonical scope in the shared background."""
    payload = {
        **({"scope": scope} if scope is not None else {}),
        **({"interval": interval} if interval is not None else {}),
        "download": download,
        **options,
    }
    return client().call("subscribe", payload)


def datasets():
    return client().get("/api/status")["datasets"]


def tasks():
    return client().get("/api/status")["tasks"]
