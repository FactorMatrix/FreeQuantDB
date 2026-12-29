"""Run installed data producers locally. The resident JVM owns verification jobs."""

from fqdb import api
from fqdb.adapters.base import FetchRequest, adapter as resolve_adapter
from fqdb.backend.repositories.metadata import Store
from fqdb.backend.spring import manage
from fqdb.publish.publisher import Publisher
from fqdb.schema.base import Dataset
from fqdb.util import day


def configure(identity, adapter, settings=None, *, authorize_real=False):
    config = api.client().config
    settings = settings or {}
    identity = manage("source.configure_fields", {"id": identity, "settings_keys": tuple(settings)})
    provider = resolve_adapter(adapter, settings)
    item = {"id": identity, "adapter": adapter, "settings": settings}
    updated = manage("source.configure", {
        "current": config.read()["source_adapters"], "item": item,
        "real": provider.real_network, "allow_real": provider.real_network, "authorized": authorize_real,
    })
    config.update(source_adapters=updated)
    return item


def list():
    configured = api.client().config.read()["source_adapters"]
    return {"sources": [
        {"id": row["id"], "adapter": row["adapter"],
         "availability": resolve_adapter(row["adapter"], row["settings"]).availability()}
        for row in configured
    ]}


def fetch(
    source, scope, start_date=None, end_date=None, *, symbols=None,
    version=1, dry_run=True, background=False, authorize_real=False,
):
    """Produce in the caller's adapter environment, optionally verifying in the background."""
    client = api.client()
    config = client.config
    selected = manage("source.lookup", {"id": source, "current": config.read()["source_adapters"]})
    provider = resolve_adapter(selected["adapter"], selected["settings"])
    store = Store(config.root, check_available=config.check_available)
    raw = store.schema(scope)
    fields = raw.get("fields") or {}
    daily = "trading_date" in fields
    schema = Dataset.from_registry(raw, daily=daily)
    calendar = raw.get("calendar")
    if calendar is None and isinstance(raw.get("calendars"), dict):
        calendar = raw["calendars"].get("1d" if daily else "1m", ())
    plan = manage("source.request", {
        "scope": scope, "supported": True,
        "calendar": [*(calendar or ())], "version": version,
        "start_date": day(start_date), "end_date": day(end_date), "dry_run": dry_run,
        "symbols": [symbols] if isinstance(symbols, str) else symbols or [],
        "real": provider.real_network, "authorized": authorize_real,
    })
    if plan["dry_run"]:
        return {**plan, "network_performed": False}
    request = FetchRequest(**plan["request"])
    frame = provider.fetch(request, schema)
    external = frame.attrs.get("trading_dates")
    mode = manage("source.rows", {
        "daily": daily, "rows": len(frame), "has_trading_date": "trading_date" in frame,
        "external_count": len(external) if external is not None else None,
    })
    dates = external if mode == "external" else frame["trading_date"]
    missing = manage("source.verify", {
        **plan["request"], "expected": plan["expected"], "empty": frame.empty,
        "actual_dates": sorted({day(str(value)[:10]) for value in dates}),
        "actual_symbols": sorted(set(frame["instrument"])),
    })
    entries = []
    if not frame.empty:
        entries = Publisher(store).publish(scope, frame, version=plan["version"],
                                           trading_dates=external if mode == "external" else None)["entries"]
    if entries and manage("source.action", {"background": background, "dry_run": dry_run}):
        return client.call("job_submit", {"kind": "verify_publication",
                           "args": {"identities": [entry["info_hash"] for entry in entries]}})
    return {"published": entries, "missing_dates": missing, "network_performed": provider.real_network}
