from __future__ import annotations

from .service.client import Client
from .startup import autostart_enabled, select_client


def init(data_dir=None):
    connection, outgoing = select_client(data_dir, persist=True, activate=autostart_enabled())
    config = connection.config
    result = {"data_dir": str(config.root), "provider": config.read()["provider"], "layout": config.layout}
    if outgoing:
        result["previous_backgrounds"] = outgoing
    return result


def client():
    return Client()


def sync(
    dataset,
    frequency=None,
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
            "dataset": dataset,
            "frequency": frequency,
            "start_date": start_date,
            "end_date": end_date,
            "year": year,
            "month": month,
            "granularity": granularity,
            "allow_daily_fallback": allow_daily_fallback,
        },
    )
    return result if background else connection.wait(result, timeout)


def update(source=None):
    from .catalog import refresh

    return refresh(source)


def get_price(instruments=None, start_date=None, end_date=None, **options):
    """Read verified local market data through the SDK query contract."""
    from .query import load
    from .schema.assets import DEFAULT_DATASET

    dataset = options.pop("dataset", DEFAULT_DATASET)
    frequency = options.pop("frequency", "1d")
    adjust = options.pop("adjust_type", "none")
    limit, offset = options.pop("limit", None), options.pop("offset", 0)
    if len(dataset.split("/")) == 3:
        dataset = f"{dataset}/{frequency}"
    frame = load(dataset, start_date, end_date, instruments=instruments,
                 adjust=adjust, auto_download=False, **options)
    return frame.iloc[offset:None if limit is None else offset + limit].reset_index(drop=True)


class Report(dict):
    @property
    def summary(self):
        return self["summary"]


def check(dataset, frequency=None, **options):
    return Report(client().call("check", {"dataset": dataset, "frequency": frequency, **options}))


def repair(report, dry_run=True, background=False, timeout=300):
    connection = client()
    result = connection.call("repair", {"report": report, "dry_run": dry_run})
    return result if dry_run or background else connection.wait(result, timeout)


def register_dataset(descriptor):
    return client().call("register", descriptor.to_dict() if hasattr(descriptor, "to_dict") else descriptor)


def get_schema(dataset, frequency=None, *, data_dir=None, physical_types=None):
    """Query the structured schema.json v1 definition for a dataset via the Java backend."""
    import json
    from pathlib import Path
    from .backend.spring import manage

    scope = f"{dataset}/{frequency}" if frequency else dataset
    root = Path(data_dir).expanduser().resolve() if data_dir else client().config.root
    index_path = root / "catalog" / scope / "index.json"
    fields = []
    if index_path.is_file():
        fields = list(json.loads(index_path.read_text(encoding="utf-8")).get("fields") or [])
    return manage("catalog.schema", {
        "root": str(root),
        "scope": scope,
        "fields": fields,
        "physical_types": dict(physical_types or {}),
    })


def add_source(source):
    return client().call("source", {"source": str(source)})


def subscribe(dataset=None, frequency=None, *, interval=None, download=False, **options):
    """Save a catalog check or opt into downloads in the shared background."""
    return client().call(
        "subscribe",
        {
            "dataset": dataset,
            "frequency": frequency,
            **({"interval": interval} if interval is not None else {}),
            "download": download,
            **options,
        },
    )


def datasets():
    return client().get("/api/status")["datasets"]


def tasks():
    return client().get("/api/status")["tasks"]
