from __future__ import annotations

from .config import Config
from .service.client import Client
from .startup import autostart_enabled, select_client


DEFAULT_INTERVAL = 60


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
    """Read price data directly from local Parquet files via PyArrow."""
    import pyarrow.parquet as pq
    import pyarrow.compute as pc
    import pandas as pd
    import pyarrow as pa

    from fqdb.config import Config
    config = Config().ensure()
    root = config.root

    # Find relevant Parquet files in cn/stock/base/1d
    base_path = Path(config.root) / "data" / "cn" / "stock" / "base" / "1d"
    if not base_path.exists():
        return pd.DataFrame()

    # Build filter
    import pyarrow.compute as pc
    filters = []
    if start_date is not None:
        filters.append(("date", ">=", pd.Timestamp(start_date).to_pydatetime()))
    if end_date is not None:
        filters.append(("date", "<=", pd.Timestamp(end_date).to_pydatetime()))
    if instruments:
        filters.append(("instrument", "in", list(instruments)))

    # Read all Parquet files in the directory
    files = list(base_path.rglob("*.parquet"))
    if not files:
        return pd.DataFrame()

    tables = []
    for f in files:
        try:
            tbl = pq.read_table(f)
            if instruments:
                tbl = tbl.filter(pc.field("instrument").isin(instruments))
            if start_date or end_date:
                start_ts = pd.Timestamp(start_date) if start_date else None
                end_ts = pd.Timestamp(end_date) if end_date else None
                if start_ts:
                    tbl = tbl.filter(pc.field("date") >= start_ts.to_pydatetime())
                if end_ts:
                    tbl = tbl.filter(pc.field("date") <= end_ts.to_pydatetime())
            tables.append(tbl)
        except Exception:
            continue

    if not tables:
        return pd.DataFrame()

    table = pa.concat_tables(tables)
    return table.to_pandas()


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


def add_source(source):
    return client().call("source", {"source": str(source)})


def subscribe(dataset=None, frequency=None, *, interval=DEFAULT_INTERVAL, download=False, **options):
    """Save a catalog check or opt into downloads in the shared background."""
    return client().call(
        "subscribe",
        {
            "dataset": dataset,
            "frequency": frequency,
            "interval": interval,
            "download": download,
            **options,
        },
    )


def datasets():
    return client().get("/api/status")["datasets"]


def tasks():
    return client().get("/api/status")["tasks"]
