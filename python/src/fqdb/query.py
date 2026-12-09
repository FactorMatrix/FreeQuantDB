"""Range-based SDK for fetching packages and reading local market data."""

from __future__ import annotations

import json
from math import isfinite

from fqdb.backend.query_rules import check_dates, instruments_filter
from fqdb.backend.repositories.market import (
    get_market_price, published_market_schema, validate_market_query,
)
from fqdb.backend.repositories.metadata import Store
from fqdb.backend.repositories.query import MissingDataError
from fqdb.backend.services.sdk_download import plan_status, range_plan, read_policy
from fqdb.catalog.magnet_manifest import scope_identity
from fqdb.config import Config
from fqdb.layout import runtime_path
from fqdb.schema.assets import MARKET_CONTRACTS
from fqdb.schema.market import PRICE_LIMIT_FIELDS, market_fields
from fqdb.schema.registry import base_dataset
from fqdb.service.client import Client
from fqdb.util import FQDBError, atomic_json, day


def _store(data_dir=None):
    config = Config(data_dir).ensure()
    return Store(config.root, check_available=config.check_available)


def register_alias(name, dataset, frequency, *, data_dir=None):
    if not name or "/" in name:
        raise FQDBError("Alias must be a nonempty name without slashes")
    store = _store(data_dir)
    schema = store.dataset(dataset)
    if frequency not in schema.frequencies:
        raise FQDBError("Alias frequency is not declared by its dataset")
    path = runtime_path(store.root, "state") / "query-aliases.json"
    aliases = _aliases(store)
    aliases[name] = {"dataset": dataset, "frequency": frequency}
    atomic_json(path, aliases)
    return aliases[name]


def list_datasets(*, data_dir=None):
    return [d["id"] for d in _store(data_dir).datasets()]


def dataset_schema(dataset, *, data_dir=None):
    store = _store(data_dir)
    aliases = _aliases(store)
    identity = aliases.get(dataset, {}).get("dataset", dataset)
    descriptor = store.dataset(identity)
    return published_market_schema(store, descriptor, "1d").to_dict()


def _aliases(store):
    path = runtime_path(store.root, "state") / "query-aliases.json"
    return json.loads(path.read_text()) if path.exists() else {}


def _request(store, dataset, start, end, timeout):
    if isinstance(dataset, str) and "/" not in dataset:
        alias = _aliases(store).get(dataset)
        if alias:
            dataset = f"{alias['dataset']}/{alias['frequency']}"
    if isinstance(dataset, str) and dataset.count("/") == 2:
        dataset += "/1d"
    scope = scope_identity(dataset)
    first = day(start) if start is not None else None
    last = day(end) if end is not None else None
    check_dates(first, last)
    if timeout is not None and (
        type(timeout) not in (int, float) or not isfinite(timeout) or timeout < 0
    ):
        raise FQDBError("timeout must be a nonnegative number of seconds or None")
    return {"dataset": scope["dataset"], "frequency": scope["frequency"], "start": first, "end": last}


def _market_descriptor(store, dataset):
    registered = store.dataset(dataset, required=False)
    if registered is not None:
        return registered
    market, asset, data_type = dataset.split("/")
    contract = MARKET_CONTRACTS.get(market)
    if contract and asset in contract.assets and data_type in contract.assets[asset].data_types:
        return base_dataset(asset, market=market)


def _fetch(store, request, timeout, *, background=False, require_complete=False):
    connection = Client(store.root)
    result = connection.call("sdk_download", request | {"require_complete": require_complete}, timeout=None)
    if background or not result["task_ids"]:
        return result
    result = connection.wait(result, timeout)
    if result["status"] == "complete":
        result["status"] = plan_status(result["plan"])
    return result


def download(dataset, start=None, end=None, *, instruments=None, data_dir=None, background=False, timeout=None):
    """Fetch the published packages needed for an inclusive range (daily by default).

    BT packages contain all instruments for each period. A string or list selects
    valid instrument codes without changing the bytes of the shared packages.
    """
    if type(background) is not bool:
        raise FQDBError("background must be a boolean")
    store = _store(data_dir)
    request = _request(store, dataset, start, end, timeout)
    schema = _market_descriptor(store, request["dataset"])
    if schema is None:
        instruments_filter(instruments)
    else:
        validate_market_query(schema, request["frequency"], instruments, None, "none", None, None)
    plan = range_plan(store, **request)
    policy = read_policy(plan)
    if policy["fetch"]:
        return _fetch(store, request, timeout, background=background)
    return {"status": policy["status"], "task_ids": [], "plan": plan}


def load(
    dataset, start=None, end=None, *, instruments=None, factos=None, fields=None, data_dir=None,
    adjust="none", allow_partial=False, start_time=None, end_time=None, auto_download=True, timeout=None,
):
    """Read market data for an inclusive date range, fetching missing packages as needed.

    The path can include its frequency (e.g. cn/stock/base/1m). Omit instruments
    for all rows, or supply one code or a list. Omit factos for all columns, or
    pass a field name or list to keep those fields after the instrument and time
    columns. fields requests an exact projection. auto_download=False reads offline.
    """
    if type(auto_download) is not bool or type(allow_partial) is not bool:
        raise FQDBError("auto_download and allow_partial must be booleans")
    store = _store(data_dir)
    request = _request(store, dataset, start, end, timeout)
    dataset, frequency = request["dataset"], request["frequency"]
    registered = _market_descriptor(store, dataset)
    if registered is None:
        raise FQDBError(f"No market query contract for {dataset}")
    descriptor = published_market_schema(store, registered, frequency)
    preflight = descriptor
    names = [factos] if isinstance(factos, str) else (factos if factos is not None else fields)
    if auto_download and isinstance(names, (list, tuple)) and any(
        isinstance(field, str) and field in PRICE_LIMIT_FIELDS for field in names
    ):
        candidate = market_fields(frequency, asset=descriptor.asset, price_limits=True)
        preflight = descriptor.with_catalog_fields(frequency, list(candidate)) or descriptor
    validate_market_query(preflight, frequency, instruments, fields, adjust, start_time, end_time, factos=factos)
    plan = range_plan(store, **request)
    policy = read_policy(plan, allow_partial)
    if auto_download and policy["fetch"]:
        transfer = _fetch(store, request, timeout, require_complete=not allow_partial)
        if transfer["status"] in ("timeout", "failed"):
            failures = [
                f"{row['id']} ({row.get('reason') or row['status']})"
                for row in transfer.get("tasks", []) if row["status"] in ("paused", "failed", "cancelled")
            ]
            tasks = ", ".join(failures or transfer["task_ids"])
            raise MissingDataError(f"Download {transfer['status']} for {dataset}/{frequency}: {tasks}")
        # A transfer may finish while another process refreshes the catalog or changes the local copy.
        plan = range_plan(store, **request) if transfer["task_ids"] else transfer["plan"]
        descriptor = published_market_schema(store, registered, frequency)
        policy = read_policy(plan, allow_partial)
    if preflight != descriptor:
        validate_market_query(descriptor, frequency, instruments, fields, adjust, start_time, end_time, factos=factos)
    if policy["error"]:
        raise MissingDataError(policy["error"])
    frame = get_market_price(
        store, dataset, instruments, plan["start"], plan["end"], frequency=frequency, fields=fields,
        start_time=start_time, end_time=end_time, adjust_type=adjust, allow_partial=allow_partial,
        all_instruments=instruments is None, descriptor=descriptor, factos=factos,
        published_days=policy["days"],
        source_hashes=plan["source_hashes"] if plan["catalog_known"] else None,
    )
    if plan["unavailable_days"]:
        frame.attrs["unavailable_days"] = plan["unavailable_days"]
    return frame
