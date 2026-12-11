"""Range-based SDK for fetching packages and reading local market data."""

from __future__ import annotations

import json

from filelock import FileLock

from fqdb.backend.query_rules import instruments_filter, requested_price_fields
from fqdb.backend.repositories.market import (
    get_market_price, published_market_schema, validate_market_query,
)
from fqdb.backend.repositories.metadata import Store
from fqdb.backend.repositories.query import MissingDataError
from fqdb.backend.services.sdk_download import plan_status, range_plan, read_policy
from fqdb.backend.spring import manage
from fqdb.config import Config
from fqdb.layout import runtime_path
from fqdb.schema.assets import MARKET_CONTRACTS
from fqdb.schema.market import market_fields
from fqdb.schema.registry import base_dataset
from fqdb.service.client import Client
from fqdb.util import atomic_json, day


def _store(data_dir=None):
    config = Config(data_dir).ensure()
    return Store(config.root, check_available=config.check_available)


def register_alias(name, dataset, frequency, *, data_dir=None):
    value = {"name": name if isinstance(name, str) else None, "dataset": dataset, "frequency": frequency}
    manage("sdk.aliasName", {"name": value["name"]})
    store = _store(data_dir)
    schema = store.dataset(dataset)
    target = manage("sdk.alias", value | {"frequencies": schema.frequencies})
    path = runtime_path(store.root, "state") / "query-aliases.json"
    with FileLock(str(path) + ".lock"):
        aliases = _aliases(store)
        aliases[name] = target
        atomic_json(path, aliases)
    return target


def list_datasets(*, data_dir=None):
    return [d["id"] for d in _store(data_dir).datasets()]


def dataset_schema(dataset, *, data_dir=None):
    store = _store(data_dir)
    aliases = _aliases(store)
    identity = aliases.get(dataset, {}).get("dataset", dataset)
    descriptor = store.dataset(identity)
    for frequency in descriptor.frequencies:
        descriptor = published_market_schema(store, descriptor, frequency)
    return descriptor.to_dict()


def _aliases(store):
    path = runtime_path(store.root, "state") / "query-aliases.json"
    return json.loads(path.read_text()) if path.exists() else {}


def _options(dataset, timeout, *, background=False, auto=True, partial=False):
    # Marshal unsupported Python objects and non-finite numbers as JSON-safe input.
    return manage("sdk.options", {
        "dataset": dataset if isinstance(dataset, str) else None,
        "timeout": None if timeout is None else str(timeout) if type(timeout) in (int, float) else False,
        "background": background if type(background) is bool else None,
        "auto": auto if type(auto) is bool else None,
        "partial": partial if type(partial) is bool else None,
    })


def _request(store, dataset, start, end, options):
    name = dataset if isinstance(dataset, str) else None
    alias = _aliases(store).get(name) if options["lookupAlias"] else None
    return manage("sdk.request", {
        "dataset": name, "alias": alias,
        "start": day(start) if start is not None else None,
        "end": day(end) if end is not None else None,
    })


def _market_descriptor(store, dataset, *, required=False):
    registered = store.dataset(dataset, required=False)
    contracts = [
        f"{market}/{asset}/{kind}" for market, entry in MARKET_CONTRACTS.items()
        for asset, spec in entry.assets.items() for kind in spec.data_types
    ] if registered is None else []
    selection = manage("sdk.descriptor", {
        "dataset": dataset, "registered": registered is not None, "contracts": contracts, "required": required,
    })
    if selection["source"] == "builtin":
        return base_dataset(selection["asset"], market=selection["market"])
    return registered


def _transfer_policy(result, *, background=False, reading=None):
    args = {
        "status": result["status"], "hasTasks": bool(result["task_ids"]), "background": background,
        "reading": reading is not None, "scope": reading,
    }
    policy = manage("sdk.transfer", args)
    if policy["needsDetails"]:
        tasks = [{"id": t["id"], "status": t["status"], "reason": t.get("reason")}
                 for t in result.get("tasks", ())]
        return manage("sdk.transfer", args | {"tasks": tasks, "ids": result["task_ids"]})
    return policy


def _fetch(store, request, timeout, *, background=False, require_complete=False):
    connection = Client(store.root)
    result = connection.call("sdk_download", request | {"require_complete": require_complete}, timeout=None)
    if not _transfer_policy(result, background=background)["wait"]:
        return result
    result = connection.wait(result, timeout)
    if _transfer_policy(result)["grade"]:
        result["status"] = plan_status(result["plan"])
    return result


def download(dataset, start=None, end=None, *, instruments=None, data_dir=None, background=False, timeout=None):
    """Fetch the published packages needed for an inclusive range (daily by default).

    BT packages contain all instruments for each period. A string or list selects
    valid instrument codes without changing the bytes of the shared packages.
    """
    options = _options(dataset, timeout, background=background)
    store = _store(data_dir)
    request = _request(store, dataset, start, end, options)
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
    options = _options(dataset, timeout, auto=auto_download, partial=allow_partial)
    store = _store(data_dir)
    request = _request(store, dataset, start, end, options)
    dataset, frequency = request["dataset"], request["frequency"]
    registered = _market_descriptor(store, dataset, required=True)
    descriptor = published_market_schema(store, registered, frequency)
    preflight = descriptor
    if requested_price_fields(auto_download, fields, factos):
        candidate = market_fields(frequency, asset=descriptor.asset, price_limits=True)
        preflight = descriptor.with_catalog_fields(frequency, list(candidate)) or descriptor
    validate_market_query(preflight, frequency, instruments, fields, adjust, start_time, end_time, factos=factos)
    plan = range_plan(store, **request)
    policy = read_policy(plan, allow_partial, auto=auto_download)
    if policy["fetch"]:
        transfer = _fetch(store, request, timeout, require_complete=policy["requireComplete"])
        outcome = _transfer_policy(transfer, reading=f"{dataset}/{frequency}")
        if outcome["error"]:
            raise MissingDataError(outcome["error"])
        plan = range_plan(store, **request) if outcome["recheck"] else transfer["plan"]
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
        source_hashes=plan["source_hashes"] if policy["pinSources"] else None,
    )
    if plan["unavailable_days"]:
        frame.attrs["unavailable_days"] = plan["unavailable_days"]
    return frame
