from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from fqdb.backend.query_rules import symbol_patterns
from fqdb.backend.spring import manage, wait_native_job

import pyarrow as pa

from ..schema.assets import asset_contract, market_contract
from ..schema.digest import logical_digest
from ..util import FQDBError
from .quality import RULES


def quality_contract(dataset):
    """Serialize optional process-local market registry overrides for the Java reader."""
    from ..schema.assets import MARKET_CONTRACTS, dataset_parts

    if not isinstance(dataset, str) or len(dataset.split("/")) != 3:
        return {}
    market, asset, _ = dataset_parts(dataset)
    if market not in MARKET_CONTRACTS or asset not in MARKET_CONTRACTS[market].assets:
        return {}
    contract = asset_contract(asset, market=market)
    return {
        "nullable": contract.nullable_fields, "volumeUnits": contract.volume_units,
        "amountUnits": contract.amount_units or market_contract(market).amount_units,
        "priceUnits": contract.price_units, "positiveFields": contract.positive_fields,
        "symbolPatterns": symbol_patterns(asset, market),
    }


def _request(path, entry, schema):
    payload = schema.to_scope_dicts().get(entry.scope, schema.to_dict())
    return manage("file_quality.request", {
        "path": str(path), "schema": payload, "entry": entry.to_dict(), "plugins": list(RULES),
        "contract": quality_contract(schema.id),
    })


def _validate_parquet(path, entry, schema, root=None):
    request = _request(path, entry, schema)
    if entry.sparse and not set(schema.rules).intersection(RULES):
        result = wait_native_job("file_quality.inspect", request)
        return (None, []) if result.get("unindexed") else (result["rows"], result["days"])
    return _codec(request, entry, root)


def _codec(request, entry, root):
    physical = SimpleNamespace(fields=request["fields"], timezone=request["timezone"])
    opened = wait_native_job("file_quality.open", request)
    if opened.get("unindexed"):
        return None, []
    handle = {"id": opened["id"]}
    try:
        staging = Path(root) / ".state" / "tmp" if root else None
        if staging:
            staging.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(prefix="fqdb-quality-", dir=staging) as temporary:
            output = Path(temporary) / "day.arrow"
            while True:
                result = wait_native_job("file_quality.next", handle | {"output": str(output)})
                if result.get("complete"):
                    return result["rows"], result["days"]
                with pa.OSFile(str(output)) as source, pa.ipc.open_stream(source) as ipc:
                    data = ipc.read_all().to_pandas()
                output.unlink()
                data["instrument"] = data.instrument.astype("string")
                date = result["date"]
                data.attrs = {"trading_dates": [date] * len(data)}
                failures = [error for plugin in result["plugins"] for error in RULES[plugin["name"]](data)]
                if failures:
                    raise FQDBError("; ".join(failures))
                # This is the existing canonical PyArrow IPC digest. Java Arrow IPC is
                # only the transport for the already decoded day and cannot sign manifests.
                if not entry.sparse and logical_digest(data, physical) != entry.daily_sources[date]:
                    raise FQDBError("Trading-day row-group index or source digest contradicts physical content")
    finally:
        wait_native_job("file_quality.close", handle)


def codec_answer(request, entry, root):
    try:
        rows, days = _codec(request, entry, root)
        return {"rows": rows, "days": days}
    except Exception as exc:
        return {"error": str(exc)}


def validate_parquet(path, entry, schema, *, root=None):
    """Validate physical columns, row keys and the available date evidence."""
    return _validate_parquet(path, entry, schema, root)[0]


def _cached_stat(cached):
    return {key: cached[key] for key in ("size", "mtime_ns", "verification") if cached and key in cached}


def inspect_file_stat(stat, entry, cached=None):
    return manage("quality.stat_evidence", {
        "size": stat.st_size if stat else None, "mtime": stat.st_mtime_ns if stat else None,
        "expected": entry.size, "cached": _cached_stat(cached),
    })


def inspect_file(root, entry, schema, deep=True, cached=None):
    check = wait_native_job("quality.inspect_local", {
        "root": str(root), "entry": entry.to_dict(), "key": entry.key, "units": schema.units_confirmed,
        "deep": deep, "cached": _cached_stat(cached),
    })
    if "result" in check:
        return check["result"]
    try:
        rows, days = _validate_parquet(Path(check["path"]), entry, schema, root)
        answer = {"rows": rows, "days": days}
    except Exception as exc:
        answer = {"error": str(exc)}
    return manage("quality.inspect_result", {"evidence": check["evidence"], "answer": answer})


@lru_cache(maxsize=64)
def _passed(file, format_status, quality, bt):
    return manage("quality.passed", {"file": file, "format": format_status, "quality": quality, "bt_pieces": bt})


def passed(result):
    return _passed(result["file"], result["format"], result["quality"], result["bt_pieces"])
