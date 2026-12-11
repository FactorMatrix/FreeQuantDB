"""Marshal query criteria and schema metadata. Tables and Arrow masks stay in the native reader."""

from functools import lru_cache
import json

from fqdb.backend.spring import manage
from fqdb.schema.assets import asset_contract


def _wire_names(value):
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, (list, tuple)) and all(isinstance(item, str) for item in value):
        return list(value)
    return False  # Non-string Python objects are invalid and need not be serialized.


def symbol_patterns(asset, market):
    contract = asset_contract(asset, market=market)
    return {venue: contract.exchange_patterns.get(venue, contract.symbol_pattern).pattern for venue in contract.exchanges}


def instruments_filter(instruments):
    return manage("query.instruments", {"instruments": _wire_names(instruments)})


def selection(allowed, keys, frequency, instruments, fields, adjust, bounds, *, factos=None, asset=None, market=None):
    return manage("query.select", {
        "allowed": list(allowed), "keys": keys, "frequency": frequency, "instruments": _wire_names(instruments),
        "fields": _wire_names(fields), "factos": _wire_names(factos), "adjust": adjust if isinstance(adjust, str) else None,
        "startTime": bounds[0].isoformat() if bounds[0] is not None else None,
        "endTime": bounds[1].isoformat() if bounds[1] is not None else None,
        "asset": asset, "patterns": symbol_patterns(asset, market) if asset else None, "descriptor": asset is None,
    })


def check_dates(first, last):
    manage("query.bounds", {"start": first, "end": last})


def page_bounds(limit, offset):
    result = manage("query.page", {"limit": str(int(limit)), "offset": str(int(offset))})
    return result["limit"], result["offset"]


@lru_cache(maxsize=32)
def contract_form(frequency, asset, limits):
    return manage("query.contract", {
        "frequency": frequency, "asset": asset, "limits": limits,
    })


@lru_cache(maxsize=32)
def contract_variants(frequency, asset):
    return manage("query.contractVariants", {"frequency": frequency, "asset": asset})


def invalid_symbols(values, asset, market):
    # Distinct symbols only, including on minute archives with millions of rows.
    errors = {}
    patterns = symbol_patterns(asset, market)
    pending = []

    def check():
        invalid = manage("query.invalidSymbols", {"patterns": patterns, "symbols": pending})
        errors.update((value, f"Invalid {asset} instrument code or suffix: {value!r}") for value in invalid)
        pending.clear()

    for value in values:
        if not isinstance(value, str):
            errors[value] = f"instrument must be a string, including leading zeroes: {value!r}"
        else:
            pending.append(value)
            if len(pending) >= 1024:
                check()
    if pending:
        check()
    return errors


@lru_cache(maxsize=256)
def _schema_contract(encoded):
    return manage("quality.schema", json.loads(encoded))


def canonical_shape(schema, current, contract, timezone, variants):
    result = _schema_contract(json.dumps({
        "id": schema.id, "timezone": schema.timezone, "marketTimezone": timezone,
        "allowed": contract.frequencies, "frequencies": schema.frequencies, "frequency": current,
        "fields": schema.fields, "keys": schema.primary_key, "perFrequency": schema.frequency_fields,
        "variants": variants, "unitFlag": isinstance(schema.units_confirmed, bool),
        "meaning": schema.timestamp_meaning, "dateRule": schema.trading_date_rule,
        "provenance": bool(schema.source and schema.license),
    }))
    return dict(result["fields"]), {k: dict(v) for k, v in result["perFrequency"].items()}


@lru_cache(maxsize=32)
def market_keys(frequency):
    return tuple(manage("query.marketKeys", {"frequency": frequency}))


@lru_cache(maxsize=32)
def probe_market_index(frequency, declared, asset):
    return manage("query.probeMarketIndex", {"frequency": frequency, "declared": declared, "asset": asset})


def requested_price_fields(auto, fields, factos):
    names = factos if factos is not None else fields
    return manage("query.priceFields", {"auto": auto, "names": _wire_names([names] if isinstance(names, str) else names)})


@lru_cache(maxsize=256)
def catalog_shape(kind, frequency, declared, adapt, keys, published, current, alternatives=()):
    return manage("query.catalogShape", {
        "kind": kind, "frequency": frequency, "declared": declared, "adapt": adapt, "keys": keys,
        "expectedKeys": market_keys(frequency), "published": published, "current": current,
        "alternatives": alternatives,
    })


@lru_cache(maxsize=16)
def market_kind(kind):
    return manage("query.marketKind", {"kind": kind})

@lru_cache(maxsize=128)
def _minute_view(encoded):
    return manage("schema.minute_view", json.loads(encoded))


def minute_contract_view(body, *, hash_for=None):
    per_frequency = body.get("frequency_fields", {})
    plan = _minute_view(json.dumps({
        "action": "read" if hash_for is None else "hash", "frequency": hash_for,
        "hasMinute": "1m" in body.get("frequencies", ()), "fields": body["fields"],
        "keys": body["primary_key"], "perMinute": per_frequency.get("1m"),
    }, sort_keys=True))
    if not plan:
        return body
    result = body.copy()
    if "perMinute" in plan:
        result["frequency_fields"] = per_frequency | {"1m": dict(plan["perMinute"])}
    if "fields" in plan:
        result.update(fields=dict(plan["fields"]), primary_key=list(plan["primary_key"]))
    return result
