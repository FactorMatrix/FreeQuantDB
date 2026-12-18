"""Query rules - compatibility shim."""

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


from functools import lru_cache

@lru_cache(maxsize=32)
def contract_form(frequency, asset, limits):
    return manage("query.contract", {
        "frequency": frequency, "asset": asset, "limits": limits,
    })


@lru_cache(maxsize=32)
def contract_variants(frequency, asset):
    return manage("query.contractVariants", {"frequency": frequency, "asset": asset})


@lru_cache(maxsize=32)
def market_keys(frequency, asset):
    return manage("query.marketKeys", {"frequency": frequency, "asset": asset})


@lru_cache(maxsize=32)
def invalid_symbols(frequency, asset):
    return manage("query.invalidSymbols", {"frequency": frequency, "asset": asset})


@lru_cache(maxsize=32)
def canonical_shape(frequency, asset):
    return manage("query.canonicalShape", {"frequency": frequency, "asset": asset})


@lru_cache(maxsize=32)
def catalog_shape(frequency, asset):
    return manage("query.catalogShape", {"frequency": frequency, "asset": asset})


def probe_market_index(dataset, start, end, instruments, factos, fields):
    return manage("query.probe", {
        "dataset": dataset, "start": start, "end": end,
        "instruments": instruments, "factos": factos, "fields": fields,
    })