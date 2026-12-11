"""The physical market-data contract, independent of providers and transport."""

from __future__ import annotations

import pyarrow as pa

from ..util import FQDBError
from ..backend.resources import declaration
from .assets import DEFAULT_MARKET, PRICE_LIMIT_COLUMNS

_FIELDS = declaration("market-contracts.json")["fields"]
DAILY_FIELDS = _FIELDS["daily"].copy()
MINUTE_FIELDS = _FIELDS["minute"].copy()
FORMER_MINUTE_FIELDS = _FIELDS["former_minute"].copy()
FUTURES_DAILY_FIELDS = _FIELDS["futures"].copy()
PRICE_LIMIT_FIELDS = {k: _FIELDS["limits"][k] for k in PRICE_LIMIT_COLUMNS}
OPTIONAL_PRICE_LIMIT_ASSETS = tuple(declaration("market-contracts.json")["price_limit_assets"])
VALUES = tuple(name for name in MINUTE_FIELDS if name not in ("instrument", "datetime"))


def market_fields(frequency, *, asset="stock", price_limits=False):
    from fqdb.backend.query_rules import contract_form

    form = contract_form(frequency, asset, bool(price_limits))
    return dict(_FIELDS[form])


def market_field_variants(frequency, asset):
    from fqdb.backend.query_rules import contract_variants

    return [dict(fields) for fields in contract_variants(frequency, asset)]


def declared_market_fields(frequency, asset, fields):
    """Validate a declared shape and restore its canonical physical order."""
    for expected in market_field_variants(frequency, asset):
        if fields == expected:
            return expected
    return None


def market_primary_key(frequency):
    from fqdb.backend.query_rules import market_keys

    return list(market_keys(frequency))


def validate_instrument(value, asset, *, market=DEFAULT_MARKET):
    """Validate an identifier with its declared venue or index namespace."""
    from fqdb.backend.query_rules import invalid_symbols

    if not isinstance(value, str):
        raise FQDBError(f"instrument must be a string, including leading zeroes: {value!r}")
    errors = invalid_symbols([value], asset, market)
    if errors:
        raise FQDBError(next(iter(errors.values())))
    return value


def arrow_schema(schema, frequency=None):
    """Return exact physical types, without a Pandas index or metadata columns."""
    selected = schema.for_frequency(frequency) if frequency else schema
    fields = selected.fields
    types = {
        "string": pa.string(),
        "date": pa.date32(),
        "timestamp": pa.timestamp("us", tz=selected.timezone),
    }
    return pa.schema([(name, types.get(dtype) or pa.type_for_alias(dtype)) for name, dtype in fields.items()])
