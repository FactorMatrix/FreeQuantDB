"""Registered markets and their asset, symbol, unit and availability rules."""

from dataclasses import dataclass, field
from functools import lru_cache
import re

from ..backend.resources import declaration
from ..backend.spring import manage
from ..util import FQDBError

_DEFINITIONS = declaration("market-contracts.json")
DEFAULT_MARKET = _DEFINITIONS["default_market"]
DEFAULT_DATASET = f"{DEFAULT_MARKET}/stock/base"
FREQUENCIES = tuple(_DEFINITIONS["frequencies"])
PRICE_LIMIT_COLUMNS = tuple(_DEFINITIONS["price_limit_columns"])


@dataclass(frozen=True)
class AssetContract:
    exchanges: tuple[str, ...]
    symbol_pattern: re.Pattern[str]
    volume_units: tuple[str, ...]
    price_units: tuple[str, ...]
    data_types: tuple[str, ...] = ("base",)
    exchange_patterns: dict[str, re.Pattern[str]] = field(default_factory=dict)
    frequencies: tuple[str, ...] = FREQUENCIES
    nullable_fields: tuple[str, ...] = ()
    positive_fields: tuple[str, ...] = ()
    amount_units: tuple[str, ...] = ()

    @property
    def volume_unit(self):
        return self.volume_units[0]

    def accepts_symbol(self, value):
        patterns = {key: self.exchange_patterns.get(key, self.symbol_pattern).pattern for key in self.exchanges}
        return not manage("query.invalidSymbols", {"patterns": patterns, "symbols": [value]})


@dataclass(frozen=True)
class MarketContract:
    timezone: str
    amount_units: tuple[str, ...]
    assets: dict[str, AssetContract]


def _asset(spec):
    return AssetContract(
        symbol_pattern=re.compile(spec["symbol_pattern"]),
        exchange_patterns={k: re.compile(v) for k, v in spec["exchange_patterns"].items()},
        **{k: tuple(v) for k, v in spec.items() if k not in ("symbol_pattern", "exchange_patterns")},
    )


MARKET_CONTRACTS = {
    key: MarketContract(
        body["timezone"], tuple(body["amount_units"]), {asset: _asset(spec) for asset, spec in body["assets"].items()},
    )
    for key, body in _DEFINITIONS["markets"].items()
}


_BUILTIN_ASSETS = {(market, asset): contract for market, geo in MARKET_CONTRACTS.items()
                   for asset, contract in geo.assets.items()}


def symbol_overrides():
    """Marshal process-local symbol contracts when a caller extends the bundled registry."""
    return {f"{market}/{asset}": {venue: spec.exchange_patterns.get(venue, spec.symbol_pattern).pattern
                                  for venue in spec.exchanges}
            for market, geo in MARKET_CONTRACTS.items() for asset, spec in geo.assets.items()
            if spec is not _BUILTIN_ASSETS.get((market, asset))}


def dataset_parts(dataset: str) -> tuple[str, str, str]:
    return _parts(dataset if isinstance(dataset, str) else None)


@lru_cache(maxsize=256)
def _parts(dataset):
    return tuple(manage("schema.parts", {"id": dataset}))


def market_contract(market):
    try:
        return MARKET_CONTRACTS[market]
    except KeyError as exc:
        raise FQDBError(f"Unsupported market: {market!r}") from exc


def asset_contract(asset, *, market=DEFAULT_MARKET):
    try:
        return market_contract(market).assets[asset]
    except KeyError as exc:
        raise FQDBError(f"Unsupported asset {asset!r} for market {market!r}") from exc


def dataset_contract(dataset):
    market, asset, data_type = dataset_parts(dataset)
    contract = asset_contract(asset, market=market)
    if data_type not in contract.data_types:
        raise FQDBError(f"Unsupported market dataset: {dataset!r}")
    return contract
