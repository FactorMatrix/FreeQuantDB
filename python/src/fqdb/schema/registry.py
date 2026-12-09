from .base import Dataset
from .assets import DEFAULT_MARKET, MARKET_CONTRACTS, asset_contract, market_contract
from ..backend.spring import manage


def base_dataset(asset="stock", *, market=DEFAULT_MARKET):
    market_info = market_contract(market)
    contract = asset_contract(asset, market=market)
    return Dataset(**manage("schema.base", {
        "market": market, "asset": asset, "frequencies": contract.frequencies, "timezone": market_info.timezone,
        "price": contract.price_units[0], "volume": contract.volume_unit,
        "amount": (contract.amount_units or market_info.amount_units)[0],
    }))


def install_defaults(store):
    for market, contract in MARKET_CONTRACTS.items():
        for asset in contract.assets:
            store.register_default(base_dataset(asset, market=market))
