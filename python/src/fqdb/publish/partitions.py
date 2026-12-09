"""Group verified trading days into native FQDB publication periods."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from ..backend.spring import manage
from ..util import day


PERIOD_LENGTHS = {"day": 8, "month": 6, "year": 4}


@dataclass(frozen=True)
class ProductionPartition:
    granularity: str
    period: str
    trading_days: tuple[str, ...]


def plan_partitions(
    trading_days: Iterable[str], granularity: str = "calendar", *, as_of: str | None = None
) -> tuple[ProductionPartition, ...]:
    """Use calendar tiers relative to an explicit date, independent of source freshness."""
    groups = manage("publication.partitions", {
        "days": [day(value) for value in trading_days], "granularity": granularity,
        "as_of": day(as_of) if as_of is not None else None,
    })
    return tuple(ProductionPartition(g["granularity"], g["period"], tuple(g["trading_days"])) for g in groups)
