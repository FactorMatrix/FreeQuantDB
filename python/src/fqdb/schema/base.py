from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
from functools import lru_cache
from zoneinfo import ZoneInfo

from ..backend.spring import manage
from ..util import day
from .assets import dataset_contract, dataset_parts, market_contract


@lru_cache(maxsize=64)
def _format(version, frequencies):
    return manage("schema.version", {"version": version, "frequencies": frequencies})


@lru_cache(maxsize=128)
def _frequency(active, daily, frequencies=(), requested=None):
    args = {"active": active, "daily": daily}
    if frequencies or requested is not None:
        args.update(frequencies=frequencies, requested=requested)
    return manage("schema.frequency", args)


@dataclass
class Dataset:
    id: str
    frequencies: list[str]
    fields: dict[str, str]
    primary_key: list[str]
    timezone: str
    source: str
    license: str
    synthetic: bool
    units: dict[str, str] = field(default_factory=dict)
    timestamp_meaning: str = "bar end"
    trading_date_rule: str = "explicit source trading_date; never inferred from trading_time"
    rules: list[str] = field(default_factory=list)
    rule_version: str = "1"
    # frequency -> expected sessions; None means unknown, including holidays.
    calendars: dict[str, list[str]] = field(default_factory=dict)
    # day -> symbol -> {status: trading|suspended|not_listed|expired, expected_rows: int|null}
    instruments: dict = field(default_factory=dict)
    sessions: dict = field(default_factory=dict)
    format_version: int = 2
    frequency_fields: dict[str, dict[str, str]] = field(default_factory=dict)
    active_frequency: str = ""
    units_confirmed: bool = False

    def __post_init__(self):
        _format(self.format_version, tuple(self.frequencies or ()))
        ZoneInfo(self.timezone)
        self._validate_market()
        for dates in self.calendars.values():
            for d in dates:
                day(d)

    def _validate_market(self):
        from fqdb.backend.query_rules import canonical_shape
        from .market import market_fields

        contract = dataset_contract(self.id)
        variants = {
            f: [market_fields(f, asset=self.asset, price_limits=limits) for limits in (False, True)]
            for f in contract.frequencies
        }
        self.fields, self.frequency_fields = canonical_shape(
            self, self._current_frequency(), contract, market_contract(self.market).timezone, variants,
        )

    @property
    def market(self):
        return dataset_parts(self.id)[0]

    @property
    def asset(self):
        return dataset_parts(self.id)[1]

    @property
    def data_type(self):
        return dataset_parts(self.id)[2]

    def fields_for(self, frequency):
        current = _frequency(self.active_frequency, "trading_date" in self.fields, tuple(self.frequencies), frequency)
        from .market import market_fields

        if frequency == current:
            return dict(self.fields)
        return dict(self.frequency_fields.get(frequency) or market_fields(frequency, asset=self.asset))

    def _current_frequency(self):
        return _frequency(self.active_frequency, "trading_date" in self.fields)

    def for_frequency(self, frequency):
        fields = self.fields_for(frequency)
        from .market import market_primary_key

        return replace(
            self, fields=fields, primary_key=market_primary_key(frequency), active_frequency=frequency,
            frequency_fields=self.frequency_fields | {self._current_frequency(): self.fields},
        )

    def with_catalog_fields(self, frequency, fields, *, kind=None, keys=None, adapt=True):
        """Resolve a catalog schema for native reads, publication reconstruction or a descriptor query."""
        from fqdb.backend.query_rules import catalog_shape
        from .market import market_fields

        declared = frequency in self.frequencies
        current = tuple(self.fields_for(frequency)) if declared else ()
        basic = market_fields("1d", asset=self.asset)
        limits = market_fields("1d", asset=self.asset, price_limits=True)
        selected = catalog_shape(kind, frequency, declared, adapt, tuple(keys) if keys is not None else None,
                                 tuple(fields), current, tuple(basic), tuple(limits))
        if selected == "descriptor":
            return None
        if selected == "current":
            return self
        daily = limits if selected == "limits" else basic
        return replace(self, fields=daily if self._current_frequency() == frequency else self.fields,
                       frequency_fields=self.frequency_fields | {frequency: daily})

    def to_dict(self):
        result = asdict(self)
        if not self.active_frequency:
            result.pop("active_frequency")
        return result
