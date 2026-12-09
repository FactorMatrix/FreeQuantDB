from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
import re
from zoneinfo import ZoneInfo

from ..util import FQDBError, day
from .assets import dataset_contract, dataset_parts, market_contract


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
        if self.format_version != 2:
            raise FQDBError("Unsupported market format version")
        if not self.frequencies or any(not re.fullmatch(r"[a-z0-9_-]+", f) for f in self.frequencies):
            raise FQDBError("Invalid frequency")
        ZoneInfo(self.timezone)
        self._validate_market()
        if not self.source or not self.license:
            raise FQDBError("Source and redistribution license must be explicit")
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
        if frequency not in self.frequencies:
            raise FQDBError(f"Frequency not declared in dataset: {frequency}")
        from .market import market_fields

        if frequency == self._current_frequency():
            return dict(self.fields)
        return dict(self.frequency_fields.get(frequency) or market_fields(frequency, asset=self.asset))

    def _current_frequency(self):
        return self.active_frequency or ("1d" if "trading_date" in self.fields else "1m")

    def for_frequency(self, frequency):
        fields = self.fields_for(frequency)
        from .market import market_primary_key

        return replace(
            self, fields=fields, primary_key=market_primary_key(frequency), active_frequency=frequency,
            frequency_fields=self.frequency_fields | {self._current_frequency(): self.fields},
        )

    def with_catalog_fields(self, frequency, fields):
        """Select a native contract that matches the scope's published fields."""
        from .market import market_fields

        if list(self.fields_for(frequency)) == fields:
            return self
        if frequency != "1d":
            return None
        for variant in (False, True):
            daily = market_fields(frequency, asset=self.asset, price_limits=variant)
            if list(daily) == fields:
                return replace(
                    self, fields=daily if self._current_frequency() == frequency else self.fields,
                    frequency_fields=self.frequency_fields | {frequency: daily},
                )
        return None

    def to_dict(self):
        result = asdict(self)
        if not self.active_frequency:
            result.pop("active_frequency")
        return result
