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
        from .market import market_field_variants

        contract = dataset_contract(self.id)
        variants = {
            f: market_field_variants(f, self.asset)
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
            raise ValueError(f"Frequency not declared in dataset: {frequency}")
        from .market import market_fields

        if frequency in self.frequency_fields:
            return dict(self.frequency_fields[frequency])
        if frequency == self._current_frequency():
            return dict(self.fields)
        return dict(market_fields(frequency, asset=self.asset))

    def _current_frequency(self):
        if "datetime" in self.primary_key and "1m" in self.frequencies:
            return "1m"
        if "trading_date" in self.primary_key and "1d" in self.frequencies:
            return "1d"
        return self.frequencies[0]

    def for_frequency(self, frequency):
        fields = self.fields_for(frequency)
        from .market import market_primary_key

        return replace(
            self, fields=fields, primary_key=market_primary_key(frequency),
            frequency_fields=self.frequency_fields | {self._current_frequency(): self.fields},
        )

    def with_catalog_fields(self, frequency, fields, *, kind=None, keys=None, adapt=True):
        """Resolve a catalog schema for native reads, publication reconstruction or a descriptor query."""
        from fqdb.backend.query_rules import catalog_shape
        from .market import market_field_variants

        declared = frequency in self.frequencies
        current = tuple(self.fields_for(frequency)) if declared else ()
        published = tuple(fields)
        variants = {tuple(variant): variant for variant in market_field_variants(frequency, self.asset)} if declared else {}
        selected = catalog_shape(kind, frequency, declared, adapt, tuple(keys) if keys is not None else None,
                                 published, current, tuple(variants))
        if selected == "descriptor":
            return None
        if selected == "current":
            return self
        variant = variants[published]
        return replace(self, fields=variant if self._current_frequency() == frequency else self.fields,
                       frequency_fields=self.frequency_fields | {frequency: variant})

    def to_dict(self):
        return asdict(self)

    def to_scope_dicts(self):
        """Expand this market contract into independent canonical per-scope registry dicts."""
        from .digest import readable_contract_hashes

        result = {}
        for bar in self.frequencies:
            scope = f"{self.id}/{bar}"
            bar_fields = self.fields_for(bar)
            time_col = "trading_date" if bar == "1d" else "datetime"
            result[scope] = {
                "id": scope,
                "scope": scope,
                "fields": dict(bar_fields),
                "primary_key": ["instrument", time_col],
                "instrument_column": "instrument",
                "time_column": time_col,
                "market_contract": {"market": self.market, "asset": self.asset, "bar": bar},
                "calendar": list(self.calendars.get(bar, ())),
                "timezone": self.timezone,
                "source": self.source,
                "license": self.license,
                "synthetic": self.synthetic,
                "units": dict(self.units),
                "units_confirmed": self.units_confirmed,
                "timestamp_meaning": self.timestamp_meaning,
                "trading_date_rule": self.trading_date_rule,
                "rules": list(self.rules),
                "rule_version": self.rule_version,
                "instruments": dict(self.instruments),
                "sessions": dict(self.sessions),
                "format_version": self.format_version,
                "legacy_schema_hashes": sorted(readable_contract_hashes(self, bar)),
            }
        return result

    @classmethod
    def from_registry(cls, raw, *, daily=None):
        data = dict(raw)
        mc = data.get("market_contract")
        if isinstance(mc, dict):
            bar = mc.get("bar") or ("1d" if daily else "1m")
            parent_id = f"{mc['market']}/{mc['asset']}/base"
            fields = dict(data["fields"])
            calendar = data.get("calendar") or []
            return cls(
                id=parent_id,
                frequencies=[bar],
                fields=fields,
                primary_key=list(data.get("primary_key") or (["instrument", "trading_date"] if bar == "1d" else ["instrument", "datetime"])),
                timezone=data["timezone"],
                source=data["source"],
                license=data["license"],
                synthetic=bool(data.get("synthetic")),
                units=dict(data.get("units") or {}),
                timestamp_meaning=data.get("timestamp_meaning", "bar end"),
                trading_date_rule=data.get("trading_date_rule", "explicit source trading_date; never inferred from trading_time"),
                rules=list(data.get("rules") or []),
                rule_version=data.get("rule_version", "1"),
                calendars={bar: list(calendar)} if calendar else {},
                instruments=dict(data.get("instruments") or {}),
                sessions=dict(data.get("sessions") or {}),
                format_version=int(data.get("format_version", 2)),
                frequency_fields={bar: fields},
                units_confirmed=bool(data.get("units_confirmed", False)),
            )
        known = {f for f in cls.__dataclass_fields__}
        filtered = {k: v for k, v in data.items() if k in known}
        schema = cls(**filtered)
        if daily is not None:
            bar = "1d" if daily else "1m"
            if bar in schema.frequencies:
                return schema.for_frequency(bar)
        return schema
