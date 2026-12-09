from dataclasses import asdict, dataclass, field
from functools import lru_cache

from ..backend.spring import manage

from ..schema.assets import dataset_contract, dataset_parts
from ..util import FQDBError, day, safe_path

RICH_ENTRY_VERSION = 1
MAGNET_ENTRY_VERSION = 2


@lru_cache(maxsize=8192)
def period_bounds(kind, period):
    return tuple(manage("manifest.bounds", {"kind": kind, "period": period}))


def market_relative(dataset, frequency, kind, period, suffix="parquet"):
    dataset_parts(dataset)
    period_bounds(kind, period)
    prefix = f"{dataset}/{frequency}/{period[:4]}"
    if kind != "year":
        prefix += "/" + period[4:6]
    return prefix + "/" + period + "." + suffix


@lru_cache(maxsize=1024)
def _inventory_slot(version, sparse, published_version):
    return manage("inventory.rank", {"version": version, "sparse": sparse, "published_version": published_version})


@lru_cache(maxsize=1024)
def _compare_slots(left, right):
    return manage("inventory.compare", {"left": left, "right": right})


@dataclass(frozen=True)
class Entry:
    dataset: str
    frequency: str
    trading_date: str
    version: int
    file: str
    size: int | None
    sha256: str | None
    info_hash: str
    timezone: str | None
    source: str | None
    license: str | None
    synthetic: bool | None
    published_at: str | None
    torrent: str = ""  # Accepted from explicitly imported native releases.
    magnet: str = ""
    schema_version: int = RICH_ENTRY_VERSION
    torrent_format: str = "v1"
    rows: int | None = 0
    symbols: tuple | None = ()
    schema_hash: str = ""
    format_version: int = 2
    period_kind: str = "day"
    period: str = ""
    start_date: str = ""
    end_date: str = ""
    trading_days: tuple = ()
    day_groups: dict = field(default_factory=dict)
    daily_sources: dict = field(default_factory=dict)
    complete: bool = False
    as_of: str = ""
    published_version: int | None = None

    def __post_init__(self):
        if self.format_version != 2:
            raise FQDBError("Unsupported market format version")
        if not self.period:
            object.__setattr__(self, "period", self.trading_date.replace("-", ""))

    @classmethod
    def from_magnet(cls, dataset, frequency, period, magnet, *, source=None, synthetic=None):
        from ..bt.torrents import magnet_hash
        from .magnet_manifest import package_path, scope_identity

        kind = {4: "year", 6: "month", 8: "day"}.get(len(period) if isinstance(period, str) else None)
        first, last = period_bounds(kind, period)
        scope = scope_identity(f"{dataset}/{frequency}")
        return cls(
            dataset=dataset,
            frequency=frequency,
            trading_date=first,
            version=1,
            file="data/" + package_path(scope["scope"], period).removesuffix(".json"),
            size=None,
            sha256=None,
            info_hash=magnet_hash(magnet),
            timezone=None,
            source=source,
            license=None,
            synthetic=synthetic,
            published_at=None,
            magnet=magnet,
            schema_version=MAGNET_ENTRY_VERSION,
            rows=None,
            symbols=None,
            period_kind=kind,
            period=period,
            start_date=first,
            end_date=last,
        )

    @property
    def sparse(self):
        return self.schema_version == MAGNET_ENTRY_VERSION

    @property
    def revision_order(self):
        slot = self._inventory_slot
        return abs(slot), slot < 0

    @property
    def _inventory_slot(self):
        return _inventory_slot(self.version, self.sparse, self.published_version)

    def compare_revision(self, other):
        return _compare_slots(self._inventory_slot, other._inventory_slot)

    def validate(self, root):
        contract = None if self.sparse else dataset_contract(self.dataset)
        fields = (
            "dataset", "frequency", "period", "period_kind", "trading_date", "start_date", "end_date",
            "schema_version", "published_version", "version", "file", "as_of", "complete", "torrent_format",
            "info_hash", "size", "rows", "sha256", "trading_days", "day_groups", "daily_sources", "schema_hash",
        )
        evidence = {k: getattr(self, k) for k in fields}
        if self.as_of:
            evidence["as_of"] = day(self.as_of)
        evidence.update(
            symbols=self.symbols if self.sparse else None, supported=contract is None or self.frequency in contract.frequencies,
            provenance=bool(self.source and self.license), has_magnet=bool(self.magnet),
        )
        manage("manifest.entry", evidence)
        safe_path(root, self.file)
        if self.magnet:
            from ..bt.torrents import magnet_hash

            if magnet_hash(self.magnet) != self.info_hash:
                raise FQDBError("Magnet info-hash does not match trusted manifest")
        return self

    def to_dict(self):
        result = asdict(self)
        if not self.magnet:
            result.pop("magnet")
        if not self.torrent:
            result.pop("torrent")
        if self.published_version is None:
            result.pop("published_version")
        return result

    @property
    def key(self):
        partition = f"{self.period_kind}:{self.period}" if self.period_kind != "day" else self.trading_date
        return self.dataset, self.frequency, partition

    @property
    def days(self):
        return tuple(self.trading_days)

    @property
    def start(self):
        return self.start_date

    @property
    def end(self):
        return self.end_date
