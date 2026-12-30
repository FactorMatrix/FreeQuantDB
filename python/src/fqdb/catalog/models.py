from dataclasses import asdict, dataclass, field, fields as dataclass_fields
from functools import lru_cache

from ..backend.spring import manage
from ..util import FQDBError, day, safe_path

RICH_ENTRY_VERSION = 1
MAGNET_ENTRY_VERSION = 2


@lru_cache(maxsize=8192)
def period_bounds(kind, period):
    return tuple(manage("manifest.bounds", {"kind": kind, "period": period}))


@lru_cache(maxsize=1024)
def _inventory_slot(version, sparse, published_version):
    return manage("inventory.rank", {"version": version, "sparse": sparse, "published_version": published_version})


@lru_cache(maxsize=1024)
def _compare_slots(left, right):
    return manage("inventory.compare", {"left": left, "right": right})


@dataclass(frozen=True)
class Entry:
    scope: str
    trading_date: str
    version: int
    file: str
    size: int | None
    sha256: str | None
    info_hash: str | None
    timezone: str | None
    source: str | None
    license: str | None
    synthetic: bool | None
    published_at: str | None
    torrent: str = ""  # Accepted from explicitly imported native releases.
    magnet: str = ""
    schema_version: int = RICH_ENTRY_VERSION
    torrent_format: str | None = "v1"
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
    local_hash: str | None = None

    def __post_init__(self):
        if self.format_version != 2:
            raise FQDBError("Unsupported market format version")
        if not self.scope:
            raise FQDBError("Entry requires a canonical scope")
        if not self.period:
            object.__setattr__(self, "period", self.trading_date.replace("-", ""))

    @classmethod
    def from_dict(cls, raw):
        """Construct an Entry strictly from canonical scope-based JSON."""
        data = dict(raw)
        if "dataset" in data or "frequency" in data:
            raise FQDBError("Entry JSON must use canonical scope without legacy dataset/frequency fields")
        if not data.get("scope"):
            raise FQDBError("Entry requires a canonical scope")
        allowed = {f.name for f in dataclass_fields(cls)}
        filtered = {k: v for k, v in data.items() if k in allowed}
        return cls(**filtered)

    @classmethod
    def from_magnet(cls, scope, period, magnet, *, source=None, synthetic=None):
        return cls.from_dict(manage("manifest.magnet_entry", {
            "scope": scope, "period": period, "magnet": magnet,
            "source": source, "synthetic": synthetic,
        }))

    @property
    def storage_id(self):
        return self.info_hash or self.local_hash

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
        fields = (
            "scope", "period", "period_kind", "trading_date", "start_date", "end_date",
            "schema_version", "published_version", "version", "file", "as_of", "complete", "torrent_format",
            "info_hash", "local_hash", "size", "rows", "sha256", "trading_days", "day_groups", "daily_sources",
            "schema_hash",
        )
        evidence = {k: getattr(self, k) for k in fields}
        if self.as_of:
            evidence["as_of"] = day(self.as_of)
        evidence.update(
            symbols=self.symbols if self.sparse else None,
            supported=True,
            provenance=bool(self.source and self.license),
            has_magnet=bool(self.magnet),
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
        if self.local_hash is None:
            result.pop("local_hash")
        return result

    @property
    def key(self):
        partition = f"{self.period_kind}:{self.period}" if self.period_kind != "day" else self.trading_date
        return self.scope, partition

    @property
    def days(self):
        return tuple(self.trading_days)

    @property
    def start(self):
        return self.start_date

    @property
    def end(self):
        return self.end_date
