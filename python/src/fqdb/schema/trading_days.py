"""File-bound source trading dates for the minute market format."""

from fqdb.backend.spring import manage
from ..util import FQDBError

MINUTE_DAY_INDEX = b"fqdb.trading_day_row_groups.v1"


def encode_minute_day_groups(groups):
    return manage("minute_index.encode", {"groups": groups}).encode()


def minute_day_groups(parquet, first="0001-01-01", last="9999-12-31"):
    """Return a complete partition of physical row groups, or None if unindexed."""
    metadata = parquet.metadata
    raw = (metadata.metadata or {}).get(MINUTE_DAY_INDEX)
    if raw is None:
        return None
    try:
        text = raw.decode("utf-8")
    except UnicodeError as exc:
        raise FQDBError("Invalid minute trading-day row-group index") from exc
    return manage("minute_index.decode", {"raw": text, "count": metadata.num_row_groups,
                                          "first": first, "last": last})
