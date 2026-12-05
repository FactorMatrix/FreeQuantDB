"""Count catalog records once, retaining unknown subdivisions of older archives."""

from collections import Counter, defaultdict
from datetime import date, datetime
import os

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ...publish.paths import immutable_file
from ...schema.trading_days import minute_day_groups
from ...util import safe_path
from ...validation.coverage import dates


def _day(value):
    if isinstance(value, datetime):
        value = value.date()
    return value.isoformat() if isinstance(value, date) else date.fromisoformat(value).isoformat()


def _parquet_counts(reader, index, entry, package, project):
    groups = entry.day_groups
    column = index["time_column"]
    if (
        not groups
        and entry.frequency == "1m"
        and not pa.types.is_date(reader.schema_arrow.field(column).type)
    ):
        groups = minute_day_groups(reader, package["start_date"], package["end_date"])
        if not groups:
            return None
    if groups:
        indexes = [n for group in groups.values() for n in group]
        if sorted(indexes) != list(range(reader.num_row_groups)):
            return None
        return {
            day: sum(reader.metadata.row_group(n).num_rows for n in group) for day, group in groups.items()
        }
    result = Counter()
    position = reader.schema.names.index(column)
    for n in range(reader.num_row_groups):
        group = reader.metadata.row_group(n)
        if not group.num_rows:
            continue
        stats = group.column(position).statistics
        if stats and stats.has_min_max and stats.null_count == 0 and _day(stats.min) == _day(stats.max):
            result[_day(stats.min)] += group.num_rows
        elif project:
            for batch in reader.iter_batches(columns=[column], row_groups=[n], batch_size=65536):
                for item in pc.value_counts(batch.column(0)).to_pylist():
                    result[_day(item["values"])] += item["counts"]
        else:
            return None
    return result


class RecordCounts:
    def __init__(self, store, index, packages, first, last, focus, today):
        self.store, self.index, self.focus = store, index, focus
        self.packages = {p["period"]: p for p in packages if first <= int(p["period"][:4]) <= last}
        self.evidence = None
        self.details = {}
        self.lengths = {}
        # Finer canonical periods replace the same date in an enclosing archive.
        owned = {}
        for key in sorted(self.packages, key=len):
            p = self.packages[key]
            coverage = p.get("daily_rows") or tuple(dates(p["start_date"], p["end_date"]))
            self.lengths[key] = len(coverage)
            owned.update(dict.fromkeys((day for day in coverage if day <= today), key))
        self.buckets = defaultdict(lambda: defaultdict(list))
        for day, key in owned.items():
            compact = day.replace("-", "")
            for n in (4, 6, 8):
                self.buckets[compact[:n]][key].append(day)
        hashes = {
            p["info_hash"]
            for key, p in self.packages.items()
            if p["period_kind"] != "day"
            and not p.get("daily_rows")
            and p.get("local_status") == "available"
            and p.get("version_status") == "current"
            and p.get("info_hash")
            and p["info_hash"] == p.get("local_hash")
            and (key[:4] == focus or 0 < len(self.buckets[key[:4]].get(key, ())) < self.lengths[key])
        }
        self.entries = store.entries_by_hash(hashes) if hashes else {}

    def _local_counts(self, package):
        entry = self.entries.get(package.get("info_hash"))
        if not entry or not package.get("file") or entry.file != package["file"]:
            return None
        if self.evidence is None:
            self.evidence = self.store.active_file_evidence((self.index["dataset"], self.index["frequency"]))
        evidence = self.evidence.get(entry.file)
        if not evidence or evidence[0] != entry.info_hash:
            return None
        try:
            visible = safe_path(self.store.root, entry.file)
            before = visible.stat()
            if (before.st_size, before.st_mtime_ns) != evidence[1:]:
                return None
            with immutable_file(self.store.root, entry).open("rb") as source:
                initial = os.fstat(source.fileno())
                if (initial.st_size, initial.st_mtime_ns) != evidence[1:]:
                    return None
                with pq.ParquetFile(source) as reader:
                    result = _parquet_counts(
                        reader, self.index, entry, package, package["period"][:4] == self.focus
                    )
                final = os.fstat(source.fileno())
            after = visible.stat()
            if (
                (before.st_dev, before.st_ino, before.st_ctime_ns)
                != (after.st_dev, after.st_ino, after.st_ctime_ns)
                or initial.st_ctime_ns != final.st_ctime_ns
                or result is None
                or sum(result.values()) != package["rows"]
            ):
                return None
            if result and min(result) >= package["start_date"] and max(result) <= package["end_date"]:
                return result
        except (OSError, ValueError, TypeError, IndexError, KeyError, pa.ArrowException):
            pass
        return None

    def package(self, day_period):
        key = next(iter(self.buckets.get(day_period, {})), None)
        return self.packages.get(key)

    def total(self, period):
        bucket = self.buckets.get(period, {})
        if not bucket:
            return None
        count = 0
        for key, days in bucket.items():
            p = self.packages[key]
            if len(days) == self.lengths[key] and p.get("rows") is not None:
                count += p["rows"]
                continue
            daily = p.get("daily_rows")
            if daily is None:
                if key not in self.details:
                    self.details[key] = self._local_counts(p)
                daily = self.details[key]
            if daily is None:
                return None
            count += sum(daily.get(day, 0) for day in days)
        return count
