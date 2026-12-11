"""Native Arrow/Parquet codec for the byte-stable publication format."""

from contextlib import ExitStack
from dataclasses import dataclass
import json

import pyarrow as pa
import pyarrow.parquet as pq

from ..backend.spring import manage, wait_native_job
from ..schema.market import arrow_schema
from ..schema.trading_days import MINUTE_DAY_INDEX
from ..util import FQDBError


# fqdb-parquet-v1 fixes these C++ writer settings for both publication and reconstruction.
_ROW_GROUP_ROWS = 1024 * 1024
_PARQUET_OPTIONS = {
    "version": "2.6",
    "data_page_version": "1.0",
    "compression": "zstd",
    "compression_level": 1,
    "use_dictionary": True,
    "write_statistics": True,
    "write_batch_size": 1024,
    "data_page_size": 1024 * 1024,
    "dictionary_pagesize_limit": 1024 * 1024,
    "store_schema": True,
}


@dataclass
class PackageContent:
    groups: dict[str, list[int]]
    digests: dict[str, str]
    counts: dict[str, dict[str, int]]
    symbols: list[str]
    rows: int


def _storage_frame(data):
    if data.attrs:
        # The codec receives the source day separately. Pandas deep-copies
        # frame attributes for every column read in the Arrow conversion.
        data = data.copy(deep=False)
        data.attrs.clear()
    return data


class ParquetSpool:
    def __init__(self, schema):
        self.schema = schema
        self.physical = arrow_schema(schema)
        self.daily = schema.primary_key[1] == "trading_date"

    def write(self, path, frames, progress=None):
        request = {"directory": str(path.parent), "rows_per_group": _ROW_GROUP_ROWS, "timezone": self.schema.timezone}
        if self.daily:
            with pq.ParquetWriter(path, self.physical, **_PARQUET_OPTIONS) as writer:
                days = self._feed_days(path.parent, frames, request, progress, writer)
            wait_native_job("spool.daily_manifest", request | {"days": days})
        else:
            manage("spool.open", request)
            self._feed_days(path.parent, frames, request, progress, None)
            wait_native_job("spool.manifest", request)
        with (path.parent / "publication-manifest.json").open("rb") as stream:
            manifest = json.load(stream)
        if not self.daily:
            self._write_minutes(path, request, manifest["minute_index"])
        if not pq.read_schema(path).remove_metadata().equals(self.physical):
            raise FQDBError("Written Parquet does not match the exact market contract")
        return PackageContent(**{
            name: manifest[name] for name in ("groups", "digests", "counts", "symbols", "rows")
        })

    def _feed_days(self, directory, frames, request, progress, writer):
        days = []
        for number, (day, data) in enumerate(frames, start=1):
            source = directory / f"day-{day}.arrow"
            data = _storage_frame(data)
            table = pa.Table.from_pandas(data, schema=self.physical, preserve_index=False).replace_schema_metadata(None)
            # These are the original signed canonical IPC bytes, also used as the minute row spool.
            try:
                with source.open("xb") as output, pa.ipc.new_stream(output, table.schema) as stream:
                    stream.write_table(table.combine_chunks())
            except FileExistsError as exc:
                if writer is not None:
                    raise FQDBError("Daily input must contain each trading day once in date order") from exc
                raise FQDBError("Trading-day input repeated; merge batches before publishing") from exc
            if writer is not None:
                writer.write_table(table, row_group_size=_ROW_GROUP_ROWS)
                days.append(day)
            else:
                wait_native_job("spool.append_day", request | {"day": day})
            if progress:
                progress(number, None, f"validated {day}")
        return days

    def _write_minutes(self, path, request, minute_index):
        days = {}
        with ExitStack() as sources, pq.ParquetWriter(path, self.physical, **_PARQUET_OPTIONS) as writer:
            cursor = None
            try:
                while page := manage("spool.parts", request | {"after": cursor}):
                    for _, _, day, start, count in page:
                        if day not in days:
                            source = sources.enter_context(pa.memory_map(str(path.parent / f"day-{day}.arrow")))
                            with pa.ipc.open_stream(source) as stream:
                                days[day] = stream.read_all()
                        writer.write_table(days[day].slice(start, count), row_group_size=_ROW_GROUP_ROWS)
                    cursor = page[-1][:3]
                writer.add_key_value_metadata({MINUTE_DAY_INDEX: minute_index.encode()})
            finally:
                days.clear()
