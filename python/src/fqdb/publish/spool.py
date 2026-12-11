"""Write indexed trading-day groups with bounded publication memory."""

from dataclasses import dataclass, field

import pyarrow as pa
import pyarrow.parquet as pq

from ..backend.spring import manage, wait_native_job
from ..schema.digest import logical_digest
from ..schema.market import arrow_schema
from ..schema.trading_days import MINUTE_DAY_INDEX, encode_minute_day_groups
from ..util import FQDBError


_ROW_GROUP_SIZE = 1024 * 1024
# fqdb-parquet-v1 fixes these PyArrow writer settings for both publication and local reconstruction.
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
    groups: dict[str, list[int]] = field(default_factory=dict)
    digests: dict[str, str] = field(default_factory=dict)
    counts: dict[str, dict[str, int]] = field(default_factory=dict)
    symbols: set[str] = field(default_factory=set)
    rows: int = 0


def _storage_frame(data):
    if data.attrs:
        # The spool receives the source day separately. Pandas deep-copies
        # frame attributes for every sliced column and instrument batch.
        data = data.copy(deep=False)
        data.attrs.clear()
    return data


class ParquetSpool:
    def __init__(self, schema):
        self.schema = schema
        self.physical = arrow_schema(schema)
        self.time_column = schema.primary_key[1]
        self.daily = self.time_column == "trading_date"

    def write(self, path, frames, progress=None):
        content = PackageContent()
        if self.daily:
            self._write_daily(path, frames, content, progress)
        else:
            self._write_minute(path, frames, content, progress)
        if not content.groups:
            raise FQDBError("No market records to publish")
        if not pq.read_schema(path).remove_metadata().equals(self.physical):
            raise FQDBError("Written Parquet does not match the exact market contract")
        return content

    def _record_day(self, content, trading_day, data):
        content.digests[trading_day] = logical_digest(data, self.schema)
        content.counts[trading_day] = data.instrument.value_counts().to_dict()
        content.symbols.update(content.counts[trading_day])
        content.rows += len(data)

    def _write_daily(self, path, frames, content, progress):
        index = 0
        previous_day = None
        with pq.ParquetWriter(path, self.physical, **_PARQUET_OPTIONS) as writer:
            for trading_day, data in frames:
                if previous_day is not None and trading_day <= previous_day:
                    raise FQDBError("Daily input must contain each trading day once in date order")
                data = _storage_frame(data)
                table = self._table(data)
                writer.write_table(table, row_group_size=_ROW_GROUP_SIZE)
                group_count = (len(data) + _ROW_GROUP_SIZE - 1) // _ROW_GROUP_SIZE
                content.groups[trading_day] = list(range(index, index + group_count))
                self._record_day(content, trading_day, data)
                index += group_count
                previous_day = trading_day
                if progress:
                    progress(len(content.groups), None, f"validated {trading_day}")

    def _write_minute(self, path, frames, content, progress):
        directory = str(path.parent)
        manage("spool.open", {"directory": directory})
        with path.with_name("market-payload").open("w+b") as payloads:
            for trading_day, data in frames:
                if trading_day in content.groups:
                    raise FQDBError("Trading-day input repeated; merge batches before publishing")
                data = _storage_frame(data)
                content.groups[trading_day] = []
                self._record_day(content, trading_day, data)
                parts = []
                with path.with_name("market-keys").open("wb") as keys:
                    for instrument, part in data.groupby("instrument", sort=True):
                        table = self._table(part)
                        values = table.column(self.time_column).cast(pa.int64()).to_numpy()
                        keys.write(values.astype("<i8", copy=False).tobytes())
                        payload = pa.BufferOutputStream()
                        with pa.ipc.new_stream(payload, table.schema) as ipc:
                            ipc.write_table(table)
                        buffer = payload.getvalue()
                        parts.append([str(instrument), len(part), payloads.tell(), len(buffer)])
                        payloads.write(buffer)
                wait_native_job("spool.append", {"directory": directory, "day": trading_day,
                                                 "timezone": self.schema.timezone, "parts": parts})
                if progress:
                    progress(len(content.groups), None, f"validated {trading_day}")
            wait_native_job("spool.check", {"directory": directory})
            self._write_sorted(payloads, path, content.groups)

    def _table(self, data):
        return pa.Table.from_pandas(data, schema=self.physical, preserve_index=False).replace_schema_metadata(
            None
        )

    def _write_sorted(self, payloads, path, groups):
        index = 0
        cursor = None
        with pq.ParquetWriter(path, self.physical, **_PARQUET_OPTIONS) as writer:
            while page := manage("spool.parts", {"directory": str(path.parent), "after": cursor}):
                for _, _, trading_day, offset, length, count in page:
                    payloads.seek(offset)
                    table = pa.ipc.open_stream(pa.BufferReader(payloads.read(length))).read_all()
                    group_count = (count + _ROW_GROUP_SIZE - 1) // _ROW_GROUP_SIZE
                    groups[trading_day].extend(range(index, index + group_count))
                    index += group_count
                    writer.write_table(table, row_group_size=_ROW_GROUP_SIZE)
                cursor = page[-1][:3]
            if groups:
                writer.add_key_value_metadata({MINUTE_DAY_INDEX: encode_minute_day_groups(groups)})
