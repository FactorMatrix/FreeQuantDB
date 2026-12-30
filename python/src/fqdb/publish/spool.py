"""Native PyArrow adapter for the signed IPC and fqdb-parquet-v1 byte formats."""

from contextlib import ExitStack
from dataclasses import dataclass
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ..backend.spring import core, wait_native_job
from ..schema.digest import canonical_table
from ..schema.market import arrow_schema
from ..schema.trading_days import MINUTE_DAY_INDEX
from ..util import FQDBError


_PARQUET_OPTIONS = {
    "version": "2.6", "data_page_version": "1.0", "compression": "zstd", "compression_level": 1,
    "use_dictionary": True, "write_statistics": True, "write_batch_size": 1024,
    "data_page_size": 1024 * 1024, "dictionary_pagesize_limit": 1024 * 1024, "store_schema": True,
}


@dataclass
class PackageContent:
    groups: dict[str, list[int]]
    digests: dict[str, str]
    counts: dict[str, dict[str, int]]
    symbols: list[str]
    rows: int


class ArrowCodec:
    def __init__(self, progress=None):
        self.progress = progress
        self.sources = ExitStack()
        self.tables = {}
        self.frames = iter(())
        self.writer = None

    def source(self, schema, frames):
        self.physical = arrow_schema(schema)
        self.frames = iter(frames)

    def call(self, operation, arguments, extension=None):
        def dispatch(request):
            action = request["action"]
            if action == "next":
                frame = next(self.frames, None)
                if frame is None:
                    return {}
                day, data = frame
                if data.attrs:
                    data = data.copy(deep=False)
                    data.attrs.clear()
                table = canonical_table(data, self.physical)
                with open(request["output"], "xb") as fp, pa.ipc.new_stream(fp, table.schema) as stream:
                    stream.write_table(table)
                if self.progress:
                    self.progress(request["number"], None, f"validated {day}")
                return {"day": day}
            if action == "open":
                self.path = Path(request["path"])
                self.group_rows = request["rows_per_group"]
                self.writer = self.sources.enter_context(pq.ParquetWriter(self.path, self.physical, **_PARQUET_OPTIONS))
            elif action == "write":
                for day, start, count in request["parts"]:
                    if count < 0:
                        with pa.memory_map(str(self.path.parent / f"day-{day}.arrow")) as source, pa.ipc.open_stream(source) as stream:
                            self.writer.write_table(stream.read_all(), row_group_size=self.group_rows)
                        continue
                    if day not in self.tables:
                        source = self.sources.enter_context(pa.memory_map(str(self.path.parent / f"day-{day}.arrow")))
                        with pa.ipc.open_stream(source) as stream:
                            self.tables[day] = stream.read_all()
                    table = self.tables[day]
                    self.writer.write_table(table.slice(start, count), row_group_size=self.group_rows)
            elif action == "close":
                if request.get("minute_index") is not None:
                    self.writer.add_key_value_metadata({MINUTE_DAY_INDEX: request["minute_index"].encode()})
                self.close_writer()
                if not pq.read_schema(self.path).remove_metadata().equals(self.physical):
                    raise FQDBError("Written Parquet does not match the exact market contract")
            elif action == "progress":
                if self.progress:
                    self.progress(
                        request.get("number", 0),
                        request.get("total"),
                        f"validated {request.get('period', '')}".strip(),
                    )
            elif action == "abort":
                self.close_writer()
            elif extension:
                return extension(request)
            else:
                raise FQDBError("Unknown publication codec request")
            return {}

        identity = core.register_codec_callback(dispatch)
        try:
            return wait_native_job(operation, arguments | {"callback": identity})
        finally:
            core.unregister_codec_callback(identity)
            self.close_writer()
            if hasattr(self.frames, "close"):
                self.frames.close()

    def close_writer(self):
        self.tables.clear()
        self.sources.close()
        self.writer = None


class ParquetSpool:
    def __init__(self, schema):
        self.schema = schema

    def write(self, path, frames, progress=None):
        codec = ArrowCodec(progress)
        codec.source(self.schema, frames)
        codec.call("publication.encode", {
            "path": str(path), "daily": "trading_date" in self.schema.fields,
            "timezone": self.schema.timezone,
        })
        with (path.parent / "publication-manifest.json").open("rb") as stream:
            manifest = json.load(stream)
        return PackageContent(**{name: manifest[name] for name in PackageContent.__dataclass_fields__})
