"""Read verified archive inputs for the explicit publisher API."""

from datetime import date
import hashlib
import os

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ..backend.spring import manage, wait_native_job
from ..catalog.models import Entry
from ..catalog.row_order import day_group_slices, resolve_row_runs
from ..schema.market import arrow_schema
from ..util import FQDBError, safe_path
from ..validation.quality import validate
from .input import index_source
from .paths import immutable_file


def _days(path, parquet, schema, entry, root, descriptor=None):
    variant = schema._current_frequency()
    daily = index_source("rollup", variant, None, entry.period) == "column"
    group_counts = [parquet.metadata.row_group(i).num_rows for i in range(parquet.num_row_groups)]
    runs = resolve_row_runs(descriptor, sum(group_counts)) if descriptor else None
    if runs is not None:
        manage("publication.input_days", {
            "schema_matches": parquet.schema_arrow.remove_metadata().equals(arrow_schema(schema)),
            "period": entry.period, "groups": dict.fromkeys(day for day, _ in runs),
            "start": entry.start_date, "end": entry.end_date,
        })
        ordered_days = sorted({day for day, _ in runs})
        for trading_day in ordered_days:
            slices = day_group_slices(descriptor, {trading_day}, group_counts)
            parts = []
            for group_idx, local_start, count in slices:
                part = parquet.read_row_group(group_idx)
                if local_start != 0 or count != group_counts[group_idx]:
                    part = part.slice(local_start, count)
                parts.append(part)
            table = parts[0] if len(parts) == 1 else pa.concat_tables(parts)
            frame = table.to_pandas()
            yield (
                trading_day,
                validate(
                    frame,
                    schema,
                    trading_day,
                    trading_dates=[trading_day] * len(frame),
                    check_units=schema.units_confirmed, root=root,
                ),
            )
        return
    result = wait_native_job("market.parquet_groups", {
        "path": str(path), "fields": schema.fields, "timezone": schema.timezone, "frequency": variant,
        "first": entry.start_date, "last": entry.end_date, "from": date.min.isoformat(), "to": date.max.isoformat(),
    })
    groups = result.get("groups")
    if groups is None:
        index_source("rollup", variant, None, entry.period, embedded=False)
        groups = {entry.start_date: list(range(parquet.num_row_groups))}
    manage("publication.input_days", {
        "schema_matches": parquet.schema_arrow.remove_metadata().equals(arrow_schema(schema)),
        "period": entry.period, "groups": dict.fromkeys(groups or {}), "start": entry.start_date, "end": entry.end_date,
    })
    for trading_day, indexes in sorted(groups.items()):
        table = parquet.read_row_groups(indexes)
        if daily:
            table = table.filter(pc.equal(table["trading_date"], date.fromisoformat(trading_day)))
        frame = table.to_pandas()
        yield (
            trading_day,
            validate(
                frame,
                schema,
                trading_day,
                trading_dates=[trading_day] * len(frame),
                check_units=schema.units_confirmed, root=root,
            ),
        )


def frames_from_inputs(store, schema, inputs):
    """Stream verified source days from immutable revisions or matching visible files."""
    variant = schema._current_frequency()
    scope = f"{schema.id}/{variant}"
    for item in inputs:
        entry = Entry.from_magnet(
            scope, item["period"], "magnet:?xt=urn:btih:" + item["info_hash"]
        )
        for path in (immutable_file(store.root, entry), safe_path(store.root, entry.file)):
            if not path.is_file():
                continue
            with path.open("rb") as source:
                before = os.fstat(source.fileno())
                if hashlib.file_digest(source, "sha256").hexdigest() != item["sha256"]:
                    continue
                source.seek(0)
                with pq.ParquetFile(source) as parquet:
                    yield from _days(path, parquet, schema, entry, store.root, descriptor=item.get("descriptor"))
                after = os.fstat(source.fileno())
                if (before.st_mtime_ns, before.st_ctime_ns, before.st_size) != (
                    after.st_mtime_ns,
                    after.st_ctime_ns,
                    after.st_size,
                ):
                    raise FQDBError(f"Rollup input changed during reconstruction: {entry.period}")
                break
        else:
            raise FQDBError(f"Matching local rollup input is unavailable: {entry.period}")
