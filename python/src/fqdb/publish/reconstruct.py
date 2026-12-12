"""Rebuild a trusted catalog target from local standardized Parquet inputs."""

from dataclasses import replace
from datetime import date
import hashlib
import os
from pathlib import Path
import tempfile

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ..backend.spring import manage, wait_native_job
from ..bt.torrents import create_metadata, check_metadata, verify_pieces
from ..catalog.magnet import MagnetCatalog
from ..catalog.magnet_manifest import validate_rollup
from ..catalog.models import Entry
from ..schema.assets import dataset_contract, dataset_parts
from ..schema.market import arrow_schema
from ..schema.registry import base_dataset
from ..util import FQDBError, safe_path, sha256
from ..validation.quality import validate
from .input import index_source
from .paths import immutable_file
from .spool import ParquetSpool


def _days(path, parquet, schema, entry, root):
    daily = index_source("rollup", entry.frequency, None, entry.period) == "column"
    result = wait_native_job("market.parquet_groups", {
        "path": str(path), "fields": schema.fields, "timezone": schema.timezone, "frequency": entry.frequency,
        "first": entry.start_date, "last": entry.end_date, "from": date.min.isoformat(), "to": date.max.isoformat(),
    })
    groups = result.get("groups")
    if groups is None:
        index_source("rollup", entry.frequency, None, entry.period, embedded=False)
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
    for item in inputs:
        entry = Entry.from_magnet(
            schema.id, schema.active_frequency, item["period"], "magnet:?xt=urn:btih:" + item["info_hash"]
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
                    yield from _days(path, parquet, schema, entry, store.root)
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


def reconstruct_rollup(store, package, path):
    """Install only a byte-identical rebuilt file in caller-owned staging and return its native metadata."""
    recipe = package.get("rollup")
    validate_rollup(package["period"], recipe)
    entry = Entry.from_magnet(package["dataset"], package["frequency"], package["period"], package["magnet"])
    path = Path(path)
    destination = path.resolve()
    manage("publication.reconstruct", {
        "expected_version": recipe["pyarrow"], "pyarrow": pa.__version__, "cpp": pa.cpp_version,
        "name_matches": path.name == Path(entry.file).name, "identity_matches": entry.info_hash == package["info_hash"],
        "staging": not any(destination.is_relative_to(store.root / base) for base in ("data", "catalog", ".state/history")),
        "digest": bool(package.get("sha256")),
    })
    schema = store.dataset(entry.dataset, required=False)
    if schema is None:
        dataset_contract(entry.dataset)
        market, asset, _ = dataset_parts(entry.dataset)
        schema = base_dataset(asset, market=market)
    index = MagnetCatalog(store.root).dataset_descriptor(f"{entry.dataset}/{entry.frequency}")
    if index:
        schema = schema.with_catalog_fields(entry.frequency, index["fields"], kind=index.get("kind")) or schema
    schema = schema.for_frequency(entry.frequency)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with tempfile.TemporaryDirectory(dir=path.parent, prefix="rollup-") as temporary:
            rebuilt = Path(temporary) / path.name
            ParquetSpool(schema).write(rebuilt, frames_from_inputs(store, schema, recipe["inputs"]))
            size = rebuilt.stat().st_size
            if size != package["size_bytes"] or sha256(rebuilt) != package["sha256"]:
                raise FQDBError("Rebuilt Parquet size or SHA-256 does not match the catalog")
            identity, metadata = create_metadata(rebuilt, piece_size=recipe["piece_size"])
            if identity != entry.info_hash:
                raise FQDBError("Rebuilt torrent info-hash does not match the catalog magnet")
            check_metadata(metadata, replace(entry, size=size), store.root)
            if not verify_pieces(metadata, rebuilt):
                raise FQDBError("Rebuilt Parquet failed native BT piece verification")
            os.replace(rebuilt, path)
            return metadata
    except (OSError, pa.ArrowException, RuntimeError) as exc:
        raise FQDBError(f"Could not reconstruct local rollup: {exc}") from exc
