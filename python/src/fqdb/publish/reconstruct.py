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

from ..bt.torrents import create_metadata, validate_daily, verify_pieces
from ..catalog.magnet import MagnetCatalog
from ..catalog.magnet_manifest import validate_rollup
from ..catalog.models import Entry
from ..schema.assets import dataset_contract, dataset_parts
from ..schema.market import arrow_schema
from ..schema.registry import base_dataset
from ..schema.trading_days import minute_day_groups
from ..util import FQDBError, safe_path, sha256
from ..validation.files import parquet_days
from ..validation.quality import validate
from .paths import immutable_file
from .spool import ParquetSpool


def _days(parquet, schema, entry):
    if not parquet.schema_arrow.remove_metadata().equals(arrow_schema(schema)):
        raise FQDBError(f"Rollup input schema differs: {entry.period}")
    daily = entry.frequency == "1d"
    if daily:
        groups = parquet_days(parquet)
    else:
        groups = minute_day_groups(parquet, entry.start_date, entry.end_date)
        if groups is None and entry.period_kind == "day":
            groups = {entry.start_date: list(range(parquet.num_row_groups))}
        if groups is None:
            raise FQDBError(f"Minute rollup input has no trading-day index: {entry.period}")
    if not groups or min(groups) < entry.start_date or max(groups) > entry.end_date:
        raise FQDBError(f"Rollup input dates do not match its period: {entry.period}")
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
                check_units=schema.units_confirmed,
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
                    yield from _days(parquet, schema, entry)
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
    if pa.__version__ != recipe["pyarrow"] or pa.cpp_version != recipe["pyarrow"]:
        raise FQDBError(f"Rollup requires PyArrow and Arrow C++ {recipe['pyarrow']}")
    entry = Entry.from_magnet(package["dataset"], package["frequency"], package["period"], package["magnet"])
    path = Path(path)
    if path.name != Path(entry.file).name or entry.info_hash != package["info_hash"]:
        raise FQDBError("Rollup staging name or target identity differs from the catalog")
    destination = path.resolve()
    if any(destination.is_relative_to(store.root / base) for base in ("data", "catalog", ".state/history")):
        raise FQDBError("Rebuild into staging to preserve installed packages")
    if not package.get("sha256"):
        raise FQDBError("Rollup target SHA-256 is required")
    schema = store.dataset(entry.dataset, required=False)
    if schema is None:
        dataset_contract(entry.dataset)
        market, asset, _ = dataset_parts(entry.dataset)
        schema = base_dataset(asset, market=market)
    index = MagnetCatalog(store.root).dataset_descriptor(f"{entry.dataset}/{entry.frequency}")
    if index and index.get("kind") != "event":
        schema = schema.with_catalog_fields(entry.frequency, index["fields"]) or schema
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
            info = validate_daily(metadata, replace(entry, size=size), store.root)
            if not verify_pieces(info, rebuilt):
                raise FQDBError("Rebuilt Parquet failed native BT piece verification")
            os.replace(rebuilt, path)
            return metadata
    except (OSError, pa.ArrowException, RuntimeError) as exc:
        raise FQDBError(f"Could not reconstruct local rollup: {exc}") from exc
