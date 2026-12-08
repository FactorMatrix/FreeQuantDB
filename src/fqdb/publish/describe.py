"""Create an authored catalog package from standardized local Parquet."""

from dataclasses import replace
from collections import Counter
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ..bt.torrents import create_metadata, make_magnet, torrent_cache_path, validate_daily, verify_pieces
from ..catalog.magnet import MagnetCatalog, dataset_path, package_path, parse_dataset, parse_package
from ..catalog.magnet_manifest import json_object
from ..catalog.models import Entry
from ..catalog.verification import uses_market_minute_index, validate_parquet_schema
from ..layout import runtime_path
from ..schema.trading_days import minute_day_groups
from ..util import FQDBError, atomic_bytes, atomic_json, safe_path, sha256
from .catalog import _publication_receipt, daily_rows
from .coverage import check_published_dates


def _package_statistics(path, index):
    instrument_name, time_name = index["instrument_column"], index["time_column"]
    instruments, counts = set(), Counter()
    native_minute = uses_market_minute_index(index)
    with pq.ParquetFile(path) as parquet:
        validate_parquet_schema(parquet.schema_arrow, index)
        rows = parquet.metadata.num_rows
        if native_minute:
            groups = minute_day_groups(parquet)
            if groups is None:
                raise FQDBError("Minute Parquet requires a trading-day row-group index")
            counts.update(
                {
                    trading_day: sum(parquet.metadata.row_group(group).num_rows for group in indexes)
                    for trading_day, indexes in groups.items()
                }
            )
        for batch in parquet.iter_batches(columns=[instrument_name, time_name]):
            symbols = batch.column(instrument_name)
            moments = batch.column(time_name)
            if symbols.null_count or moments.null_count:
                raise FQDBError("Instrument and time fields must not contain nulls")
            instruments.update(symbols.unique().to_pylist())
            if not native_minute:
                for item in pc.value_counts(pc.cast(moments, pa.date32())).to_pylist():
                    counts[item["values"].isoformat()] += item["counts"]
    if not counts or "" in instruments:
        raise FQDBError("Use a period state for empty data, and nonempty identifiers for published rows")
    check_published_dates(counts, index)
    statistics = {
        "start_date": min(counts), "end_date": max(counts), "rows": rows,
        "instruments": len(instruments), "trading_days": len(counts),
    }
    return statistics, counts


def describe_public_package(store, catalog_path, input_path):
    """Validate one local package and add its descriptor and immutable seed locally."""
    if not isinstance(catalog_path, str) or not catalog_path.endswith(".parquet.json"):
        raise FQDBError("Supply the canonical catalog-relative Parquet descriptor path")
    scope = "/".join(catalog_path.split("/")[:4])
    period = Path(catalog_path).name.removesuffix(".parquet.json")
    if catalog_path != package_path(scope, period):
        raise FQDBError("Supply the canonical catalog-relative Parquet descriptor path")
    relative_index = dataset_path(scope)
    index = parse_dataset(relative_index, json_object(safe_path(store.root, "catalog/" + relative_index).read_bytes()))
    source = Path(input_path).expanduser().resolve()
    if not source.is_file():
        raise FQDBError("Supply an existing standardized input Parquet file")
    staging = runtime_path(store.root, "staging")
    staging.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=staging, prefix="describe-package-") as work:
        path = Path(work) / catalog_path.removesuffix(".json").rsplit("/", 1)[-1]
        shutil.copyfile(source, path)
        stats, counts = _package_statistics(path, index)
        identity, payload = create_metadata(path)
        entry = Entry.from_magnet(
            index["dataset"], index["frequency"], period, f"magnet:?xt=urn:btih:{identity}"
        )
        entry = replace(entry, size=path.stat().st_size, magnet=make_magnet(entry))
        receipt = _publication_receipt(store, entry, "authored")
        previous = json_object(receipt.read_bytes())["package"].get("daily_rows", {}) if receipt.is_file() else {}
        bounds = index.get("provided_range", {})
        stats["daily_rows"] = daily_rows(
            counts, max(min(previous, default=min(counts)), bounds.get("start_date", "")),
            min(max(previous, default=max(counts)), bounds.get("end_date", "9999-12-31")),
            period_states=index.get("period_states"), previous=previous,
        )
        descriptor = stats | {"size_bytes": entry.size, "sha256": sha256(path), "magnet": entry.magnet}
        parse_package(catalog_path, descriptor, require_magnet=True)
        info = validate_daily(payload, entry, store.root)
        if not verify_pieces(info, path):
            raise FQDBError("Authored package failed native torrent piece verification")
        current = store.validate_entry(entry)
        visible = safe_path(store.root, entry.file)
        if visible.exists() and store.active_revision(entry.key) is None:
            raise FQDBError("The canonical destination already contains an unregistered file")
        target = torrent_cache_path(store.root, current)
        if target.exists():
            validate_daily(target.read_bytes(), current, store.root)
        else:
            atomic_bytes(target, payload, immutable=True)
        store.activate_bt(current, path, entry.size)
        active = store.active_revision(entry.key)
        if active is None or active[0].info_hash != entry.info_hash:
            raise FQDBError("A newer local package revision is already active")
        MagnetCatalog(store.root).write_package(scope, period, descriptor)
        atomic_json(receipt, {"package": descriptor, "dates": sorted(counts)})
    return {"path": catalog_path, "info_hash": entry.info_hash, "package": descriptor, "external_publication": False}
