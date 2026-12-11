"""Create an authored catalog package from standardized local Parquet."""

from dataclasses import replace
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory


from ..backend.spring import manage, wait_native_job
from ..bt.torrents import create_metadata, make_magnet, torrent_cache_path, validate_daily, verify_pieces
from ..catalog.magnet import MagnetCatalog, dataset_path, package_path, parse_dataset, parse_package
from ..catalog.magnet_manifest import json_object
from ..catalog.models import Entry, period_bounds
from ..catalog.verification import uses_market_minute_index
from ..layout import runtime_path
from ..util import FQDBError, atomic_bytes, atomic_json, safe_path, sha256
from .catalog import _confirmed_zeros, _publication_receipt, daily_rows


def _package_statistics(path, index):
    result = wait_native_job("parquet.statistics", {
        "path": str(path), "fields": index["fields"], "instrument": index["instrument_column"],
        "time": index["time_column"], "minute": uses_market_minute_index(index),
        "first": "0001-01-01", "last": "9999-12-31",
    })
    return result["statistics"], result["counts"]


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
        first, last = period_bounds(entry.period_kind, entry.period)
        previous = json_object(receipt.read_bytes())["package"]["daily_rows"] if receipt.is_file() else {}
        stats["daily_rows"] = daily_rows(counts, first, last, index, approved_empty=_confirmed_zeros(previous))
        descriptor = stats | {"size_bytes": entry.size, "sha256": sha256(path), "magnet": entry.magnet}
        parse_package(catalog_path, descriptor, require_magnet=True)
        validate_daily(payload, entry, store.root)
        if not verify_pieces(payload, path):
            raise FQDBError("Authored package failed native torrent piece verification")
        current = store.validate_entry(entry)
        visible = safe_path(store.root, entry.file)
        manage("publication.destination", {"registered": not visible.exists() or store.active_revision(entry.key) is not None})
        target = torrent_cache_path(store.root, current)
        if target.exists():
            validate_daily(target.read_bytes(), current, store.root)
        else:
            atomic_bytes(target, payload, immutable=True)
        store.activate_bt(current, path, entry.size)
        active = store.active_revision(entry.key)
        manage("publication.destination", {"current": active is not None and active[0].info_hash == entry.info_hash})
        MagnetCatalog(store.root).write_package(scope, period, descriptor)
        atomic_json(receipt, {"package": descriptor})
    return {"path": catalog_path, "info_hash": entry.info_hash, "package": descriptor, "external_publication": False}
