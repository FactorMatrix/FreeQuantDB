"""Publish and aggregate market packages for a single local store."""

from base64 import b64encode
from dataclasses import replace
from pathlib import Path
import shutil
import tempfile

from filelock import FileLock
import pyarrow as pa

from .. import __version__
from ..backend.spring import manage, wait_native_job
from ..bt.torrents import make_magnet, check_metadata
from ..catalog.magnet_manifest import ROLLUP_FORMAT, ROLLUP_PIECE_SIZE, ROLLUP_PYARROW, package_path
from ..catalog.models import Entry
from ..layout import runtime_path
from ..schema.digest import contract_hash
from ..util import FQDBError, day, now
from .input import frames_by_day
from .reconstruct import frames_from_inputs
from .spool import ParquetSpool


class Publisher:
    """Own an immutable publication and the switch to its active revision."""

    def __init__(self, store, *, verify_seed=None):
        self.store = store
        self.verify_seed = verify_seed

    def publish(
        self,
        dataset,
        frequency,
        input_path,
        version=1,
        progress=None,
        *,
        granularity="day",
        period=None,
        trading_dates=None,
        complete=False,
        as_of=None,
    ):
        """Publish local rows with explicit per-row or per-group minute trading dates."""
        original = self.store.dataset(dataset)
        plan = manage("publication.begin", {
            "kind": granularity, "complete": complete, "aggregate": False, "has_period": bool(period),
        })
        schema = original.for_frequency(frequency)
        frames = frames_by_day(input_path, schema, frequency, trading_dates, period)
        entries = []
        if plan["daily"]:
            for trading_day, frame in frames:
                label = trading_day.replace("-", "")
                if period is not None and label != period:
                    raise FQDBError("Source trading day differs from requested daily period")
                entries.append(
                    self._write_package(
                        original,
                        schema,
                        [(trading_day, frame)],
                        "day",
                        label,
                        version=version,
                        progress=progress,
                        complete=complete,
                        as_of=as_of,
                    )
                )
        else:
            entries.append(
                self._write_package(
                    original,
                    schema,
                    frames,
                    granularity,
                    str(period),
                    version=version,
                    progress=progress,
                    complete=complete,
                    as_of=as_of,
                )
            )
        if not entries:
            raise FQDBError("No market records to publish")
        return {"entries": entries, "synthetic": original.synthetic, "external_publication": False}

    def aggregate(
        self, dataset, frequency, granularity, period, *, progress=None, complete=False, as_of=None
    ):
        """Stream verified day/month packages into an independent package."""
        plan = manage("publication.begin", {"kind": granularity, "complete": complete, "aggregate": True})
        period = str(period)
        original = self.store.dataset(dataset)
        schema = original.for_frequency(frequency)
        selection = {"root": str(self.store.root), "dataset": dataset, "frequency": frequency,
                     "period": period, "kinds": plan["sources"]}
        sources = wait_native_job("publication.plan_rollup", selection | {
            "calendar": list(schema.calendars.get(frequency, ())), "timezone": schema.timezone,
            "schema_hash": contract_hash(original),
        })
        inputs = sources["inputs"]
        rollup = None
        if pa.__version__ == pa.cpp_version == ROLLUP_PYARROW:
            rollup = {
                "format": ROLLUP_FORMAT,
                "pyarrow": ROLLUP_PYARROW,
                "piece_size": ROLLUP_PIECE_SIZE,
                "inputs": inputs,
            }
        result = self._write_package(
            original,
            schema,
            frames_from_inputs(self.store, schema, inputs),
            granularity,
            period,
            version=1,
            progress=progress,
            complete=complete,
            as_of=as_of,
            rollup=rollup,
            expected_digests=sources["digests"],
            source_heads=(sources["heads"], selection),
        )
        return {"entries": [result], "synthetic": original.synthetic, "external_publication": False}

    def _write_package(
        self,
        original,
        schema,
        frames,
        kind,
        period,
        *,
        version,
        progress,
        complete,
        as_of,
        rollup=None,
        expected_digests=None,
        source_heads=None,
    ):
        root = self.store.root
        frequency = schema.active_frequency
        staging = runtime_path(root, "staging")
        staging.mkdir(parents=True, exist_ok=True)
        # Validate the nominal period before placing its basename in the private spool.
        filename = Path(package_path(f"{schema.id}/{frequency}", period)).name.removesuffix(".json")
        with tempfile.TemporaryDirectory(dir=staging, prefix="market-publish-") as temporary:
            path = Path(temporary) / filename
            content = ParquetSpool(schema).write(path, frames, progress)
            heads, selection = source_heads or ([], {})
            request = {
                "root": str(root), "path": str(path), "kind": kind, "period": period, "dataset": schema.id,
                "frequency": frequency, "as_of": day(as_of) if as_of else None, "published_at": now(),
                "complete": complete, "requested": int(version or 1), "schema_hash": contract_hash(original),
                "groups": content.groups, "digests": content.digests, "counts": content.counts, "rows": content.rows,
                "symbols": list(content.symbols), "source": schema.source, "license": schema.license,
                "synthetic": schema.synthetic, "rollup": rollup, "expected": expected_digests, "heads": heads,
                "selection": selection, "timezone": schema.timezone, "calendar": list(schema.calendars.get(frequency, ())),
                "instruments": {d: schema.instruments[d] for d in content.groups if complete and d in schema.instruments},
                "creator": f"FreeQuantDB/{__version__}",
            }
            with self._publication_lock():
                result = wait_native_job("publication.prepare_release", request)
                if result["staged"] and self.verify_seed is not None:
                    self.verify_seed(Entry(**result["entry"]))
                return self._finish(schema, result, rollup, complete)

    def _finish(self, schema, plan, rollup=None, sealed=False):
        return wait_native_job("publication.finish_release", {
            "root": str(self.store.root), **plan, "rollup": rollup, "sealed": sealed,
            "fields": list(schema.fields), "keys": schema.primary_key, "timezone": schema.timezone,
            "calendar": list(schema.calendars.get(schema.active_frequency, ())),
        })["value"]

    def _publication_lock(self):
        return FileLock(runtime_path(self.store.root, "state") / "publication.lock", timeout=60)

    def _stage(self, entry, path, payload):
        wait_native_job("publication.stage", {
            "root": str(self.store.root), "entry": entry.to_dict(), "source": str(path.absolute()),
            "metadata": b64encode(payload).decode("ascii"),
        })
        if self.verify_seed is not None:
            self.verify_seed(entry)


def import_native_publication(store, entry, source, metadata):
    """Explicitly import verified legacy native metadata without changing its swarm."""
    source = Path(source)
    entry.validate(store.root)
    if entry.sparse or source.is_symlink() or not source.is_file() or source.name != Path(entry.file).name:
        raise FQDBError("Migration needs a rich publication and its original single Parquet file")
    trackers = check_metadata(metadata, entry, store.root, trackers=True)["trackers"]
    entry = replace(entry, magnet=make_magnet(entry, trackers), torrent="")
    publisher = Publisher(store)
    staging = runtime_path(store.root, "staging")
    staging.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=staging, prefix="native-import-") as directory:
        local = Path(directory) / source.name
        shutil.copy2(source, local)
        with publisher._publication_lock():
            publisher._stage(entry, local, metadata)
            schema = store.dataset(entry.dataset).for_frequency(entry.frequency)
            return publisher._finish(schema, {"action": "register", "entry": entry.to_dict()})
