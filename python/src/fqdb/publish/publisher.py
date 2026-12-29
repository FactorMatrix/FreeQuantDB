"""Public bridge for publication, aggregation and explicit native-torrent imports."""

from base64 import b64encode
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .. import __version__
from ..backend.spring import manage, wait_native_job
from ..catalog.magnet import MagnetCatalog, package_path
from ..catalog.models import Entry
from ..schema.base import Dataset
from ..util import FQDBError
from .archive_inputs import frames_from_inputs
from .describe import describe_public_package
from .input import frames_by_day
from .spool import ArrowCodec


def _generic_index(store, scope):
    catalog = MagnetCatalog(store.root)
    existing = None
    try:
        existing = catalog.dataset_descriptor(scope)
    except FQDBError:
        existing = None
    row = store._storage("registry.dataset", id=scope)
    if row is not None and not row.get("market_contract"):
        fields = list(row["fields"]) if isinstance(row.get("fields"), (dict, list)) else []
        doc = {"schema_version": 6, "name": row.get("name") or scope, "fields": fields}
        for key in ("instrument_column", "time_column", "kind", "archive_timezone"):
            if row.get(key):
                doc[key] = row[key]
        if not doc.get("archive_timezone") and row.get("timezone"):
            doc["archive_timezone"] = row["timezone"]
        return doc, row, existing
    if existing is not None and row is None:
        return existing, {}, existing
    return None, row, existing


def _write_generic_parquet(frame, fields, path):
    if list(frame.columns) != list(fields):
        raise FQDBError(f"Input columns {list(frame.columns)} do not match declared fields {list(fields)}")
    table = pa.Table.from_pandas(frame, preserve_index=False)
    pq.write_table(table, path, compression="zstd")


def concatenate_parquet(inputs, output):
    """Losslessly concatenate ordered Parquet files using the shared Java RowGroup engine."""
    paths = [str(Path(item).expanduser().resolve()) for item in inputs]
    if not paths:
        raise FQDBError("concatenate_parquet requires at least one input Parquet file")
    target = str(Path(output).expanduser().resolve())
    return wait_native_job("storage.concatenate", {"inputs": paths, "output": target})["value"]


def aggregate_local(root, *, scope=None, path=None):
    """Run local archive aggregation for one package, scope, or entire data root via Java backend."""
    payload = {"root": str(Path(root).expanduser().resolve())}
    if scope:
        payload["scope"] = scope
    if path:
        payload["path"] = path
    return wait_native_job("storage.aggregate", payload)["value"]


class Publisher:
    def __init__(self, store, *, verify_seed=None):
        self.store = store
        self.verify_seed = verify_seed

    def publish(self, scope, input_path, version=1, progress=None, *,
                granularity="day", period=None, trading_dates=None, complete=False, as_of=None):
        manage("manifest.scope", {"scope": scope})
        generic_doc, row, existing = _generic_index(self.store, scope)
        if generic_doc is not None:
            return self._publish_generic(
                scope, generic_doc, row, existing, input_path, granularity, period,
                version=version, progress=progress, trading_dates=trading_dates,
                complete=complete, as_of=as_of,
            )
        return self._run(
            scope, granularity, period, progress, complete, as_of, version, False,
            lambda schema: frames_by_day(
                input_path, schema, trading_dates, period, staging=self.store.root / ".state" / "staging"
            ),
        )

    def aggregate(self, scope, granularity, period, *, progress=None, complete=False, as_of=None):
        manage("manifest.scope", {"scope": scope})
        generic_doc, row, existing = _generic_index(self.store, scope)
        if generic_doc is not None:
            return self._aggregate_generic(
                scope, generic_doc, row, existing, granularity, period,
                progress=progress, complete=complete, as_of=as_of,
            )
        return self._run(scope, granularity, period, progress, complete, as_of, 1, True, None)

    def _aggregate_generic(self, scope, index_doc, row, existing, granularity, period,
                           *, progress=None, complete=False, as_of=None):
        if granularity not in ("month", "year"):
            raise FQDBError("Aggregation requires month or year granularity")
        if complete or as_of is not None:
            raise FQDBError("Generic dataset aggregation does not support market completion flags (complete/as_of)")
        period_str = str(period or "")
        expected_len = 6 if granularity == "month" else 4
        if len(period_str) != expected_len or not period_str.isdigit():
            raise FQDBError(f"Expected {expected_len}-digit period for {granularity} aggregation: {period_str!r}")
        if existing is None:
            MagnetCatalog(self.store.root).write_dataset(scope, index_doc)
        year = period_str[:4]
        base_dir = (
            self.store.root / "data" / scope / year / period_str[4:6]
            if granularity == "month"
            else self.store.root / "data" / scope / year
        )
        if not base_dir.is_dir():
            raise FQDBError(f"No local child packages found for {scope}/{period_str}")
        found = {}
        for candidate in sorted(base_dir.rglob("*.parquet")):
            stem = candidate.stem
            if granularity == "month":
                if len(stem) == 8 and stem.startswith(period_str) and stem.isdigit():
                    found[stem] = candidate
            else:
                if len(stem) in (6, 8) and stem.startswith(period_str) and stem.isdigit():
                    found[stem] = candidate
        if granularity == "month":
            inputs = [found[k] for k in sorted(found)]
        else:
            months = {k: v for k, v in found.items() if len(k) == 6}
            days = {k: v for k, v in found.items() if len(k) == 8}
            covered_months = set(months)
            selected = dict(months)
            for day_key, day_path in days.items():
                if day_key[:6] not in covered_months:
                    selected[day_key] = day_path
            inputs = [selected[k] for k in sorted(selected)]
        if not inputs:
            raise FQDBError(f"No local child packages found for {scope}/{period_str}")
        staging = self.store.root / ".state/staging"
        staging.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(prefix="generic-aggregate-", dir=staging) as tmp:
            target = Path(tmp) / f"{period_str}.parquet"
            concatenate_parquet(inputs, target)
            res = describe_public_package(self.store, package_path(scope, period_str), target)
            if self.verify_seed is not None:
                self.verify_seed(Entry.from_dict(res["entry"]))
            if progress is not None:
                progress(1, 1, f"aggregated {period_str}")
        return {
            "entries": [res["entry"]],
            "synthetic": bool((row or {}).get("synthetic", False)),
            "external_publication": False,
        }

    def _publish_generic(self, scope, index_doc, row, existing, input_path, granularity, period,
                         *, version=1, progress=None, trading_dates=None, complete=False, as_of=None):
        if version not in (None, 1):
            raise FQDBError("Generic dataset publication manages versions automatically and does not accept custom version")
        if trading_dates is not None:
            raise FQDBError("Generic dataset publication does not accept explicit trading_dates")
        if complete or as_of is not None:
            raise FQDBError("Generic dataset publication does not support market completion flags (complete/as_of)")
        if existing is None:
            MagnetCatalog(self.store.root).write_dataset(scope, index_doc)
        fields = list(index_doc["fields"])
        time_col = index_doc.get("time_column")
        staging = self.store.root / ".state/staging"
        staging.mkdir(parents=True, exist_ok=True)
        entries = []
        with TemporaryDirectory(prefix="generic-publish-", dir=staging) as tmp:
            tmp_dir = Path(tmp)
            if isinstance(input_path, pd.DataFrame):
                frame = input_path
                raw_parquet = None
            else:
                src = Path(input_path)
                if src.suffix.lower() == ".csv":
                    frame = pd.read_csv(src)
                    raw_parquet = None
                else:
                    raw_parquet = src
                    frame = pq.read_table(src).to_pandas()

            if time_col and granularity == "day" and period is None:
                dates = pd.to_datetime(frame[time_col]).dt.date.astype(str)
                groups = list(frame.groupby(dates, sort=True))
                for day_str, part in groups:
                    day_period = day_str.replace("-", "")
                    target = tmp_dir / f"{day_period}.parquet"
                    _write_generic_parquet(part.reset_index(drop=True), fields, target)
                    res = describe_public_package(self.store, package_path(scope, day_period), target)
                    if self.verify_seed is not None:
                        self.verify_seed(Entry.from_dict(res["entry"]))
                    entries.append(res["entry"])
                    if progress is not None:
                        progress(len(entries), len(groups), f"published {day_period}")
            else:
                if period is None:
                    raise FQDBError("Generic dataset publication without daily time partitioning requires an explicit period")
                period_str = str(period)
                if raw_parquet is not None and list(pq.read_schema(raw_parquet).names) == fields:
                    target = raw_parquet
                else:
                    target = tmp_dir / f"{period_str}.parquet"
                    _write_generic_parquet(frame.reset_index(drop=True), fields, target)
                res = describe_public_package(self.store, package_path(scope, period_str), target)
                if self.verify_seed is not None:
                    self.verify_seed(Entry.from_dict(res["entry"]))
                entries.append(res["entry"])
                if progress is not None:
                    progress(1, 1, f"published {period_str}")
        return {
            "entries": entries,
            "synthetic": bool((row or {}).get("synthetic", False)),
            "external_publication": False,
        }

    def _run(self, scope, kind, period, progress, complete, as_of, version, aggregate, input_frames):
        codec = ArrowCodec(progress)

        def callback(request):
            if request["action"] == "source":
                raw_schema = request["schema"]
                daily = bool(request.get("daily"))
                schema = Dataset.from_registry(raw_schema, daily=daily)
                frames = (frames_from_inputs(self.store, scope, schema, request["inputs"]) if "inputs" in request
                          else input_frames(schema))
                codec.source(schema, frames)
                return {}
            if request["action"] == "verify":
                self.verify_seed(Entry.from_dict(request["entry"]))
                return {}
            raise ValueError("Unknown publication callback")

        return codec.call("publication.run", {
            "root": str(self.store.root), "scope": scope, "kind": kind,
            "period": str(period) if period is not None else None, "as_of": str(as_of) if as_of else None,
            "aggregate": aggregate, "requested": int(version or 1), "complete": complete, "creator": f"FreeQuantDB/{__version__}",
            "verify_seed": self.verify_seed is not None, "pyarrow": pa.__version__, "cpp": pa.cpp_version,
        }, callback)["value"]


def import_native_publication(store, entry, source, metadata):
    """Import an explicit single-file release while preserving its exact swarm identity."""
    return wait_native_job("publication.import_native", {
        "root": str(store.root), "entry": entry.to_dict(), "source": str(Path(source).absolute()),
        "metadata": b64encode(metadata).decode("ascii"),
    })["value"]
