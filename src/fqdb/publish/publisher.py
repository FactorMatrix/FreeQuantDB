"""Publish and aggregate market packages for a single local store."""

from collections import defaultdict
from dataclasses import replace
from pathlib import Path
import shutil
import tempfile

from filelock import FileLock
import pyarrow as pa

from ..bt.torrents import create_metadata, make_magnet, torrent_cache_path, validate_daily, verify_pieces
from ..catalog.magnet_manifest import ROLLUP_FORMAT, ROLLUP_PIECE_SIZE, ROLLUP_PYARROW
from ..catalog.models import Entry, market_relative, period_bounds
from ..layout import runtime_path
from ..schema.digest import contract_hash
from ..util import FQDBError, atomic_bytes, now, sha256
from .catalog import _rollup_receipt, write_publication
from .coverage import check_period_dates, confirm_coverage, declared_coverage
from .input import frames_by_day
from .paths import immutable_file, install_snapshot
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
        if granularity not in ("day", "month", "year") or type(complete) is not bool:
            raise FQDBError("Invalid publication granularity/completion flag")
        schema = original.for_frequency(frequency)
        frames = frames_by_day(input_path, schema, frequency, trading_dates, period)
        entries = []
        if granularity == "day":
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
            if not period:
                raise FQDBError("Month/year publication requires an explicit YYYYMM/ YYYY period")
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
        if granularity not in ("month", "year") or type(complete) is not bool:
            raise FQDBError("Aggregation requires month or year granularity and a boolean completion flag")
        period = str(period)
        first, last = period_bounds(granularity, period)
        original = self.store.dataset(dataset)
        schema = original.for_frequency(frequency)
        entries = self._source_entries(schema, granularity, first, last)
        sources = self._select_sources(original, schema, entries, first, last)
        inputs = [
            {"period": entry.period, "sha256": entry.sha256, "info_hash": entry.info_hash}
            for entry in sources
        ]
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
            expected_digests={d: h for entry in sources for d, h in entry.daily_sources.items()},
            source_heads={entry.info_hash for entry in entries},
        )
        return {"entries": [result], "synthetic": original.synthetic, "external_publication": False}

    def _source_entries(self, schema, kind, first, last):
        return [
            entry
            for entry in self.store.entries(schema.id, schema.active_frequency, first, last)
            if entry.period_kind == "day" or (kind == "year" and entry.period_kind == "month")
        ]

    def _select_sources(self, original, schema, entries, first, last):
        active = {
            entry.info_hash: cache
            for entry, cache in self.store.active(schema.id, schema.active_frequency, first, last)
        }
        fingerprint = contract_hash(original)
        grouped = defaultdict(dict)
        for entry in entries:
            grouped[entry.period[:6]][entry.period] = entry

        def verified(entry):
            evidence = active.get(entry.info_hash)
            if not evidence or entry.sparse or entry.schema_hash != fingerprint:
                return False
            path = self.store.root / entry.file
            try:
                stat = path.stat()
                return (
                    stat.st_size == evidence["size"]
                    and stat.st_mtime_ns == evidence["mtime_ns"]
                    and sha256(path) == entry.sha256
                )
            except FileNotFoundError:
                return False

        descriptor = declared_coverage(self.store.root, original, schema.active_frequency)
        sources = []
        for period, children in sorted(grouped.items()):
            month = children.get(period)
            days = [entry for key, entry in sorted(children.items()) if key != period]
            if month is not None and verified(month):
                fresh = all(
                    not entry.sparse
                    and month.daily_sources.get(entry.trading_date) == entry.daily_sources[entry.trading_date]
                    for entry in days
                )
                if fresh and (month.complete or _rollup_receipt(self.store, month).get("sealed")):
                    try:
                        check_period_dates(
                            original,
                            schema.active_frequency,
                            month.days,
                            *period_bounds("month", period),
                            descriptor,
                        )
                    except FQDBError:
                        pass  # The declared calendar or publication states changed since this month was sealed.
                    else:
                        sources.append(month)
                        continue
            if month and (month.sparse or set(month.days) - {entry.trading_date for entry in days}):
                raise FQDBError(f"Verified daily inputs cannot replace the known monthly package: {period}")
            for entry in days:
                if not verified(entry):
                    raise FQDBError(f"Daily file is missing, changed, or stale: {entry.trading_date}")
            sources.extend(days)
        if not sources:
            raise FQDBError("No verified market files available for aggregation")
        return sources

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
        relative = "data/" + market_relative(schema.id, frequency, kind, period)
        staging = runtime_path(root, "staging")
        staging.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=staging, prefix="market-publish-") as temporary:
            path = Path(temporary) / Path(relative).name
            content = ParquetSpool(schema).write(path, frames, progress)
            days = tuple(sorted(content.groups))
            day_counts = {d: sum(counts.values()) for d, counts in content.counts.items()}
            if expected_digests is not None and expected_digests != content.digests:
                raise FQDBError("Rollup source digest differs from the trusted trading-day index")
            digest = sha256(path)
            key = schema.id, frequency, f"{kind}:{period}" if kind != "day" else days[0]
            with self._publication_lock():
                if source_heads is not None:
                    first, last = period_bounds(kind, period)
                    heads = self._source_entries(schema, kind, first, last)
                    if {entry.info_hash for entry in heads} != source_heads:
                        raise FQDBError("A rollup input was published or revised during aggregation")
                as_of = confirm_coverage(
                    original,
                    frequency,
                    days,
                    kind,
                    period,
                    complete,
                    as_of,
                    content.counts,
                    root=root,
                )
                previous = self.store.revisions(key)
                latest = previous[-1] if previous else None
                if latest and latest.sha256 == digest and latest.daily_sources == content.digests:
                    return self._adopt_existing(latest, path, rollup=rollup, sealed=complete, day_counts=day_counts)
                identity, payload = create_metadata(path, piece_size=ROLLUP_PIECE_SIZE)
                entry = Entry(
                    dataset=schema.id,
                    frequency=frequency,
                    trading_date=days[0],
                    version=max(int(version or 1), (latest.version if latest else 0) + 1),
                    file=relative,
                    size=path.stat().st_size,
                    sha256=digest,
                    info_hash=identity,
                    timezone=schema.timezone,
                    source=schema.source,
                    license=schema.license,
                    synthetic=schema.synthetic,
                    published_at=now(),
                    rows=content.rows,
                    symbols=tuple(sorted(content.symbols)),
                    schema_hash=contract_hash(original),
                    format_version=2,
                    period_kind=kind,
                    period=period,
                    start_date=days[0],
                    end_date=days[-1],
                    trading_days=days,
                    day_groups=content.groups,
                    daily_sources=content.digests,
                    complete=complete,
                    as_of=as_of,
                )
                entry = replace(entry, magnet=make_magnet(entry)).validate(root)
                self._stage(entry, path, payload)
                same = next((item for item in previous if item.info_hash == entry.info_hash), None)
                if same:
                    if same.sparse:
                        return self._activate(entry, register=True, rollup=rollup, sealed=complete, day_counts=day_counts)
                    if same.daily_sources != entry.daily_sources:
                        raise FQDBError("Existing content identity has a conflicting trading-day index")
                    active = self.store.active_revision(same.key)
                    if active and active[0].info_hash == same.info_hash:
                        write_publication(self.store, same, rollup=rollup, sealed=complete, day_counts=day_counts)
                    return same.to_dict()
                return self._activate(entry, register=True, rollup=rollup, sealed=complete, day_counts=day_counts)

    def _adopt_existing(self, entry, path, *, rollup, sealed, day_counts):
        root = self.store.root
        if rollup is not None and create_metadata(path, piece_size=ROLLUP_PIECE_SIZE)[0] != entry.info_hash:
            raise FQDBError("Existing torrent identity differs from the reproducible rollup profile")
        active = self.store.active_revision(entry.key)
        visible = root / entry.file
        snapshot = immutable_file(root, entry)
        if (
            active is not None
            and active[0].info_hash == entry.info_hash
            and visible.is_file()
            and visible.stat().st_size == active[1]["size"]
            and visible.stat().st_mtime_ns == active[1]["mtime_ns"]
            and snapshot.is_file()
            and sha256(snapshot) == entry.sha256
            and (visible.samefile(snapshot) or sha256(visible) == entry.sha256)
        ):
            write_publication(self.store, entry, rollup=rollup, sealed=sealed, day_counts=day_counts)
            return entry.to_dict()

        # A trusted catalog may know this identity before the bytes arrive.
        identity, payload = create_metadata(path)
        if identity != entry.info_hash:
            raise FQDBError("Known market content has a conflicting torrent identity")
        self._stage(entry, path, payload)
        return self._activate(entry, register=False, rollup=rollup, sealed=sealed, day_counts=day_counts)

    def _publication_lock(self):
        return FileLock(runtime_path(self.store.root, "state") / "publication.lock", timeout=60)

    def _stage(self, entry, path, payload):
        root = self.store.root
        info = validate_daily(payload, entry, root)
        if not verify_pieces(info, path):
            raise FQDBError("Market file failed native torrent piece verification")
        install_snapshot(root, entry, path)
        cached = torrent_cache_path(root, entry)
        if cached.exists():
            validate_daily(cached.read_bytes(), entry, root)
        else:
            atomic_bytes(cached, payload, immutable=True)
        if self.verify_seed is not None:
            self.verify_seed(entry)

    def _activate(self, entry, *, register, rollup=None, sealed=False, day_counts=None):
        active = self.store.active_revision(entry.key)
        known = self.store.entries_by_hash([entry.info_hash])
        try:
            if register:
                entry = self.store.add_entry(entry)
            self.store.activate(entry)
            current = self.store.active_revision(entry.key)
            if current is not None and current[0].info_hash == entry.info_hash:
                write_publication(self.store, entry, rollup=rollup, sealed=sealed, day_counts=day_counts)
        except BaseException:
            self.store.rollback_market_entry(
                entry, active[0] if active else None, keep_entry=entry.info_hash in known
            )
            raise
        return entry.to_dict()


def import_native_publication(store, entry, source, metadata):
    """Explicitly import verified legacy native metadata without changing its swarm."""
    source = Path(source)
    entry.validate(store.root)
    if entry.sparse or source.is_symlink() or not source.is_file() or source.name != Path(entry.file).name:
        raise FQDBError("Migration needs a rich publication and its original single Parquet file")
    info = validate_daily(metadata, entry, store.root)
    trackers = [tracker.url for tracker in info.trackers()]
    entry = replace(entry, magnet=make_magnet(entry, trackers), torrent="")
    publisher = Publisher(store)
    staging = runtime_path(store.root, "staging")
    staging.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=staging, prefix="native-import-") as directory:
        local = Path(directory) / source.name
        shutil.copy2(source, local)
        with publisher._publication_lock():
            publisher._stage(entry, local, metadata)
            return publisher._activate(entry, register=True)
