"""Filesystem catalog discovery, local publication and transactional remote synchronization."""

from base64 import b64decode, b64encode
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from functools import partial
import hashlib
import json
import os
from pathlib import Path
from threading import Lock
from time import monotonic

from filelock import FileLock
import httpx

from ..util import FQDBError, atomic_bytes, atomic_json, safe_path
from .magnet_manifest import (
    SCHEMA_VERSION,
    dataset_path,
    json_object,
    package_path,
    parse_catalog_labels,
    parse_dataset,
    parse_package,
    parse_root,
)
from .remote import MAX_CATALOG, github_archive_location, github_archive_reader, read_source, source_root
from .models import period_bounds
from .verification import inspect_package, problem

__all__ = [
    "MagnetCatalog",
    "OFFICIAL_SOURCE",
    "SCHEMA_VERSION",
    "dataset_path",
    "package_path",
    "parse_dataset",
    "parse_package",
    "parse_root",
]

OFFICIAL_SOURCE = "https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/main/catalog/index.json"
LABELS_PATH = "labels.json"
_SCAN_WORKERS = 8
_SAMPLE_SECONDS = 0.004


def _read_in_order(read, paths, *, parallel):
    if not parallel or len(paths) < _SCAN_WORKERS:
        yield from map(read, paths)
        return
    # Cached local disks usually finish these reads faster than dispatching Python threads.
    started = monotonic()
    first = list(map(read, paths[:4]))
    slow = monotonic() - started >= _SAMPLE_SECONDS
    yield from first
    if not slow:
        yield from map(read, paths[4:])
        return
    # Bound both open files and pending work on high-latency mounts.
    window = _SCAN_WORKERS * 4
    with ThreadPoolExecutor(max_workers=_SCAN_WORKERS, thread_name_prefix="catalog-read") as pool:
        for offset in range(4, len(paths), window):
            yield from pool.map(read, paths[offset:offset + window])


def default_catalog_source():
    return os.getenv("FQDB_DEFAULT_CATALOG_SOURCE", "").strip() or OFFICIAL_SOURCE


def _encode(payload):
    return json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False).encode() + b"\n"


def _digest(payload):
    return hashlib.sha256(payload).hexdigest() if payload is not None else None


def _set(path, payload):
    if payload is None:
        path.unlink(missing_ok=True)
    else:
        atomic_bytes(path, payload)


def _read(path):
    try:
        return path.read_bytes()
    except FileNotFoundError:
        return None


def _descriptor(path, payload, *, remote=False, strict_magnet=True):
    try:
        if len(payload) > MAX_CATALOG:
            raise FQDBError("Catalog descriptor exceeds the supported size")
        body = json_object(payload)
        if path.endswith("/index.json"):
            return parse_dataset(path, body)
        return parse_package(path, body, require_magnet=remote, strict_magnet=strict_magnet)
    except (ValueError, TypeError) as exc:
        raise FQDBError(f"{path}: {exc}") from exc


def _outside_published_range(path, payload, remote):
    if not path.endswith(".parquet.json"):
        return False
    parent = remote.get(dataset_path("/".join(path.split("/")[:4])))
    bounds = json_object(parent).get("provided_range") if parent is not None else None
    if not bounds:
        return False
    try:
        package = _descriptor(path, payload, strict_magnet=False)
    except FQDBError:
        return False
    return package["end_date"] < bounds["start_date"] or package["start_date"] > bounds["end_date"]


def _fetch_labels(fetch):
    payload = fetch(LABELS_PATH, optional=True)
    if payload is None:
        return {}
    try:
        return parse_catalog_labels(json_object(payload))
    except FQDBError as exc:
        raise FQDBError(f"{LABELS_PATH}: {exc}") from exc


def _with_catalog_labels(payload, dataset, defaults):
    inline = dataset.get("labels", {})
    inherited = {
        dimension: defaults[dimension][dataset[dimension]] for dimension in sorted(defaults)
        if dimension not in inline and dataset[dimension] in defaults[dimension]
    }
    if not inherited:
        return payload
    updated = _encode(json_object(payload) | {"labels": inherited | inline})
    if len(updated) > MAX_CATALOG:
        raise FQDBError(f"{dataset['path']}: Catalog descriptor with labels exceeds the supported size")
    return updated


def _request_failed(error):
    while error is not None:
        if isinstance(error, httpx.RequestError):
            return True
        error = error.__cause__
    return False


class _EvidenceReads:
    """A shared result exists only while read-only catalog scans overlap."""

    def __init__(self):
        self.lock = Lock()
        self.generation = None
        self.users = 0

    @contextmanager
    def session(self, *, full):
        with self.lock:
            if self.generation is None:
                self.generation = {}
            reads = self.generation
            self.users += 1
        try:
            yield reads
        finally:
            with self.lock:
                self.users -= 1
                if self.users == 0 or (full and self.generation is reads):
                    self.generation = None

    def read(self, reads, key, load):
        with self.lock:
            result = reads.get(key)
            first = result is None
            if first:
                result = reads[key] = Future()
        if first:
            try:
                result.set_result(load())
            except BaseException as error:
                result.set_exception(error)
                raise
        package, issues = result.result()
        if package is not None:
            # Catalogs.inspect decorates each observation with local version and task state.
            package = package | {"issues": list(package["issues"])}
        return package, list(issues)


class MagnetCatalog:
    def __init__(self, root):
        self.root = Path(root).expanduser().resolve()
        self.directory = self.root / "catalog"
        self._evidence_reads = _EvidenceReads()
        self.state = self.root / ".state/catalog"
        self.sync_state = self.state / "sync.json"
        self.journal = self.state / "transaction.json"

    @contextmanager
    def _locked(self):
        self.state.mkdir(parents=True, exist_ok=True)
        with FileLock(self.state / "lock", timeout=30):
            self._recover()
            yield

    def _path(self, relative):
        target = safe_path(self.root, "catalog/" + relative)
        if target != self.directory / relative:
            raise FQDBError(f"Catalog paths must be canonical and must not use symlinks: {relative}")
        return target

    def _recover(self):
        if self.journal.exists():
            journal = json_object(self.journal.read_bytes())
            for relative, encoded in journal["files"].items():
                _set(self._path(relative), b64decode(encoded) if encoded is not None else None)
            sync = journal["sync"]
            if journal["restore_sync"]:
                _set(self.sync_state, b64decode(sync) if sync is not None else None)
            self.journal.unlink()

    def _commit(self, changes, records=None):
        if not changes and records is None:
            return
        files = {relative: _read(self._path(relative)) for relative in changes}
        previous = _read(self.sync_state) if records is not None else None
        atomic_json(
            self.journal,
            {
                "files": {
                    path: b64encode(data).decode() if data is not None else None
                    for path, data in files.items()
                },
                "restore_sync": records is not None,
                "sync": b64encode(previous).decode() if previous is not None else None,
            },
        )
        try:
            for relative, payload in changes.items():
                _set(self._path(relative), payload)
            if records is not None:
                atomic_json(self.sync_state, {"files": records})
            self.journal.unlink()
        except BaseException:
            self._recover()
            raise

    def _paths(self, pattern, scope=None):
        directory = self.directory / scope if scope else self.directory
        return sorted(path.relative_to(self.directory).as_posix() for path in directory.rglob(pattern))

    def _descriptor_paths(self):
        indexes, packages = [], []
        pending = [self.directory]
        while pending:
            directory = pending.pop()
            parent = directory.relative_to(self.directory)
            try:
                with os.scandir(directory) as entries:
                    for entry in entries:
                        if entry.is_dir(follow_symlinks=False):
                            pending.append(directory / entry.name)
                        match = os.path.normcase(entry.name)
                        if match == "index.json":
                            if not entry.is_symlink() or (directory / entry.name).exists():
                                indexes.append((parent / entry.name).as_posix())
                        elif match.endswith(".parquet.json"):
                            packages.append((parent / entry.name).as_posix())
            except PermissionError:
                continue
            except (FileNotFoundError, NotADirectoryError):
                if directory != self.directory:
                    raise
        return sorted(indexes), sorted(packages)

    def _scan_datasets(self, paths, *, parallel=False):
        issues = []
        datasets = {}

        def read(relative):
            try:
                return _descriptor(relative, self._path(relative).read_bytes()), None
            except (OSError, FQDBError) as exc:
                return None, problem(relative, "dataset_descriptor", str(exc))

        for dataset, issue in _read_in_order(read, [p for p in paths if p != "index.json"], parallel=parallel):
            if issue is not None:
                issues.append(issue)
            else:
                datasets[dataset["scope"]] = dataset
        return datasets, issues

    def _scan(self, *, deep=False, path=None, scope=None, changed=(), readonly=False, include_file_stat=False,
              shared=None, stamp=None):
        if path is not None:
            if not isinstance(path, str) or not path.endswith(".parquet.json"):
                raise FQDBError("Expected a Parquet package descriptor path")
            scope = "/".join(path.split("/")[:4])
        parallel = readonly and not deep
        if readonly and scope is None:
            index_paths, package_paths = self._descriptor_paths()
            datasets, issues = self._scan_datasets(index_paths, parallel=parallel)
        else:
            index_paths = [dataset_path(scope)] if scope is not None else self._paths("index.json")
            datasets, issues = self._scan_datasets(index_paths)
            package_paths = [path] if path is not None else self._paths("*.parquet.json", scope)

        def read(relative):
            scope = "/".join(relative.split("/")[:4])
            if scope not in datasets:
                return None, ()
            try:
                package = _descriptor(relative, self._path(relative).read_bytes(), strict_magnet=False)
            except (OSError, FQDBError) as exc:
                return None, [problem(relative, "package_descriptor", str(exc))]
            package.update(
                inspect_package(
                    self.root,
                    self.state / "inspections",
                    datasets[scope],
                    package,
                    deep=deep or relative in changed,
                    readonly=readonly,
                    include_file_stat=include_file_stat,
                )
            )
            if package["magnet_error"]:
                package["issues"].append(problem(relative, "magnet", package["magnet_error"]))
            return package, package["issues"]

        def read_evidence(relative):
            if shared is None:
                return read(relative)
            return self._evidence_reads.read(shared, (stamp, relative, include_file_stat), lambda: read(relative))

        packages = []
        for package, problems in _read_in_order(read_evidence, package_paths, parallel=parallel):
            issues.extend(problems)
            if package is not None:
                packages.append(package)
        return {"datasets": list(datasets.values()), "packages": packages, "issues": issues, "errors": issues}

    def _read_stamp(self):
        if self.journal.exists():
            raise FQDBError("磁力目录正在更新，请稍后刷新。")
        try:
            stat = self.state.stat()
        except FileNotFoundError:
            return None
        return stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns

    def scan(self, *, deep=False, path=None, scope=None, readonly=False, include_file_stat=False):
        """Discover files first, then compare descriptors to local Parquet evidence."""
        if readonly:
            # Every managed catalog commit creates/removes a journal in this directory.
            # A display-only read must neither repair that journal nor create a lock/cache.
            before = self._read_stamp()
            if not deep and path is None:
                with self._evidence_reads.session(full=scope is None) as reads:
                    result = self._scan(scope=scope, readonly=True, include_file_stat=include_file_stat,
                                        shared=reads, stamp=before)
            else:
                result = self._scan(deep=deep, path=path, scope=scope, readonly=True, include_file_stat=include_file_stat)
            if before != self._read_stamp():
                raise FQDBError("磁力目录正在更新，请稍后刷新。")
            return result
        with self._locked():
            return self._scan(deep=deep, path=path, scope=scope, include_file_stat=include_file_stat)

    def dataset_descriptor(self, scope):
        """Read the current scope declaration without scanning its files."""
        relative = dataset_path(scope)
        before = self._read_stamp()
        payload = _read(self._path(relative))
        descriptor = None if payload is None else _descriptor(relative, payload)
        if self._read_stamp() != before:
            raise FQDBError("磁力目录正在更新，请稍后刷新。")
        return descriptor

    def range_descriptors(self, scope, start=None, end=None):
        """Read the selected scope's declarations without opening unrelated Parquet files."""
        before = self._read_stamp()
        index_path = dataset_path(scope)
        payload = _read(self._path(index_path))
        index = None if payload is None else _descriptor(index_path, payload)
        packages = []
        low = start.replace("-", "") if start else None
        high = end.replace("-", "") if end else None
        latest = None
        if index is not None:
            # A dataset without explicit bounds may need a declaration outside the request to locate its latest date.
            latest = (index.get("provided_range") or {}).get("end_date") or max(index.get("period_states", {}), default="")
            target = max(start or "", end or "")
            outside = []
            for path in self._paths("*.parquet.json", scope):
                period = Path(path).name.removesuffix(".parquet.json")
                if (low and period < low[:len(period)]) or (high and period > high[:len(period)]):
                    if latest < target and not index.get("provided_range"):
                        kind = {4: "year", 6: "month", 8: "day"}.get(len(period))
                        outside.append((period_bounds(kind, period)[1], path))
                    continue
                payload = _read(self._path(path))
                if payload is None:
                    continue
                package = _descriptor(path, payload, strict_magnet=False)
                packages.append(package)
                latest = max(latest, max(package["daily_rows"]))
            for possible_end, path in sorted(outside, reverse=True):
                if latest >= target or possible_end <= latest:
                    break
                payload = _read(self._path(path))
                if payload is None:
                    continue
                package = _descriptor(path, payload, strict_magnet=False)
                latest = max(latest, max(package["daily_rows"]))
        if before != self._read_stamp():
            raise FQDBError("磁力目录正在更新，请稍后刷新。")
        return index, packages, latest or None

    def dataset_source(self, scope):
        """Identify the mirror that last installed the current scope declaration."""
        path = dataset_path(scope)
        before = self._read_stamp()
        record = self._records().get(path, {})
        source = record.get("source")
        if source:
            payload = _read(self._path(path))
            if payload is None or record.get("digest") != _digest(payload):
                source = None
        if before != self._read_stamp():
            raise FQDBError("磁力目录正在更新，请稍后刷新。")
        return source

    def dataset_descriptors(self):
        """Read visible scope declarations without inspecting package files."""
        before = self._read_stamp()
        datasets, _ = self._scan_datasets(self._paths("index.json"))
        if before != self._read_stamp():
            raise FQDBError("磁力目录正在更新，请稍后刷新。")
        return list(datasets.values())

    def resolve_scope(self, dataset=None, frequency=None):
        """Infer omitted scope fields only when the catalog identifies a single dataset."""
        matching = [
            item for item in self.dataset_descriptors()
            if (dataset is None or item["dataset"] == dataset)
            and (frequency is None or item["frequency"] == frequency)
        ]
        if not matching:
            raise FQDBError("当前目录没有符合条件的数据集，请指定数据集和频率。")
        if len(matching) > 1:
            raise FQDBError("目录有多个匹配的数据集，请选择数据集和频率。")
        return matching[0]

    def package_descriptor(self, path):
        """Read one visible package without inspecting Parquet or updating catalog state."""
        if not isinstance(path, str) or not path.endswith(".parquet.json"):
            raise FQDBError("Expected a Parquet package descriptor path")
        index = dataset_path("/".join(path.split("/")[:4]))
        before = self._read_stamp()
        try:
            _descriptor(index, self._path(index).read_bytes())
            package = _descriptor(path, self._path(path).read_bytes(), strict_magnet=False)
        except FileNotFoundError as exc:
            raise FQDBError(f"No visible catalog package: {path}") from exc
        if self._read_stamp() != before:
            raise FQDBError("磁力目录正在更新，请稍后刷新。")
        return package

    @staticmethod
    def _read_remote(source, read, *, cache_dir=None):
        with httpx.Client() as client:
            def fetch(relative, *, optional=False):
                try:
                    return read_source(source, relative, cache_dir=cache_dir, client=client, optional=optional)
                except (OSError, ValueError, httpx.HTTPError) as exc:
                    raise FQDBError(f"Cannot read catalog object {relative}: {exc}") from exc

            try:
                return read(fetch), None
            except FQDBError as raw_error:
                if not _request_failed(raw_error):
                    raise
                archive = github_archive_location(source)
                if archive is None:
                    raise
                try:
                    with github_archive_reader(client, *archive) as archive_read:
                        return read(archive_read), "github_archive"
                except (ValueError, OSError, httpx.HTTPError) as exc:
                    raise FQDBError(f"{raw_error}. GitHub archive fallback failed: {exc}") from exc

    @staticmethod
    def _fetch_index(fetch):
        try:
            return parse_root(json_object(fetch("index.json")))
        except FQDBError as exc:
            raise FQDBError(f"Catalog index: {exc}") from exc

    @classmethod
    def _fetch_snapshot(cls, fetch):
        index = cls._fetch_index(fetch)
        labels = _fetch_labels(fetch)
        payloads = {}
        identities = set()
        for path in index["datasets"] + index["packages"]:
            payload = fetch(path)
            descriptor = _descriptor(path, payload, remote=True)
            if path.endswith("/index.json"):
                payload = _with_catalog_labels(payload, descriptor, labels)
            identity = descriptor.get("info_hash")
            if identity is not None:
                if identity in identities:
                    raise FQDBError(f"Multiple package paths use one magnet identity: {path}")
                identities.add(identity)
            payloads[path] = payload
        return payloads

    def test_source(self, source):
        """Read and validate a fresh root index without modifying the catalog or HTTP cache."""
        root = source_root(source)
        index, transport = self._read_remote(root, self._fetch_index)
        result = {key: len(index[key]) for key in ("datasets", "packages")}
        if transport is not None:
            result["transport"] = transport
        return result

    def _records(self):
        content = _read(self.sync_state)
        return json_object(content)["files"] if content is not None else {}

    def _sync_changes(self, remote, records, *, source, official):
        changes, added, updated, removed = {}, [], [], []
        available = {path: _read(self._path(path)) for path in records.keys() | remote.keys()}
        for path, record in records.items():
            record["hidden"] = available[path] is None
        for path, payload in remote.items():
            current = available[path]
            record = records.get(path)
            if record and record["hidden"]:
                continue
            if not path.endswith("/index.json"):
                parent = dataset_path("/".join(path.split("/")[:4]))
                if records.get(parent, {}).get("hidden"):
                    continue
            if not official and current is not None and (record is None or _digest(current) != record["digest"]):
                records.setdefault(path, {"digest": None, "hidden": False})
                continue
            if current != payload:
                changes[path] = payload
                (added if current is None else updated).append(path)
            owner = record.get("source") if record and current == payload else None
            records[path] = {"digest": _digest(payload), "hidden": False, "source": owner or source}
        candidates = {
            path for path in records.keys() - remote.keys()
            if records[path].get("source") == source
            and available[path] is not None and _digest(available[path]) == records[path]["digest"]
        }
        for path in candidates:
            if official and not _outside_published_range(path, available[path], remote):
                continue
            if path.endswith("/index.json") and any(
                child not in candidates for child in self._paths("*.parquet.json", path.removesuffix("/index.json"))
            ):
                continue
            changes[path] = None
            removed.append(path)
            del records[path]
        return changes, {"added": sorted(added), "updated": sorted(updated), "removed": sorted(removed)}

    def sync(self, source=None):
        """Apply a validated snapshot using official or mirror merge rules."""
        source = source_root(default_catalog_source() if source is None else source)
        official = source == source_root(OFFICIAL_SOURCE)
        self.state.mkdir(parents=True, exist_ok=True)
        # Serialize syncs without preventing offline readers from scanning while HTTP is in flight.
        with FileLock(self.state / "sync.lock", timeout=30):
            remote, transport = self._read_remote(source, self._fetch_snapshot, cache_dir=self.state / "http")
            with self._locked():
                records = self._records()
                changes, result = self._sync_changes(remote, records, source=source, official=official)
                if changes or records != self._records():
                    self._commit(changes, records)
                scan = self._scan(changed=set(result["added"] + result["updated"]))
            if transport is not None:
                result["transport"] = transport
            return (
                scan
                | result
                | {"source": source, "hidden": sorted(path for path, r in records.items() if r["hidden"])}
            )

    def _write_manual(self, descriptors):
        records = self._records()
        changes = {}
        for relative, payload in descriptors.items():
            _descriptor(relative, payload)
            previous = _read(self._path(relative))
            if previous != payload:
                changes[relative] = payload
            record = records.get(relative)
            if record is None or record["hidden"]:
                records[relative] = {"digest": record["digest"] if record else None, "hidden": False}
        self._commit(changes, records if records != self._records() else None)

    def write_dataset(self, scope, payload):
        with self._locked():
            self._write_manual({dataset_path(scope): _encode(payload)})

    def write_package(self, scope, period, payload):
        with self._locked():
            if not self._path(dataset_path(scope)).is_file():
                raise FQDBError("A dataset index is required before writing its package")
            self._write_manual({package_path(scope, period): _encode(payload)})

    def write_publication(self, scope, dataset_payload, period, package_payload):
        with self._locked():
            index = dataset_path(scope)
            previous = _read(self._path(index))
            declared = {"name": scope.rsplit("/", 1)[0]}
            if previous is not None:
                current = _descriptor(index, previous)
                declared.update({
                    key: current[key]
                    for key in ("name", "kind", "labels", "period_states", "provided_range")
                    if key in current
                })
            self._write_manual(
                {
                    index: _encode(declared | dataset_payload),
                    package_path(scope, period): _encode(package_payload),
                }
            )

    def import_local(self, source, *, relative=None):
        """Install a directory/index snapshot or one descriptor as manual metadata."""
        incoming = Path(source).expanduser().resolve()
        with self._locked():
            descriptors, directory = self._manual_descriptors(incoming, relative)
            labels = _fetch_labels(partial(read_source, directory)) if directory is not None else {}
            for path, payload in descriptors.items():
                info = _descriptor(path, payload)
                parent = dataset_path(info["scope"])
                if (
                    not path.endswith("/index.json")
                    and parent not in descriptors
                    and not self._path(parent).is_file()
                ):
                    raise FQDBError(f"Import dataset index {parent} before its package {path}")
                if path == parent:
                    descriptors[path] = _with_catalog_labels(payload, info, labels)
            self._write_manual(descriptors)
            return self._scan(changed=descriptors) | {"imported": sorted(descriptors)}

    def _manual_descriptors(self, incoming, relative):
        if incoming.is_dir():
            if relative is not None:
                raise FQDBError("An explicit descriptor path requires a single local JSON file")
            if (incoming / "catalog").is_dir():
                incoming /= "catalog"
            if not (incoming / "index.json").is_file():
                return {
                    path.relative_to(incoming).as_posix(): path.read_bytes()
                    for pattern in ("index.json", "*.parquet.json")
                    for path in sorted(incoming.rglob(pattern))
                }, incoming
            incoming /= "index.json"
        payload = incoming.read_bytes()
        if relative is None and incoming.name == "index.json" and "datasets" in json_object(payload):
            index = parse_root(json_object(payload))
            return {
                path: safe_path(incoming.parent, path).read_bytes()
                for path in index["datasets"] + index["packages"]
            }, incoming.parent
        if relative is not None:
            return {relative: payload}, None
        for length in (5, 6, 7):
            inferred = "/".join(incoming.parts[-length:])
            try:
                info = _descriptor(inferred, payload)
            except FQDBError:
                continue
            descriptors = {inferred: payload}
            if not inferred.endswith("/index.json"):
                index = dataset_path(info["scope"])
                source_index = incoming.parents[length - 1] / index
                if source_index.is_file() and not self._path(index).is_file():
                    descriptors[index] = source_index.read_bytes()
            return descriptors, None
        raise FQDBError("Supply the canonical catalog-relative path for this descriptor")
