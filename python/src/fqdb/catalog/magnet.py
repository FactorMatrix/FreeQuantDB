"""Filesystem catalog discovery, local publication and transactional remote synchronization."""

from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from functools import partial
from itertools import groupby
import hashlib
import json
import os
from pathlib import Path
from stat import S_ISDIR
from tempfile import NamedTemporaryFile
from threading import Lock
from time import monotonic

from filelock import FileLock

from ..backend.spring import manage, wait_native_job
from ..util import FQDBError, safe_path
from .magnet_manifest import (
    SCHEMA_VERSION,
    dataset_path,
    json_object,
    package_path,
    package_input,
    validate_packages,
    parse_catalog_labels,
    parse_dataset,
    parse_package,
    parse_root,
)
from .remote import (
    MAX_CATALOG, MirrorRequestError, github_archive_location, github_archive_reader, read_source, read_sources, source_root,
)
from .verification import classify_observations, inspect_package, problem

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
EASYTIER_PATH = "easytier.json"
ROOT_FILES = ("index.json", LABELS_PATH, EASYTIER_PATH, "README.md")
_EDITABLE_COMPONENTS = {LABELS_PATH, EASYTIER_PATH}
_SCAN_WORKERS = 8
_SCAN_BATCH = 128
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


def _package_evidence(path, data, *, remote=False, strict=False):
    if len(data) > MAX_CATALOG:
        raise FQDBError("Catalog descriptor exceeds the supported size")
    return package_input(path, json_object(data), required=remote, strict=strict)


def _package_descriptors(files, *, remote=False):
    inputs = []
    for path, data in files:
        try:
            inputs.append(_package_evidence(path, data, remote=remote))
        except (TypeError, ValueError) as error:
            raise FQDBError(f"{path}: {error}") from error
    packages = []
    for item, (package, error) in zip(inputs, validate_packages(inputs), strict=True):
        if error is not None:
            raise FQDBError(f"{item['path']}: {error}")
        packages.append(package)
    return packages


def _fetch_labels(fetch):
    payload = fetch(LABELS_PATH, optional=True)
    if payload is None:
        return {}
    try:
        return parse_catalog_labels(json_object(payload))
    except FQDBError as exc:
        raise FQDBError(f"{LABELS_PATH}: {exc}") from exc


def _catalog_labels(datasets, defaults):
    if not datasets or not defaults:
        return {}
    keys = ("path", "market", "asset", "data_type", "frequency")
    indexes = [{key: dataset[key] for key in keys} for dataset in datasets]
    return manage("catalog.labels", {"indexes": indexes, "defaults": defaults})


def _request_failed(error):
    while error is not None:
        if isinstance(error, MirrorRequestError):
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

    def reserve(self, reads, key):
        if reads is None:
            return Future(), True
        with self.lock:
            if key in reads:
                return reads[key], False
            future = reads[key] = Future()
            return future, True

    def get(self, reads, key, load):
        if reads is None:
            return load()
        result, first = self.reserve(reads, key)
        if first:
            try:
                result.set_result(load())
            except BaseException as error:
                result.set_exception(error)
                raise
        return result.result()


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

    def _path(self, relative, *, resolved_root=None):
        target = safe_path(self.root, "catalog/" + relative, resolved_root=resolved_root)
        if target != self.directory / relative:
            raise FQDBError(f"Catalog paths must be canonical and must not use symlinks: {relative}")
        return target

    def _recover(self):
        if self.journal.exists():
            wait_native_job("catalog.recover_files", {"root": str(self.root)})

    def _commit(self, changes, records=None):
        if not changes and records is None:
            return
        with NamedTemporaryFile(dir=self.state, prefix="upload-", suffix=".bin", delete=False) as upload:
            staged = Path(upload.name)
            extents = []
            try:
                for relative, payload in changes.items():
                    extents.append([relative, upload.tell(), len(payload) if payload is not None else -1])
                    if payload is not None:
                        upload.write(payload)
            except BaseException:
                upload.close()
                staged.unlink(missing_ok=True)
                raise
        try:
            wait_native_job("catalog.commit_files", {
                "root": str(self.root), "upload": staged.name, "changes": extents, "records": records,
            })
        finally:
            staged.unlink(missing_ok=True)

    def _paths(self, pattern, scope=None):
        directory = self.directory / scope if scope else self.directory
        return sorted(path.relative_to(self.directory).as_posix() for path in directory.rglob(pattern))

    def _descriptor_paths(self, *, scope=None, shared=None, stamp=None, parallel=True):
        start = self.directory / scope if scope else self.directory

        def list_directory(directory):
            parent = directory.relative_to(self.directory)
            children, indexes, packages = [], [], []
            try:
                with os.scandir(directory) as entries:
                    for entry in entries:
                        if entry.is_dir(follow_symlinks=False):
                            children.append(directory / entry.name)
                        match = os.path.normcase(entry.name)
                        if match == "index.json":
                            if not entry.is_symlink() or (directory / entry.name).exists():
                                indexes.append((parent / entry.name).as_posix())
                        elif match.endswith(".parquet.json"):
                            packages.append((parent / entry.name).as_posix())
            except PermissionError:
                pass
            except (FileNotFoundError, NotADirectoryError):
                if directory != start:
                    raise
            return children, indexes, packages

        def discover(directory):
            return self._evidence_reads.get(shared, ("directory", stamp, directory), lambda: list_directory(directory))

        indexes, packages = [], []
        pending = [start]
        while pending:
            children = []
            for directories, index_paths, package_paths in _read_in_order(discover, pending, parallel=parallel):
                children.extend(directories)
                indexes.extend(index_paths)
                packages.extend(package_paths)
            pending = children
        return sorted(indexes), sorted(packages)

    def _scan_datasets(self, paths, *, parallel=False, shared=None, stamp=None):
        issues = []
        datasets = []

        def read(relative):
            try:
                return _descriptor(relative, self._path(relative).read_bytes()), None
            except (OSError, FQDBError) as exc:
                return None, problem(relative, "dataset_descriptor", str(exc))

        def descriptor(relative):
            return self._evidence_reads.get(shared, ("index", stamp, relative), lambda: read(relative))

        for dataset, issue in _read_in_order(descriptor, [p for p in paths if p != "index.json"], parallel=parallel):
            if issue is not None:
                issues.append(issue)
            else:
                datasets.append(dataset)
        return {dataset["scope"]: dataset for dataset in self._display_labels(datasets)}, issues

    def _local_labels(self):
        payload = _read(self._path(LABELS_PATH))
        return parse_catalog_labels(json_object(payload)) if payload is not None else {}

    def _display_labels(self, datasets):
        records = self._records()
        primary = source_root(default_catalog_source())
        local, labels = [], {}
        for dataset in datasets:
            path = dataset["path"]
            record = records.get(path, {})
            if isinstance(record.get("catalog_labels"), dict):
                labels[path] = record["catalog_labels"]
            elif "catalog_labels" in record or record.get("source") in (None, primary):
                local.append(dataset)
        if local:
            labels.update(_catalog_labels(local, self._local_labels()))
        return [dataset | {"labels": labels[dataset["path"]]} if labels.get(dataset["path"]) else dataset
                for dataset in datasets]

    def _scan(self, *, deep=False, path=None, scope=None, changed=(), readonly=False, include_file_stat=False,
              shared=None, stamp=None):
        if path is not None:
            if not isinstance(path, str) or not path.endswith(".parquet.json"):
                raise FQDBError("Expected a Parquet package descriptor path")
            scope = "/".join(path.split("/")[:4])
        parallel = readonly and not deep
        if readonly and path is None:
            scoped_index = dataset_path(scope) if scope is not None else None
            index_paths, package_paths = self._descriptor_paths(scope=scope, shared=shared, stamp=stamp, parallel=parallel)
            datasets, issues = self._scan_datasets(
                [scoped_index] if scoped_index else index_paths, parallel=parallel, shared=shared, stamp=stamp,
            )
        else:
            index_paths = [dataset_path(scope)] if scope is not None else self._paths("index.json")
            datasets, issues = self._scan_datasets(index_paths)
            package_paths = [path] if path is not None else self._paths("*.parquet.json", scope)

        # Keep one root boundary for the scan. Each candidate still resolves
        # its own links and may not leave that boundary.
        resolved_root = self.root.resolve()

        def read_input(relative):
            if "/".join(relative.split("/")[:4]) not in datasets:
                return None, ()
            try:
                data = self._path(relative, resolved_root=resolved_root).read_bytes()
                return _package_evidence(relative, data), ()
            except (OSError, FQDBError, ValueError) as exc:
                return None, [problem(relative, "package_descriptor", str(exc))]

        def missing_directory(prefix):
            try:
                candidate = safe_path(self.root, prefix, resolved_root=resolved_root)
                return not S_ISDIR(candidate.stat().st_mode)
            except (FileNotFoundError, NotADirectoryError):
                return True
            except (OSError, FQDBError):
                # Escaping symlinks, permissions and other errors must still be
                # reported by the normal candidate inspection.
                return False

        def absent_prefixes(scope_parts, paths):
            if not readonly or deep or len(paths) < _SCAN_BATCH:
                return ()
            prefix = "data/" + "/".join(scope_parts)
            if missing_directory(prefix):
                return (prefix + "/",)
            years = {"/".join(path.split("/")[:5]) for path in paths}
            return tuple("data/" + year + "/" for year in sorted(years) if missing_directory("data/" + year))

        def inspected(result, prefixes):
            package, problems = result
            if package is None:
                return None, problems
            key = ("inspection", stamp, package["path"], include_file_stat)

            def inspect():
                observed = inspect_package(
                    self.root, self.state / "inspections", datasets[package["scope"]], package,
                    native_only=True, deep=deep or package["path"] in changed, readonly=readonly,
                    include_file_stat=include_file_stat, resolved_root=resolved_root,
                    known_missing=bool(prefixes and package["file"].startswith(prefixes)),
                )
                return package | observed

            return self._evidence_reads.get(shared, key, inspect).copy(), ()

        def read_batch(paths):
            tickets, owned = [], {}
            for relative in paths:
                ticket, first = self._evidence_reads.reserve(shared, ("manifest", stamp, relative))
                tickets.append(ticket)
                if first:
                    owned[relative] = ticket
            try:
                inputs = []
                for relative, (item, problems) in zip(owned, _read_in_order(read_input, list(owned), parallel=parallel)):
                    if item is None:
                        owned[relative].set_result((None, problems))
                    else:
                        inputs.append(item)
                for item, (package, error) in zip(inputs, validate_packages(inputs), strict=True):
                    relative = item["path"]
                    problems = [problem(relative, "package_descriptor", f"{relative}: {error}")] if error else []
                    owned[relative].set_result((package, problems))
            except BaseException as error:
                for ticket in owned.values():
                    if not ticket.done():
                        ticket.set_exception(error)
                raise
            return [ticket.result() for ticket in tickets]

        packages = []
        for scope_parts, scoped_paths in groupby(package_paths, key=lambda p: tuple(p.split("/")[:4])):
            paths = list(scoped_paths)
            prefixes = absent_prefixes(scope_parts, paths)
            observe = partial(inspected, prefixes=prefixes)
            for offset in range(0, len(paths), _SCAN_BATCH):
                descriptors = read_batch(paths[offset:offset + _SCAN_BATCH])
                observations = list(_read_in_order(observe, descriptors, parallel=parallel))
                classify_observations([p for p, _ in observations if p is not None])
                for package, problems in observations:
                    if package is None:
                        issues.extend(problems)
                    else:
                        issues.extend(package["issues"])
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
        descriptor = None if payload is None else self._display_labels([_descriptor(relative, payload)])[0]
        if self._read_stamp() != before:
            raise FQDBError("磁力目录正在更新，请稍后刷新。")
        return descriptor

    def range_descriptors(self, scope, start=None, end=None):
        """Read the selected scope's declarations without opening unrelated Parquet files."""
        before = self._read_stamp()
        index_path = dataset_path(scope)
        payload = _read(self._path(index_path))
        index = None if payload is None else self._display_labels([_descriptor(index_path, payload)])[0]
        packages = []
        latest = None
        if index is not None:
            plan = manage("catalog.range", {
                "index": index, "start": start, "end": end, "paths": self._paths("*.parquet.json", scope),
            })
            latest = plan["latest"]
            for offset in range(0, len(plan["paths"]), 128):
                batch = ((path, _read(self._path(path))) for path in plan["paths"][offset:offset + 128])
                packages.extend(_package_descriptors((path, raw) for path, raw in batch if raw is not None))
            for package in packages:
                latest = max(latest, max(package["daily_rows"]))
            for possible_end, path in plan["outside"]:
                if latest >= plan["target"] or possible_end <= latest:
                    break
                payload = _read(self._path(path))
                if payload is not None:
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
        indexes = {item["scope"]: item for item in self.dataset_descriptors()}
        selected = manage("catalog.resolve", {
            "indexes": [{k: i[k] for k in ("scope", "dataset", "frequency")} for i in indexes.values()],
            "dataset": dataset, "frequency": frequency,
        })
        return indexes[selected]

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
        def fetch(relative, *, optional=False):
            try:
                return read_source(source, relative, cache_dir=cache_dir, optional=optional)
            except (OSError, ValueError) as exc:
                raise FQDBError(f"Cannot read catalog object {relative}: {exc}") from exc
        fetch.many = lambda paths: read_sources(source, paths, cache_dir=cache_dir)

        try:
            return read(fetch), None
        except FQDBError as raw_error:
            if not _request_failed(raw_error):
                raise
            archive = github_archive_location(source)
            if archive is None:
                raise
            try:
                with github_archive_reader(*archive) as archive_read:
                    return read(archive_read), "github_archive"
            except (ValueError, OSError) as exc:
                raise FQDBError(f"{raw_error}. GitHub archive fallback failed: {exc}") from exc

    @staticmethod
    def _fetch_index(fetch):
        try:
            return parse_root(json_object(fetch("index.json")))
        except FQDBError as exc:
            raise FQDBError(f"Catalog index: {exc}") from exc

    @classmethod
    def _fetch_snapshot(cls, fetch, *, primary=False):
        root = fetch("index.json")
        try:
            index = parse_root(json_object(root))
        except FQDBError as exc:
            raise FQDBError(f"Catalog index: {exc}") from exc
        labels_raw = fetch(LABELS_PATH, optional=True)
        try:
            labels = parse_catalog_labels(json_object(labels_raw)) if labels_raw is not None else {}
        except FQDBError as exc:
            raise FQDBError(f"{LABELS_PATH}: {exc}") from exc
        root_files = {"index.json": root, LABELS_PATH: labels_raw}
        if primary:
            root_files[EASYTIER_PATH] = fetch(EASYTIER_PATH, optional=True)
            root_files["README.md"] = fetch("README.md", optional=True)
        payloads, datasets = {}, []
        for path in index["datasets"]:
            payload = fetch(path)
            datasets.append(_descriptor(path, payload, remote=True))
            payloads[path] = payload
        identities = []
        for offset in range(0, len(index["packages"]), 128):
            paths = index["packages"][offset:offset + 128]
            batch = list(zip(paths, fetch.many(paths), strict=True))
            packages = _package_descriptors(batch, remote=True)
            identities.extend({"path": p["path"], "id": p["info_hash"]} for p in packages)
            payloads.update(batch)
        manage("catalog.identities", {"packages": identities})
        return payloads, root_files, _catalog_labels(datasets, labels) if not primary else {}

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
        root_records = {path: records.pop(path) for path in ROOT_FILES if path in records}
        available = {path: _read(self._path(path)) for path in records.keys() | remote.keys()}
        plan = manage("catalog.merge", {
            "source": source, "official": official, "records": records,
            "current": {path: _digest(data) for path, data in available.items()},
            "remote": {path: _digest(data) for path, data in remote.items()},
        })
        candidates = plan["candidates"]
        evidence = []
        for path in candidates:
            row = {"path": path}
            if path.endswith("/index.json"):
                row["children"] = self._paths("*.parquet.json", path.removesuffix("/index.json"))
            elif official:
                parent = remote.get(dataset_path("/".join(path.split("/")[:4])))
                if parent is not None and (bounds := json_object(parent).get("provided_range")):
                    try:
                        package = _descriptor(path, available[path], strict_magnet=False)
                    except FQDBError:
                        pass
                    else:
                        row.update(bounds=bounds, published={k: package[k] for k in ("start_date", "end_date")})
            evidence.append(row)
        removed = manage("catalog.retire", {
            "official": official, "candidates": candidates, "evidence": evidence,
        }) if candidates else []
        records.clear()
        records.update(plan["records"])
        records.update(root_records)
        for path in removed:
            del records[path]
        changes = {p: remote[p] for p in plan["added"] + plan["updated"]}
        changes.update(dict.fromkeys(removed))
        return changes, {"added": plan["added"], "updated": plan["updated"], "removed": removed}

    def sync(self, source=None):
        """Apply a validated snapshot using official or mirror merge rules."""
        source = source_root(default_catalog_source() if source is None else source)
        official = source == source_root(OFFICIAL_SOURCE)
        primary = source == source_root(default_catalog_source())
        self.state.mkdir(parents=True, exist_ok=True)
        # Serialize syncs without preventing offline readers from scanning while HTTP is in flight.
        with FileLock(self.state / "sync.lock", timeout=30):
            (remote, root_files, labels), transport = self._read_remote(
                source, partial(self._fetch_snapshot, primary=primary), cache_dir=self.state / "http"
            )
            with self._locked():
                prior_records = self._records()
                records = dict(prior_records)
                changes, result = self._sync_changes(remote, records, source=source, official=official)
                for path in remote:
                    record = records.get(path, {})
                    if not path.endswith("/index.json") or record.get("source") != source or record.get("hidden"):
                        continue
                    if path in labels:
                        record["catalog_labels"] = labels[path]
                    else:
                        record.pop("catalog_labels", None)
                if primary:
                    previous = {path: records.get(path, {}) for path in ROOT_FILES}
                    existing = {path: _digest(_read(self._path(path))) for path in ROOT_FILES}
                    plan = manage("catalog.root_files", {
                        "source": source, "records": previous, "current": existing,
                        "remote": {path: _digest(root_files.get(path)) for path in ROOT_FILES},
                    })
                    if EASYTIER_PATH in plan["write"]:
                        manage("network.public_config", {"config": json_object(root_files[EASYTIER_PATH])})
                    changes.update({path: root_files[path] for path in plan["write"]})
                    for path in ROOT_FILES:
                        if record := plan["records"].get(path):
                            records[path] = record
                        else:
                            records.pop(path, None)
                if changes or records != prior_records:
                    self._commit(changes, records)
                scan = self._scan(changed=set(result["added"] + result["updated"]))
            if transport is not None:
                result["transport"] = transport
            return (
                scan
                | result
                | {"source": source, "hidden": sorted(path for path, r in records.items() if r["hidden"])}
            )

    def _write_manual(self, descriptors, *, details=None):
        records = self._records()
        changes = {}
        for relative, payload in descriptors.items():
            _descriptor(relative, payload)
            previous = _read(self._path(relative))
            if previous != payload:
                changes[relative] = payload
        records = manage("catalog.manual", {
            "records": records, "descriptors": [{"path": p} | (details or {}).get(p, {}) for p in descriptors]
        })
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
            current = _descriptor(index, previous) if previous is not None else {}
            declared = manage("catalog.publication_index", {
                "dataset": scope.rsplit("/", 1)[0], "previous": current, "proposal": dataset_payload,
            })
            self._write_manual(
                {
                    index: _encode(declared),
                    package_path(scope, period): _encode(package_payload),
                }
            )

    def import_local(self, source, *, relative=None):
        """Install a directory/index snapshot or one descriptor as manual metadata."""
        incoming = Path(source).expanduser().resolve()
        with self._locked():
            descriptors, directory = self._manual_descriptors(incoming, relative)
            if len(descriptors) == 1 and (path := next(iter(descriptors))) in _EDITABLE_COMPONENTS:
                payload = descriptors[path]
                content = json_object(payload)
                if path == LABELS_PATH:
                    parse_catalog_labels(content)
                else:
                    manage("network.public_config", {"config": content})
                self._replace_root_component(path, payload)
                return self._scan(changed=()) | {"imported": [path]}
            labels = _fetch_labels(partial(read_source, directory)) if directory is not None else {}
            details, datasets = {}, []
            for path, payload in descriptors.items():
                info = _descriptor(path, payload)
                parent = dataset_path(info["scope"])
                if path == parent:
                    datasets.append(info)
                else:
                    details[path] = {"parent": parent, "parent_visible": parent in descriptors or self._path(parent).is_file()}
            translated = _catalog_labels(datasets, labels)
            for dataset in datasets:
                path = dataset["path"]
                details[path] = {"catalog_labels": translated.get(path, {}) if directory is not None else None}
            self._write_manual(descriptors, details=details)
            return self._scan(changed=descriptors) | {"imported": sorted(descriptors)}

    def _replace_root_component(self, path, payload, *, source=None):
        previous = self._records()
        records = manage("catalog.manual_root", {"path": path, "records": previous, "source": source})
        current = _read(self._path(path))
        self._commit({path: payload} if current != payload else {}, records if records != previous else None)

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
        component = relative if relative is not None else incoming.name
        if component in _EDITABLE_COMPONENTS:
            return {component: read_source(incoming.parent, incoming.name)}, None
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
