"""Filesystem catalog discovery, local publication and transactional remote synchronization."""

import os
from pathlib import Path

from ..backend.spring import wait_native_job
from .magnet_manifest import (
    SCHEMA_VERSION,
    dataset_path,
    package_path,
    parse_dataset,
    parse_package,
    parse_root,
)
from .remote import github_archive_location, source_root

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


def default_catalog_source():
    return os.getenv("FQDB_DEFAULT_CATALOG_SOURCE", "").strip() or OFFICIAL_SOURCE


class MagnetCatalog:
    def __init__(self, root):
        self.root = Path(root).expanduser().resolve()
        self.directory = self.root / "catalog"
        self.state = self.root / ".state/catalog"
        self.sync_state = self.state / "sync.json"
        self.journal = self.state / "transaction.json"

    def scan(self, *, deep=False, path=None, scope=None, readonly=False, include_file_stat=False):
        result = self._read_catalog("catalog.scan_files", deep=deep, path=path, scope=scope,
                                    readonly=readonly, include_file_stat=include_file_stat)
        if include_file_stat:
            for package in result["packages"]:
                if "_file_stat" in package:
                    package["_file_stat"] = tuple(package["_file_stat"])
        return result

    def _read_catalog(self, operation, **arguments):
        return wait_native_job(operation, {
            "root": str(self.root), "primary": source_root(default_catalog_source()), **arguments,
        })["value"]

    def dataset_descriptor(self, scope):
        return self._read_catalog("catalog.read_index", scope=scope)

    def range_descriptors(self, scope, start=None, end=None):
        return tuple(self._read_catalog("catalog.read_range", scope=scope, start=start, end=end))

    def component_record(self, path):
        return self._read_catalog("catalog.component_record", path=path)

    def dataset_source(self, scope):
        return self._read_catalog("catalog.read_source", scope=scope)

    def dataset_descriptors(self):
        return self._read_catalog("catalog.read_indexes")

    def resolve_scope(self, dataset=None, frequency=None):
        return self._read_catalog("catalog.read_scope", dataset=dataset, frequency=frequency)

    def package_descriptor(self, path):
        return self._read_catalog("catalog.read_package", path=path)

    @staticmethod
    def _mirror_transport(source):
        archive = github_archive_location(source)
        return {"base": source, "archive": archive[0] if archive else None, "prefix": archive[1] if archive else None}

    def test_source(self, source):
        return wait_native_job("catalog.test_mirror", {
            "root": str(self.root), **self._mirror_transport(source_root(source)),
        })["value"]

    def sync(self, source=None):
        source = source_root(default_catalog_source() if source is None else source)
        primary = source_root(default_catalog_source())
        return wait_native_job("catalog.sync_mirror", {
            "root": str(self.root), "source": source, "default_source": primary, "primary": source == primary,
            "official": source == source_root(OFFICIAL_SOURCE), **self._mirror_transport(source),
        })["value"]

    def _write(self, operation, scope, **args):
        wait_native_job(operation, {"root": str(self.root), "scope": scope, **args})

    def write_dataset(self, scope, payload):
        self._write("catalog.write_index", scope, index=payload)

    def write_package(self, scope, period, payload):
        self._write("catalog.write_package", scope, period=period, package=payload)

    def write_publication(self, scope, dataset_payload, period, package_payload):
        self._write("catalog.write_publication", scope, index=dataset_payload, period=period, package=package_payload)

    def import_local(self, source, *, relative=None):
        return self._read_catalog("catalog.import_files", source=str(Path(source).expanduser().resolve()), relative=relative)
