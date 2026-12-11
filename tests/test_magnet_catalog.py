"""Synthetic filesystem catalog and mirror checks without production seeds."""

from contextlib import contextmanager
from base64 import b64encode
from datetime import date
from functools import partial
import hashlib
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
import json
import os
from pathlib import Path
import threading
from zipfile import ZipFile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.catalog import magnet
from fqdb.catalog import remote, verification
from fqdb.catalog.magnet import OFFICIAL_SOURCE, MagnetCatalog, dataset_path, package_path
from fqdb.config import Config
from fqdb.backend.services.core import Owner
from fqdb.util import FQDBError

SCOPE = "cn/stock/base/1d"
GITHUB_ARCHIVE_URL = "https://codeload.github.com/FactorMatrix/FreeQuantDB/zip/main"
ANNUAL = package_path(SCOPE, "2005")
MONTHLY = package_path(SCOPE, "202601")
DAILY = package_path(SCOPE, "20261117")
DATASET = dataset_path(SCOPE)
DAY = "2005-01-04"
DATASET_BODY = {
    "schema_version": 5,
    "name": "Synthetic stock bars",
    "fields": ["instrument", "trading_date", "close"],
    "instrument_column": "instrument",
    "time_column": "trading_date",
}


def description(day, identity=None, **stats):
    body = {
        "start_date": day,
        "end_date": day,
        "rows": 2,
        "instruments": 2,
        "trading_days": 1,
        "size_bytes": 400,
    }
    if identity:
        body["magnet"] = "magnet:?xt=urn:btih:" + identity * 40
    body.update(stats)
    if "daily_rows" not in body:
        last = body["end_date"]
        body["daily_rows"] = {day: body["rows"]} if last == day else {day: 1, last: body["rows"] - 1}
    return body


def write(root, relative, body):
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(body), encoding="utf-8")


def install_mirror(root, packages, dataset=DATASET_BODY):
    write(root, DATASET, dataset)
    for path, body in packages.items():
        write(root, path, body)
    write(root, "index.json", {"schema_version": 5, "datasets": [DATASET], "packages": list(packages)})
    return root


def test_readonly_discovery_lists_each_directory_once_and_preserves_errors(data_root, monkeypatch):
    catalog = MagnetCatalog(data_root)
    install_mirror(catalog.directory, {MONTHLY: description("2026-01-05", "b"), ANNUAL: description(DAY, "a")})
    (catalog.directory / DAILY).mkdir(parents=True)
    (catalog.directory / "bad/index.json").mkdir(parents=True)
    write(catalog.directory, package_path("cn/custom/orphan/1d", "2005"), {})
    expected = catalog.scan()
    assert [issue["path"] for issue in expected["issues"]] == ["bad/index.json", DAILY]
    directories = []
    scandir = magnet.os.scandir

    def counted(path):
        directories.append(Path(path))
        return scandir(path)

    monkeypatch.setattr(magnet.os, "scandir", counted)
    assert catalog.scan(readonly=True) == expected
    assert catalog.directory in directories
    assert len(directories) == len(set(directories))


def test_scope_can_finish_before_full_discovery_and_both_share_filesystem_reads(data_root, monkeypatch):
    catalog = MagnetCatalog(data_root)
    install_mirror(catalog.directory, {ANNUAL: description(DAY, "a")})
    full_started, resume = threading.Event(), threading.Event()
    directories, descriptors, full = [], [], []
    original_scandir, original_descriptor, original_input = magnet.os.scandir, magnet._descriptor, magnet.package_input

    def scandir(path):
        directories.append(Path(path))
        if path == catalog.directory:
            full_started.set()
            assert resume.wait(5)
        return original_scandir(path)

    def descriptor(path, *args, **kwargs):
        descriptors.append(path)
        return original_descriptor(path, *args, **kwargs)

    def package_input(path, *args, **kwargs):
        descriptors.append(path)
        return original_input(path, *args, **kwargs)

    monkeypatch.setattr(magnet, "package_input", package_input)
    monkeypatch.setattr(magnet.os, "scandir", scandir)
    monkeypatch.setattr(magnet, "_descriptor", descriptor)
    worker = threading.Thread(target=lambda: full.append(catalog.scan(readonly=True)))
    worker.start()
    try:
        assert full_started.wait(5)
        scoped = catalog.scan(readonly=True, scope=SCOPE)
    finally:
        resume.set()
        worker.join(5)
    assert full == [scoped]
    assert len(directories) == len(set(directories))
    assert descriptors.count(DATASET) == descriptors.count(ANNUAL) == 1
    assert catalog.scan(readonly=True, scope=SCOPE) == scoped
    assert directories.count(catalog.directory / SCOPE) == 2
    assert descriptors.count(DATASET) == descriptors.count(ANNUAL) == 2


def test_readonly_scan_overlaps_light_reads_and_checks_transaction_after_workers(data_root, monkeypatch):
    catalog = MagnetCatalog(data_root)
    paths = [package_path(SCOPE, f"202601{day:02}") for day in range(1, 13)]
    install_mirror(catalog.directory, {p: description(f"2026-01-{day:02}", "a") for day, p in enumerate(paths, 1)})
    expected = catalog.scan()
    inspect = magnet.inspect_package
    gate = threading.Barrier(2, timeout=5)
    previous = threading.get_ident()
    workers = set()
    lock = threading.Lock()

    def inspected(*args, **kwargs):
        with lock:
            workers.add(threading.get_ident())
        if args[3]["path"] in paths[-2:]:
            gate.wait()
        return inspect(*args, **kwargs)

    monkeypatch.setattr(magnet, "inspect_package", inspected)
    monkeypatch.setattr(magnet, "_SAMPLE_SECONDS", 0)
    assert catalog.scan(readonly=True) == expected
    assert 2 <= len(workers - {previous}) <= magnet._SCAN_WORKERS

    def changed(*args, **kwargs):
        if args[3]["path"] == paths[0]:
            catalog.write_dataset(SCOPE, DATASET_BODY | {"name": "New name"})
        return inspect(*args, **kwargs)

    monkeypatch.setattr(magnet, "inspect_package", changed)
    with pytest.raises(FQDBError, match="正在更新"):
        catalog.scan(readonly=True)

    def serial(*args, **kwargs):
        assert threading.get_ident() == previous
        return inspect(*args, **kwargs)

    monkeypatch.setattr(magnet, "inspect_package", serial)
    assert len(catalog.scan(deep=True, readonly=True)["packages"]) == len(paths)
    assert len(catalog.scan()["packages"]) == len(paths)


@contextmanager
def http_mirror(root, *, failures=()):
    requests = []

    class Handler(SimpleHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def send_head(self):
            path = root / self.path.lstrip("/")
            self.etag = '"' + hashlib.sha256(path.read_bytes()).hexdigest() + '"' if path.is_file() else None
            current = self.headers.get("If-None-Match")
            requests.append((self.path, current))
            if self.path in failures:
                self.send_error(failures[self.path])
                return None
            if self.etag and current == self.etag:
                self.send_response(304)
                self.end_headers()
                return None
            return super().send_head()

        def end_headers(self):
            if self.etag:
                self.send_header("ETag", self.etag)
            super().end_headers()

    server = ThreadingHTTPServer(("127.0.0.1", 0), partial(Handler, directory=str(root)))
    worker = threading.Thread(target=server.serve_forever)
    worker.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/index.json", requests
    finally:
        server.shutdown()
        server.server_close()
        worker.join()


def test_same_http_source_discovers_added_packages_and_offline_mirror(data_root):
    root = data_root / "synthetic-mirror"
    catalog = MagnetCatalog(data_root / "client")
    annual = {ANNUAL: description(DAY, "a")}
    install_mirror(root, annual)
    with http_mirror(root) as (address, requests):
        first = catalog.sync(address)
        assert set(first["added"]) == {DATASET, ANNUAL}
        assert [path for path, _ in requests] == ["/index.json", "/labels.json", "/" + DATASET, "/" + ANNUAL]
        assert all(etag is None for _, etag in requests)
        requests.clear()
        monthly = description("2026-01-05", "b")
        daily = description("2026-11-17", "c")
        install_mirror(root, annual | {MONTHLY: monthly, DAILY: daily})
        updated = catalog.sync(address)
        assert updated["added"] == [MONTHLY, DAILY]
        assert {path for path, etag in requests if etag} == {"/index.json", "/" + DATASET, "/" + ANNUAL}
        assert [row["period"] for row in updated["packages"]] == ["2005", "202601", "20261117"]
    with pytest.raises(FQDBError, match="Cannot read catalog object index.json"):
        catalog.sync(address)
    assert [row["period"] for row in catalog.scan()["packages"]] == ["2005", "202601", "20261117"]
    assert MagnetCatalog(data_root / "fresh-mirror-client").sync(root)["packages"][0]["info_hash"] == "a" * 40


def test_default_catalog_preserves_editable_root_files_and_applies_local_labels(data_root, monkeypatch):
    source = install_mirror(
        data_root / "SYNTHETIC-source", {ANNUAL: description(DAY, "a")},
        DATASET_BODY | {"labels": {"market": "旧索引名称", "frequency": "旧索引频率"}},
    )
    write(source, "labels.json", {"market": {"cn": "原始名称"}})
    write(source, "easytier.json", {"schema_version": 1, "bootstrap": ["tcp://relay.example:443"]})
    (source / "README.md").write_text("Synthetic catalog documentation.\n", encoding="utf-8")
    monkeypatch.setenv("FQDB_DEFAULT_CATALOG_SOURCE", str(source / "index.json"))
    catalog = MagnetCatalog(data_root / "reader")
    assert catalog.sync()["datasets"][0]["labels"] == {"market": "原始名称"}
    for name in ("index.json", "labels.json", "easytier.json", "README.md", DATASET, ANNUAL):
        assert (catalog.directory / name).read_bytes() == (source / name).read_bytes()

    write(source, "labels.json", {"market": {"cn": "新发布名称"}})
    assert catalog.sync()["datasets"][0]["labels"]["market"] == "新发布名称"
    assert (catalog.directory / "labels.json").read_bytes() == (source / "labels.json").read_bytes()

    write(catalog.directory, "labels.json", {"market": {"cn": "本地修改"}})
    write(catalog.directory, "easytier.json", {"schema_version": 1, "bootstrap": ["tcp://local.example:1234"]})
    assert catalog.scan(readonly=True)["datasets"][0]["labels"]["market"] == "本地修改"
    assert catalog.dataset_descriptor(SCOPE)["labels"]["market"] == "本地修改"
    from fqdb.easytier.public import read_public_config
    assert read_public_config(catalog.root / ".state")["bootstrap"] == ["tcp://local.example:1234"]

    write(source, "labels.json", {"market": {"cn": "更新后的远端名称"}})
    write(source, "easytier.json", {"schema_version": 1, "bootstrap": ["tcp://remote.example:1234"]})
    catalog.sync()
    assert json.loads((catalog.directory / "labels.json").read_bytes())["market"]["cn"] == "本地修改"
    assert read_public_config(catalog.root / ".state")["bootstrap"] == ["tcp://local.example:1234"]
    (source / "labels.json").unlink()
    assert catalog.sync()["datasets"][0]["labels"] == {"market": "本地修改"}


def test_default_catalog_retires_unmodified_labels_removed_by_source(data_root, monkeypatch):
    source = install_mirror(
        data_root / "source", {ANNUAL: description(DAY, "a")},
        DATASET_BODY | {"labels": {"market": "旧索引名称"}},
    )
    write(source, "labels.json", {"market": {"cn": "已发布的名称"}})
    monkeypatch.setenv("FQDB_DEFAULT_CATALOG_SOURCE", str(source))
    catalog = MagnetCatalog(data_root / "reader")
    assert catalog.sync()["datasets"][0]["labels"] == {"market": "已发布的名称"}

    (source / "labels.json").unlink()
    refreshed = catalog.sync()
    assert refreshed["updated"] == []
    assert not refreshed["datasets"][0].get("labels")
    assert not (catalog.directory / "labels.json").exists()
    assert (catalog.directory / DATASET).read_bytes() == (source / DATASET).read_bytes()


def test_explicit_root_components_stay_local_when_catalog_sources_sync(data_root, monkeypatch):
    from fqdb.easytier.public import read_public_config

    source = install_mirror(data_root / "source", {ANNUAL: description(DAY, "a")})
    mirror = install_mirror(data_root / "third-party", {MONTHLY: description("2026-01-05", "b")})
    initial = {"schema_version": 1, "bootstrap": ["tcp://initial.example:443"]}
    write(source, "easytier.json", initial)
    write(source, "labels.json", {"market": {"cn": "本地选定"}})
    write(mirror, "easytier.json", {"schema_version": 1, "bootstrap": ["tcp://mirror.example:443"]})
    write(mirror, "labels.json", {"market": {"cn": "第三方目录"}})
    monkeypatch.setenv("FQDB_DEFAULT_CATALOG_SOURCE", str(source))
    catalog = MagnetCatalog(data_root / "reader")
    catalog.sync()

    # The same bytes also establish an explicitly selected local configuration.
    assert catalog.import_local(source / "easytier.json")["imported"] == ["easytier.json"]
    assert catalog.import_local(source / "labels.json")["imported"] == ["labels.json"]
    (source / "easytier.json").write_text('{"schema_version": 1, "bootstrap": [], "bootstrap": []}')
    with pytest.raises(FQDBError, match="Duplicate JSON key"):
        catalog.import_local(source / "easytier.json")
    write(source, "labels.json", {"market": {"cn": "远端更新"}})
    catalog.sync()
    assert catalog.dataset_descriptor(SCOPE)["labels"]["market"] == "本地选定"
    (source / "labels.json").unlink()
    assert catalog.sync()["datasets"][0]["labels"] == {"market": "本地选定"}
    catalog.sync(mirror)
    assert catalog.package_descriptor(MONTHLY)["rows"] == 2
    assert read_public_config(catalog.root / ".state") == initial
    assert json.loads((catalog.directory / "labels.json").read_bytes()) == {"market": {"cn": "本地选定"}}
    assert catalog.dataset_descriptor(SCOPE)["labels"] == {"market": "本地选定"}

    write(mirror, DATASET, DATASET_BODY | {"name": "SYNTHETIC third-party stock bars"})
    catalog.sync(mirror)
    assert catalog.dataset_descriptor(SCOPE)["labels"]["market"] == "第三方目录"


def test_catalog_labels_follow_their_source_and_disappear_when_removed(data_root):
    first = install_mirror(data_root / "first", {ANNUAL: description(DAY, "a")},
                           DATASET_BODY | {"labels": {"asset": "发布者定义品类"}})
    write(first, "labels.json", {"market": {"cn": "甲市场", "unused": "未发布市场"},
                                "asset": {"stock": "根目录默认品类"}, "frequency": {"1d": "每日"}})
    second = data_root / "second"
    other = "cn/custom/sample/events"
    other_path = dataset_path(other)
    write(second, other_path, DATASET_BODY)
    write(second, "index.json", {"schema_version": 5, "datasets": [other_path], "packages": []})
    write(second, "labels.json", {"market": {"cn": "乙市场"}})

    catalog = MagnetCatalog(data_root / "reader")
    with http_mirror(first) as (address, requests):
        catalog.sync(address)
        result = catalog.sync(second)
        assert {row["scope"]: row["labels"] for row in result["datasets"]} == {
            SCOPE: {"market": "甲市场", "asset": "根目录默认品类", "frequency": "每日"},
            other: {"market": "乙市场"},
        }
        assert not (catalog.directory / "labels.json").exists()
        assert (catalog.directory / DATASET).read_bytes() == (first / DATASET).read_bytes()
        assert (catalog.directory / ANNUAL).read_bytes() == (first / ANNUAL).read_bytes()
        assert catalog.sync(address)["updated"] == []
        assert any(path == "/labels.json" and etag for path, etag in requests)

        write(first, "labels.json", {"market": {"cn": "甲新名称"}})
        assert catalog.sync(address)["updated"] == []
        assert catalog.range_descriptors(SCOPE)[0]["labels"] == {"market": "甲新名称"}
        (first / "labels.json").unlink()
        assert catalog.sync(address)["updated"] == []
        assert not catalog.dataset_descriptor(SCOPE).get("labels")
        assert catalog.dataset_descriptor(other)["labels"] == {"market": "乙市场"}
        assert (catalog.directory / DATASET).read_bytes() == (first / DATASET).read_bytes()


@pytest.mark.parametrize("root_index", [False, True])
def test_local_directory_import_uses_its_root_labels(data_root, root_index):
    mirror = install_mirror(
        data_root / "checkout" / "catalog", {ANNUAL: description(DAY, "a")},
        DATASET_BODY | {"labels": {"data_type": "旧索引品类"}},
    )
    write(mirror, "labels.json", {"data_type": {"base": "基础记录"}})
    if not root_index:
        (mirror / "index.json").unlink()
    catalog = MagnetCatalog(data_root / "reader")
    incoming = mirror / "index.json" if root_index else mirror.parent
    imported = catalog.import_local(incoming)
    assert imported["imported"] == sorted([DATASET, ANNUAL])
    assert catalog.dataset_descriptor(SCOPE)["labels"] == {"data_type": "基础记录"}
    assert not (catalog.directory / "labels.json").exists()
    assert (catalog.directory / DATASET).read_bytes() == (mirror / DATASET).read_bytes()

    write(catalog.directory, "labels.json", {"data_type": {"base": "本地品类"}})
    assert catalog.dataset_descriptor(SCOPE)["labels"] == {"data_type": "基础记录"}
    (mirror / "labels.json").unlink()
    catalog.import_local(incoming)
    assert not catalog.dataset_descriptor(SCOPE).get("labels")
    catalog.import_local(mirror / DATASET)
    assert catalog.dataset_descriptor(SCOPE)["labels"] == {"data_type": "本地品类"}


@pytest.mark.parametrize("invalid", [
    b"{", b'{"market":{"cn":" "}}', b'{"asset":{"bad/code":"label"}}', b'{"market":{"cn":"A","cn":"B"}}',
])
def test_invalid_catalog_labels_reject_the_snapshot(data_root, invalid):
    root = install_mirror(data_root / "mirror", {ANNUAL: description(DAY, "a")})
    catalog = MagnetCatalog(data_root / "reader")
    catalog.sync(root)
    (root / "labels.json").write_bytes(invalid)
    original = catalog.sync_state.read_bytes()
    for refresh in (catalog.sync, catalog.import_local):
        with pytest.raises(FQDBError, match="labels.json"):
            refresh(root)
    assert catalog.sync_state.read_bytes() == original
    assert "labels" not in catalog.dataset_descriptor(SCOPE)


def test_catalog_labels_http_failure_preserves_previous_snapshot(data_root):
    mirror = install_mirror(data_root / "mirror", {ANNUAL: description(DAY, "a")})
    catalog = MagnetCatalog(data_root / "reader")
    catalog.sync(mirror)
    saved = catalog.sync_state.read_bytes()

    with http_mirror(mirror, failures={"/labels.json": 503}) as (address, _):
        with pytest.raises(FQDBError, match=r"labels\.json.*503"):
            catalog.sync(address)
    assert catalog.sync_state.read_bytes() == saved


def test_source_settings_and_testing_do_not_sync_catalog(data_root):
    first = install_mirror(data_root / "first", {ANNUAL: description(DAY, "a")})
    missing = str(data_root / "not-created")
    owner = Owner(Config(data_root / "reader"))
    try:
        with http_mirror(first) as (address, requests):
            assert owner.dispatch("catalog_source_save", {"source": address})["sources"] == [
                OFFICIAL_SOURCE, address,
            ]
            assert owner.dispatch("catalog_source_save", {"source": missing})["sources"] == [
                OFFICIAL_SOURCE, address, missing,
            ]
            assert requests == []
            assert owner.dispatch("catalog_source_test", {"source": address}) == {"datasets": 1, "packages": 1}
            assert requests == [("/index.json", None)]
            assert not owner.catalogs.catalog.state.exists()
            with pytest.raises(FQDBError, match="Cannot read catalog object index.json"):
                owner.dispatch("catalog_source_test", {"source": missing})

            result = owner.dispatch("catalog_refresh", {"source": address})
            assert set(result["added"]) == {DATASET, ANNUAL}
            assert owner.config.read()["sources"] == [OFFICIAL_SOURCE, address, missing]
            assert owner.store.tasks() == []
            edited = str(data_root / "edited")
            assert owner.dispatch("catalog_source_save", {"source": edited, "previous": missing})["sources"] == [
                OFFICIAL_SOURCE, address, edited,
            ]
            assert owner.dispatch("catalog_source_save", {"source": address, "make_default": True})["sources"] == [
                address, OFFICIAL_SOURCE, edited,
            ]
    finally:
        owner.close()


def test_mirror_refresh_keeps_packages_owned_by_other_sources(data_root):
    first = install_mirror(data_root / "first", {ANNUAL: description(DAY, "a")})
    second = install_mirror(data_root / "second", {MONTHLY: description("2026-01-05", "b")})
    catalog = MagnetCatalog(data_root / "reader")
    catalog.sync(first)
    result = catalog.sync(second)
    assert not result["removed"]
    assert {package["path"] for package in result["packages"]} == {ANNUAL, MONTHLY}

    write(first, "index.json", {"schema_version": 5, "datasets": [], "packages": []})
    removed = catalog.sync(first)
    assert removed["removed"] == [ANNUAL]
    assert [row["path"] for row in removed["packages"]] == [MONTHLY]
    assert [row["path"] for row in removed["datasets"]] == [DATASET]


def test_legacy_paths_keep_unknown_ownership_until_observed(data_root):
    first = install_mirror(data_root / "first", {ANNUAL: description(DAY, "a")})
    second = install_mirror(data_root / "second", {MONTHLY: description("2026-01-05", "b")})
    catalog = MagnetCatalog(data_root / "reader")
    catalog.sync(first)
    records = json.loads(catalog.sync_state.read_bytes())
    for record in records["files"].values():
        del record["source"]
    catalog.sync_state.write_text(json.dumps(records))

    assert catalog.sync(second)["removed"] == []
    catalog.sync(first)
    install_mirror(first, {})
    retired = catalog.sync(first)
    assert retired["removed"] == [ANNUAL]
    assert [row["path"] for row in retired["packages"]] == [MONTHLY]


def test_manually_edited_and_deleted_objects_survive_mirror_updates(data_root):
    root = data_root / "synthetic-mirror"
    catalog = MagnetCatalog(data_root / "client")
    annual = {ANNUAL: description(DAY, "a")}
    monthly = {MONTHLY: description("2026-01-05", "b")}
    install_mirror(root, annual | monthly)
    catalog.sync(root)
    local_dataset = DATASET_BODY | {"name": "My manual description"}
    write(catalog.directory, DATASET, local_dataset)
    (catalog.directory / ANNUAL).unlink()
    data = catalog.root / "data" / MONTHLY.removesuffix(".json")
    data.parent.mkdir(parents=True)
    data.write_bytes(b"synthetic bytes preserved when official descriptor is retired")

    corrected = {ANNUAL: description(DAY, "d")}
    install_mirror(root, corrected)
    updated = catalog.sync(root)
    assert updated["datasets"][0]["name"] == local_dataset["name"]
    assert updated["hidden"] == [ANNUAL] and updated["removed"] == [MONTHLY]
    assert not updated["packages"] and data.exists()
    write(catalog.directory, ANNUAL, description(DAY, "a"))
    assert catalog.scan()["packages"][0]["info_hash"] == "a" * 40
    assert catalog.sync(root)["packages"][0]["info_hash"] == "d" * 40

    (catalog.directory / DATASET).unlink()
    install_mirror(root, corrected | monthly)
    hidden = catalog.sync(root)
    assert hidden["hidden"] == [DATASET] and not hidden["packages"] and not hidden["datasets"]
    assert not (catalog.directory / MONTHLY).exists()
    write(catalog.directory, DATASET, local_dataset)
    assert catalog.sync(root)["packages"][1]["period"] == "202601"


@pytest.fixture
def serve_github_snapshot(request):
    def serve(monkeypatch, files, *, raw_unavailable, source=OFFICIAL_SOURCE,
              archive_url=GITHUB_ARCHIVE_URL, prefix="FreeQuantDB-main/catalog/"):
        buffer = BytesIO()
        with ZipFile(buffer, "w") as archive:
            for path, payload in files.items():
                archive.writestr(prefix + path, payload)
        raw_root = source.removesuffix("index.json")
        requests = []

        class Handler(SimpleHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_GET(self):
                if self.path == "/archive":
                    payload = buffer.getvalue()
                elif self.path.startswith("/raw/"):
                    if raw_unavailable:
                        # Simulate a lost HTTP transport, rather than a 404/503.
                        self.close_connection = True
                        return
                    payload = files.get(self.path.removeprefix("/raw/"))
                else:
                    payload = None
                self.send_response(404 if payload is None else 200)
                payload = payload or b""
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = threading.Thread(target=server.serve_forever)
        worker.start()

        def close():
            server.shutdown()
            server.server_close()
            worker.join()

        request.addfinalizer(close)
        address = f"http://127.0.0.1:{server.server_port}"

        def read(root, relative, **options):
            assert root == raw_root.rstrip("/")
            requests.append(raw_root + relative)
            return remote.read_source(address + "/raw", relative, **options)

        def archive(url, actual_prefix):
            assert url == archive_url and actual_prefix == prefix
            requests.append(url)
            return remote.github_archive_reader(address + "/archive", actual_prefix)

        def read_many(root, relatives, **options):
            assert root == raw_root.rstrip("/")
            requests.extend(raw_root + relative for relative in relatives)
            return remote.read_sources(address + "/raw", relatives, **options)

        monkeypatch.setattr(magnet, "read_source", read)
        monkeypatch.setattr(magnet, "read_sources", read_many)
        monkeypatch.setattr(magnet, "github_archive_reader", archive)
        return requests

    return serve


@pytest.mark.parametrize("raw_unavailable", [False, True])
def test_official_refresh_updates_matching_descriptions_and_preserves_local_packages(
    data_root, monkeypatch, raw_unavailable, serve_github_snapshot
):
    annual = description(DAY, "a")
    monthly = description("2026-01-05", "b")
    daily = description("2026-11-17", "c")
    mirror = install_mirror(data_root / "mirror", {ANNUAL: annual, MONTHLY: monthly, DAILY: daily})
    catalog = MagnetCatalog(data_root / "client")
    catalog.sync(mirror)
    write(catalog.directory, ANNUAL, annual | {"rows": 3})
    write(catalog.directory, DATASET, DATASET_BODY | {"name": "Manual override"})
    (catalog.directory / DAILY).unlink()
    parquet = catalog.root / "data" / ANNUAL.removesuffix(".json")
    parquet.parent.mkdir(parents=True)
    parquet.write_bytes(b"offline fixture; refresh must leave data untouched")
    source = install_mirror(data_root / "official", {ANNUAL: annual, DAILY: daily})
    files = {path: (source / path).read_bytes() for path in ("index.json", DATASET, ANNUAL, DAILY)}
    requests = serve_github_snapshot(monkeypatch, files, raw_unavailable=raw_unavailable)

    stamp = parquet.stat().st_mtime_ns
    result = catalog.sync(OFFICIAL_SOURCE)

    assert set(result["updated"]) == {DATASET, ANNUAL}
    assert result["removed"] == [] and result["hidden"] == [DAILY]
    assert (catalog.directory / ANNUAL).read_bytes() == files[ANNUAL]
    assert (catalog.directory / DATASET).read_bytes() == files[DATASET]
    assert (catalog.directory / MONTHLY).read_bytes() == (mirror / MONTHLY).read_bytes()
    assert parquet.read_bytes() == b"offline fixture; refresh must leave data untouched"
    assert parquet.stat().st_mtime_ns == stamp
    assert result.get("transport") == ("github_archive" if raw_unavailable else None)
    assert (GITHUB_ARCHIVE_URL in requests) == raw_unavailable
    assert catalog.sync(OFFICIAL_SOURCE)["updated"] == []


def test_official_refresh_retires_unchanged_descriptors_outside_provided_range(data_root, monkeypatch, serve_github_snapshot):
    old = package_path(SCOPE, "2004")
    edited = package_path(SCOPE, "2003")
    manual = package_path(SCOPE, "2002")
    still_in_range = package_path(SCOPE, "2006")
    first = {
        old: description("2004-01-02", "a"),
        edited: description("2003-01-02", "b"),
        ANNUAL: description(DAY, "c"),
        still_in_range: description("2006-01-04", "d"),
    }
    catalog = MagnetCatalog(data_root / "client")
    mirror = install_mirror(data_root / "official", first)
    with monkeypatch.context() as patch:
        serve_github_snapshot(
            patch, {path: (mirror / path).read_bytes() for path in ("index.json", DATASET, *first)},
            raw_unavailable=False,
        )
        catalog.sync(OFFICIAL_SOURCE)

    catalog.write_package(SCOPE, "2002", description("2002-01-04", "e"))
    changed = first[edited] | {"size_bytes": 401}
    write(catalog.directory, edited, changed)
    parquet = catalog.root / "data" / old.removesuffix(".json")
    parquet.parent.mkdir(parents=True)
    parquet.write_bytes(b"synthetic downloaded payload")
    bounds = {"start_date": "2005-01-01", "end_date": "2006-12-31"}
    install_mirror(mirror, {ANNUAL: first[ANNUAL]}, DATASET_BODY | {"provided_range": bounds})
    serve_github_snapshot(
        monkeypatch, {path: (mirror / path).read_bytes() for path in ("index.json", DATASET, ANNUAL)},
        raw_unavailable=False,
    )

    result = catalog.sync(OFFICIAL_SOURCE)
    assert result["removed"] == [old]
    assert result["datasets"][0]["provided_range"] == bounds
    assert {package["path"] for package in result["packages"]} == {edited, manual, ANNUAL, still_in_range}
    assert json.loads((catalog.directory / edited).read_bytes()) == changed
    assert parquet.read_bytes() == b"synthetic downloaded payload"
    assert catalog.sync(OFFICIAL_SOURCE)["removed"] == []


@pytest.mark.parametrize("raw_unavailable", [False, True])
def test_github_catalog_labels_are_available_with_both_transports(data_root, monkeypatch, raw_unavailable, serve_github_snapshot):
    mirror = install_mirror(data_root / "mirror", {ANNUAL: description(DAY, "a")})
    write(mirror, "labels.json", {"market": {"cn": "中文市场"}})
    files = {path: (mirror / path).read_bytes() for path in ("index.json", "labels.json", DATASET, ANNUAL)}
    serve_github_snapshot(monkeypatch, files, raw_unavailable=raw_unavailable)
    result = MagnetCatalog(data_root / "reader").sync(OFFICIAL_SOURCE)
    assert result["datasets"][0]["labels"] == {"market": "中文市场"}
    assert result["packages"][0]["info_hash"] == "a" * 40


def test_incomplete_official_archive_leaves_catalog_unchanged(data_root, monkeypatch, serve_github_snapshot):
    original = install_mirror(data_root / "mirror", {ANNUAL: description(DAY, "a")})
    catalog = MagnetCatalog(data_root / "client")
    catalog.sync(original)
    saved_records = catalog.sync_state.read_bytes()
    saved_package = (catalog.directory / ANNUAL).read_bytes()
    supplied = install_mirror(data_root / "official", {ANNUAL: description(DAY, "b")})
    files = {path: (supplied / path).read_bytes() for path in ("index.json", DATASET)}
    requests = serve_github_snapshot(monkeypatch, files, raw_unavailable=True)

    with pytest.raises(FQDBError):
        catalog.sync(OFFICIAL_SOURCE)

    assert requests == [OFFICIAL_SOURCE, GITHUB_ARCHIVE_URL]
    assert catalog.sync_state.read_bytes() == saved_records
    assert (catalog.directory / ANNUAL).read_bytes() == saved_package
    assert not catalog.journal.exists()


def test_configured_github_default_can_use_archive_and_keeps_mirror_merge_rules(data_root, monkeypatch, serve_github_snapshot):
    source = "https://raw.githubusercontent.com/another-publisher/open-data/stable/feeds/market/index.json"
    archive_url = "https://codeload.github.com/another-publisher/open-data/zip/stable"
    mirror = install_mirror(data_root / "mirror", {ANNUAL: description(DAY, "a")})
    files = {path: (mirror / path).read_bytes() for path in ("index.json", DATASET, ANNUAL)}
    requests = serve_github_snapshot(
        monkeypatch, files, raw_unavailable=True, source=source, archive_url=archive_url,
        prefix="open-data-stable/feeds/market/",
    )
    monkeypatch.setenv("FQDB_DEFAULT_CATALOG_SOURCE", " " + source + " ")
    catalog = MagnetCatalog(data_root / "client")
    local = DATASET_BODY | {"name": "Local display name"}
    catalog.write_dataset(SCOPE, local)

    assert catalog.test_source(source) == {"datasets": 1, "packages": 1, "transport": "github_archive"}
    result = catalog.sync()

    assert result["transport"] == "github_archive"
    assert result["added"] == [ANNUAL]
    assert json.loads((catalog.directory / DATASET).read_bytes()) == local
    assert requests == [source, archive_url, source, archive_url]


def test_failed_refresh_and_interrupted_commit_retain_last_success(data_root):
    root = data_root / "synthetic-mirror"
    catalog = MagnetCatalog(data_root / "client")
    annual = description(DAY, "a")
    install_mirror(root, {ANNUAL: annual})
    catalog.sync(root)
    original_state = catalog.sync_state.read_bytes()
    revised = description(DAY, "b")
    install_mirror(root, {ANNUAL: revised, MONTHLY: description("2026-01-05", magnet="invalid")})
    with pytest.raises(FQDBError, match="202601.parquet.json: Invalid package magnet"):
        catalog.sync(root)
    assert catalog.sync_state.read_bytes() == original_state
    assert catalog.scan()["packages"][0]["info_hash"] == "a" * 40

    original = (catalog.directory / ANNUAL).read_bytes()
    catalog.journal.write_text(json.dumps({
        "files": {ANNUAL: b64encode(original).decode(), MONTHLY: None},
        "restore_sync": True, "sync": b64encode(original_state).decode(),
    }))
    write(catalog.directory, ANNUAL, revised)
    write(catalog.directory, MONTHLY, description("2026-01-05", "c"))
    catalog.sync_state.write_text('{"files": {}}')
    assert catalog.scan()["packages"][0]["info_hash"] == "a" * 40
    assert not catalog.journal.exists() and not (catalog.directory / MONTHLY).exists()
    assert catalog.sync_state.read_bytes() == original_state
    assert catalog.scan()["packages"][0]["info_hash"] == "a" * 40


def test_manual_import_inspects_actual_parquet_and_reports_specific_defects(data_root):
    root = data_root / "synthetic-manual-input"
    catalog = MagnetCatalog(data_root / "client")
    data = catalog.root / "data" / ANNUAL.removesuffix(".json")
    data.parent.mkdir(parents=True)
    pq.write_table(
        pa.table(
            {
                "instrument": ["synthetic-a", "synthetic-b"],
                "trading_date": [date.fromisoformat(DAY)] * 2,
                "close": [1.0, 2.0],
            }
        ),
        data,
    )
    local = description(DAY, size_bytes=data.stat().st_size)
    write(root, DATASET, DATASET_BODY)
    write(root, ANNUAL, local)
    scanned = catalog.import_local(root / ANNUAL)
    assert set(scanned["imported"]) == {ANNUAL, DATASET}
    package = scanned["packages"][0]
    assert package["local_status"] == "available" and package["magnet_status"] == "missing"
    assert package["coverage_status"] == "verified" and package["observed"] == package["expected"]
    assert catalog.scan(readonly=True)["packages"][0] == package
    assert "_file_stat" not in package
    stat = data.stat()
    assert catalog.scan(readonly=True, include_file_stat=True)["packages"][0] == package | {
        "_file_stat": (stat.st_size, stat.st_mtime_ns),
    }
    write(catalog.directory, ANNUAL, local | {
        "magnet": "irrelevant", "rows": 3, "instruments": 3, "daily_rows": {DAY: 3},
    })
    write(catalog.directory, DATASET, DATASET_BODY | {"fields": ["instrument", "trading_date", "other"]})
    wrong = catalog.scan(deep=True, path=ANNUAL)["packages"][0]
    assert wrong["magnet_status"] == "invalid" and wrong["coverage_status"] == "mismatch"
    assert wrong["local_status"] == "invalid"
    assert {issue["code"] for issue in wrong["issues"]} == {"magnet", "rows", "fields", "instruments"}
    data.write_bytes(b"invalid parquet")
    corrupt = catalog.scan()["packages"][0]
    assert (
        corrupt["observed"]["size_bytes"] == len(b"invalid parquet") and corrupt["local_status"] == "invalid"
    )
    data.unlink()
    assert catalog.scan()["packages"][0]["local_status"] == "missing"


@pytest.mark.parametrize("change, expected", [("staging_unlink", "available"), ("damage", "invalid"), ("unstable", "invalid")])
def test_readonly_inspection_rechecks_file_that_changed_during_read(data_root, monkeypatch, change, expected):
    catalog = MagnetCatalog(data_root)
    path = data_root / "data" / ANNUAL.removesuffix(".json")
    path.parent.mkdir(parents=True)
    pq.write_table(pa.table({
        "instrument": ["a", "b"], "trading_date": [date.fromisoformat(DAY)] * 2, "close": [1.0, 2.0],
    }), path)
    staging = data_root / "staging-copy"
    os.link(path, staging)
    install_mirror(catalog.directory, {ANNUAL: description(DAY, "a", size_bytes=path.stat().st_size)})
    reader = verification.wait_native_job
    reads = []

    def file_during_handoff(operation, args):
        assert operation == "parquet.evidence"
        reads.append(Path(args["path"]))
        observed = reader(operation, args)
        if change == "unstable":
            stat = path.stat()
            os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000_000))
        elif len(reads) == 1 and change == "damage":
            path.write_bytes(b"invalid replacement")
        elif len(reads) == 1:
            before = path.stat()
            staging.unlink()
            if before.st_ctime_ns == path.stat().st_ctime_ns:
                pytest.skip("This filesystem does not change ctime on hard-link removal")
        return observed

    monkeypatch.setattr(verification, "wait_native_job", file_during_handoff)
    result = catalog.scan(readonly=True, include_file_stat=True)["packages"][0]
    assert reads == [path, path]
    assert result["local_status"] == expected
    if expected == "available":
        assert not result["issues"] and result["_file_stat"] == (path.stat().st_size, path.stat().st_mtime_ns)
    else:
        assert result["issues"][0]["code"] == "parquet"
        assert "_file_stat" not in result


def test_manifest_rejects_unsafe_paths_and_supports_other_markets(data_root):
    root = data_root / "synthetic-mirror"
    catalog = MagnetCatalog(data_root / "client")
    package = description(DAY, "a")
    install_mirror(root, {ANNUAL: package})
    with pytest.raises(FQDBError, match="Noncanonical"):
        catalog.sync(install_mirror(root, {"cn/stock/base/1d/2004/2005.parquet.json": package}))
    assert not catalog.scan()["datasets"]
    explicit = "us/etf/base/1d"
    catalog.write_publication(explicit, DATASET_BODY, "2005", package)
    assert catalog.scan()["packages"][0]["market"] == "us"


@pytest.mark.parametrize("labels", [None, ["market"], {"unexpected": "label"}, {"market": " "}, {"asset": 2}])
def test_dataset_descriptor_rejects_invalid_labels(data_root, labels):
    catalog = MagnetCatalog(data_root)
    with pytest.raises(FQDBError, match="Dataset labels"):
        catalog.write_dataset(SCOPE, DATASET_BODY | {"labels": labels})


def test_publication_preserves_description_and_uses_root_labels(data_root):
    catalog = MagnetCatalog(data_root)
    labels = {"market": "本地市场", "frequency": "每日记录"}
    write(catalog.directory, "labels.json", {"market": {"cn": labels["market"]}, "frequency": {"1d": labels["frequency"]}})
    catalog.write_dataset(SCOPE, DATASET_BODY | {"name": "示例报价", "labels": {"market": "旧市场名称"}})
    publication = {key: value for key, value in DATASET_BODY.items() if key != "name"}
    catalog.write_publication(SCOPE, publication, "2005", description(DAY, "a"))
    descriptor = catalog.dataset_descriptor(SCOPE)
    assert descriptor["name"] == "示例报价" and descriptor["labels"] == labels
    assert "labels" not in json.loads((catalog.directory / DATASET).read_bytes())
