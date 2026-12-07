"""Synthetic filesystem catalog and mirror checks without production seeds."""

from contextlib import contextmanager
from datetime import date
from functools import partial
import hashlib
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
import json
import threading
from zipfile import ZipFile

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from fqdb.catalog import magnet
from fqdb.catalog.magnet import OFFICIAL_SOURCE, MagnetCatalog, dataset_path, package_path
from fqdb.catalog.remote import GITHUB_ARCHIVE_URL
from fqdb.config import Config
from fqdb.service.core import Owner
from fqdb.util import FQDBError

SCOPE = "cn/stock/base/1d"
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
    return body | stats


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


@contextmanager
def http_mirror(root):
    requests = []

    class Handler(SimpleHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def send_head(self):
            path = root / self.path.lstrip("/")
            self.etag = '"' + hashlib.sha256(path.read_bytes()).hexdigest() + '"' if path.is_file() else None
            current = self.headers.get("If-None-Match")
            requests.append((self.path, current))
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
        assert [path for path, _ in requests] == ["/index.json", "/" + DATASET, "/" + ANNUAL]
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


def serve_official_snapshot(monkeypatch, files, *, raw_unavailable):
    buffer = BytesIO()
    with ZipFile(buffer, "w") as archive:
        for path, payload in files.items():
            archive.writestr("FreeQuantDB-main/catalog/" + path, payload)
    raw_root = OFFICIAL_SOURCE.removesuffix("index.json")
    requests = []

    def handle(request):
        url = str(request.url)
        requests.append(url)
        if url.startswith(raw_root):
            if raw_unavailable:
                raise httpx.ConnectError("UNEXPECTED_EOF_WHILE_READING", request=request)
            return httpx.Response(200, content=files[url.removeprefix(raw_root)])
        assert url == GITHUB_ARCHIVE_URL
        return httpx.Response(200, content=buffer.getvalue())

    client = httpx.Client
    monkeypatch.setattr(magnet.httpx, "Client", lambda: client(transport=httpx.MockTransport(handle)))
    return requests


@pytest.mark.parametrize("raw_unavailable", [False, True])
def test_official_refresh_updates_matching_descriptions_and_preserves_local_packages(
    data_root, monkeypatch, raw_unavailable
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
    requests = serve_official_snapshot(monkeypatch, files, raw_unavailable=raw_unavailable)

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


def test_incomplete_official_archive_leaves_catalog_unchanged(data_root, monkeypatch):
    original = install_mirror(data_root / "mirror", {ANNUAL: description(DAY, "a")})
    catalog = MagnetCatalog(data_root / "client")
    catalog.sync(original)
    saved_records = catalog.sync_state.read_bytes()
    saved_package = (catalog.directory / ANNUAL).read_bytes()
    supplied = install_mirror(data_root / "official", {ANNUAL: description(DAY, "b")})
    files = {path: (supplied / path).read_bytes() for path in ("index.json", DATASET)}
    requests = serve_official_snapshot(monkeypatch, files, raw_unavailable=True)

    with pytest.raises(FQDBError):
        catalog.sync(OFFICIAL_SOURCE)

    assert requests == [OFFICIAL_SOURCE, GITHUB_ARCHIVE_URL]
    assert catalog.sync_state.read_bytes() == saved_records
    assert (catalog.directory / ANNUAL).read_bytes() == saved_package
    assert not catalog.journal.exists()


def test_failed_refresh_and_partial_disk_write_retain_last_success(data_root, monkeypatch):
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

    install_mirror(root, {ANNUAL: revised, MONTHLY: description("2026-01-05", "c")})
    real_set = magnet._set

    def fail_second_write(path, payload):
        if path.name == "202601.parquet.json" and payload is not None:
            raise OSError("synthetic interrupted write")
        real_set(path, payload)

    monkeypatch.setattr(magnet, "_set", fail_second_write)
    with pytest.raises(OSError, match="synthetic interrupted write"):
        catalog.sync(root)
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
    assert catalog.scan()["packages"][0]["coverage_status"] == "verified"
    write(catalog.directory, ANNUAL, local | {"magnet": "irrelevant", "rows": 3, "instruments": 3})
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
