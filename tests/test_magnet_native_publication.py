import base64
from dataclasses import replace
import json
from pathlib import Path
import time
from types import SimpleNamespace
from urllib.parse import quote

import libtorrent as lt
import pytest

from fqdb.bt.java_engine import JavaEngine as Engine
from fqdb.bt.torrents import create_metadata, magnet_hash, make_magnet, torrent_cache_path
from bt_peer_fixtures import metadata_torrent, parse_magnet
from fqdb.catalog.magnet import MagnetCatalog, dataset_path, package_path
from fqdb.catalog.models import Entry
from fqdb.config import Config
from fqdb.demo import market_frame, market_schema
from fqdb.layout import runtime_path
from fqdb.publish.catalog import export_public_catalog
from fqdb.publish.paths import immutable_file
from fqdb.publish.publisher import Publisher, import_native_publication
from fqdb.backend.repositories.metadata import Store
from fqdb.util import FQDBError


def _producer(root):
    config = Config(root).ensure()
    store = Store(config.root)
    days = ["2026-11-13"]
    schema = market_schema(days=days)
    store.register(schema)
    return store, schema, days


def test_native_publication_keeps_catalog_json_and_private_swarm_history(data_root):
    store, schema, days = _producer(data_root)
    publisher = Publisher(store)
    old = Entry(**publisher.publish(f"{schema.id}/1d", market_frame(days=days))["entries"][0])
    current = Entry(**publisher.publish(f"{schema.id}/1d", market_frame(days=days, correction=1))["entries"][0])
    scope = f"{schema.id}/1d"
    package = package_path(scope, current.period)
    index = dataset_path(scope)
    assert not (data_root / "torrents").exists()
    assert not list(data_root.rglob("*.torrent"))
    assert torrent_cache_path(data_root, old).suffix == ".btmeta"
    assert torrent_cache_path(data_root, old).is_relative_to(data_root / ".state")
    assert torrent_cache_path(data_root, old).is_file()
    assert immutable_file(data_root, old).read_bytes() != (data_root / current.file).read_bytes()

    local = MagnetCatalog(data_root).scan()
    assert not local["issues"]
    assert [item["path"] for item in local["packages"]] == [package]
    assert local["packages"][0]["info_hash"] == current.info_hash
    assert local["packages"][0]["rows"] == current.rows
    assert local["packages"][0]["file"] == current.file

    destination = data_root / "synthetic-mirror"
    export_public_catalog(store, destination)
    assert json.loads((destination / "index.json").read_text()) == {
        "schema_version": 6,
        "datasets": [index],
        "packages": [package],
    }
    assert json.loads((destination / package).read_text()) == json.loads(
        (data_root / "catalog" / package).read_text()
    )


@pytest.mark.parametrize(("private", "explicit"), [(False, True), (False, False), (True, False)])
def test_explicit_native_import_preserves_original_hash_and_tracker_policy(data_root, private, explicit):
    original, schema, days = _producer(data_root / "synthetic-origin")
    entry = Entry(**Publisher(original).publish(f"{schema.id}/1d", market_frame(days=days))["entries"][0])
    source = immutable_file(original.root, entry)
    payload = lt.bdecode(torrent_cache_path(original.root, entry).read_bytes())
    tracker = "https://tracker.example/announce"
    if explicit:
        payload[b"announce"] = tracker.encode()
    if private:
        payload[b"info"][b"private"] = 1
    legacy = lt.bencode(payload)
    identity = str(lt.torrent_info(legacy).info_hashes().v1)
    entry = replace(entry, info_hash=identity, magnet=f"magnet:?xt=urn:btih:{identity}")

    receiver, _, _ = _producer(data_root / "synthetic-converted")
    converted = Entry(**import_native_publication(receiver, entry, source, legacy))
    visible = receiver.root / converted.file
    assert visible.name == Path(entry.file).name
    assert source.read_bytes() == visible.read_bytes()
    assert not source.samefile(visible)
    assert magnet_hash(converted.magnet) == entry.info_hash
    expected = [tracker] if explicit and not private else []
    assert parse_magnet(converted.magnet).trackers == expected
    assert torrent_cache_path(receiver.root, converted).read_bytes() == legacy
    assert not list(receiver.root.rglob("*.torrent"))


def test_native_metadata_writer_preserves_original_binary_info_section():
    raw = (
        b"d6:pieces20:"
        + bytes(range(0x80, 0x94))
        + b"4:name12:2004.parquet12:piece lengthi16384e6:lengthi1ee"
    )
    original = lt.torrent_info(b"d4:info" + raw + b"e")
    first = "http://127.0.0.1:9001/announce"
    second = "http://127.0.0.1:9002/announce"
    encoded = metadata_torrent(original, [{"url": second, "tier": 1}, {"url": first, "tier": 0}])
    restored = lt.torrent_info(encoded)
    assert bytes(restored.info_section()) == raw
    assert restored.info_hashes().v1 == original.info_hashes().v1
    assert [(tracker.url, tracker.tier) for tracker in restored.trackers()] == [(first, 0), (second, 1)]


def test_native_magnets_keep_unambiguous_v1_identity_and_tracker_options():
    identity = "ab" * 20
    tracker = "http://127.0.0.1:9001/announce"
    entry = SimpleNamespace(info_hash=identity, file="data/2004.parquet")
    bare = lt.parse_magnet_uri(make_magnet(entry))
    assert str(bare.info_hashes.v1) == identity and bare.name == "2004.parquet"
    assert not bare.trackers
    generated = lt.parse_magnet_uri(make_magnet(entry, [tracker, tracker]))
    assert str(generated.info_hashes.v1) == identity
    assert generated.name == "2004.parquet" and generated.trackers == [tracker]

    base32 = base64.b32encode(bytes.fromhex(identity)).decode("ascii")
    prefix = f"MAGNET:?xt={quote('urn:btih:' + identity)}&tr={quote(tracker)}"
    accepted = parse_magnet(f"{prefix}&xt.1=URN:BTIH:{base32}")
    assert str(accepted.info_hashes.v1) == identity and accepted.trackers == [tracker]
    with pytest.raises(FQDBError, match="unambiguous"):
        parse_magnet(f"{prefix}&XT.2=urn:btih:{'cd' * 20}")
    with pytest.raises(FQDBError, match="v1"):
        parse_magnet(f"{prefix}&xt=urn:btmh:1220{'ab' * 32}")
    with pytest.raises(FQDBError, match="v1"):
        parse_magnet(f"magnet:?xt=urn:btih:{'z' * 40}")


def test_catalog_transport_accepts_new_market_scope_without_producer_schema(data_root):
    producer, schema, days = _producer(data_root / "synthetic-origin")
    original = Entry.from_dict(Publisher(producer).publish(f"{schema.id}/1d", market_frame(days=days))["entries"][0])
    receiver = Store(Config(data_root / "synthetic-generic-transport").ensure().root)
    descriptor = Entry.from_magnet("synthetic-market/fx/quote/5m", original.period, original.magnet)
    assert descriptor.file == "data/synthetic-market/fx/quote/5m/2026/11/20261113.parquet"
    assert descriptor.timezone is None
    custom = Entry.from_magnet("cn/fx/quote/5m", original.period, original.magnet)
    assert custom.timezone is None

    from fqdb.service.client import Client
    from gateway_helpers import loopback_config
    from magnet_helpers import mirror

    # Publish the same magnet under a previously unknown dataset. The receiver
    # has no production schema and must verify the original bytes via BT.
    catalog = mirror(producer.root)
    old, new = schema.id + "/1d", "synthetic-market/fx/quote/5m"
    (catalog / new).parent.mkdir(parents=True)
    (catalog / old).rename(catalog / new)
    for path in (catalog / "index.json", catalog / new / "index.json"):
        path.write_text(path.read_text().replace(old, new))
    source = Client(loopback_config(producer.root))
    client = Client(loopback_config(receiver.root))
    try:
        port = source.call("provider_start")["listen_port"]
        client.call("peers_add", {"ip": "127.0.0.1", "port": port})
        client.call("catalog_refresh", {"source": str(catalog)})
        job = client.call("download_package", {"catalog_path": package_path(new, descriptor.period)})
        assert job["task_ids"] == [original.info_hash]
        assert client.wait(job, timeout=35)["status"] == "complete"
        activated = receiver.active()[0][0]
        assert activated.info_hash == original.info_hash and activated.file == descriptor.file
        assert (receiver.root / activated.file).read_bytes() == immutable_file(producer.root, original).read_bytes()
    finally:
        client.call("shutdown")
        source.call("shutdown")


def test_provider_does_not_reuse_download_resume_for_immutable_seed(data_root):
    config = Config(data_root).ensure()
    source = data_root / ".state/synthetic-verified/20261113.parquet"
    source.parent.mkdir()
    source.write_bytes(b"SYNTHETIC native resume block" * (64 * 1024))
    identity, payload = create_metadata(source)
    metadata = source.with_suffix(".btmeta")
    metadata.write_bytes(payload)

    native = lt.torrent_info(payload)
    partial = lt.add_torrent_params()
    partial.ti = native
    partial.save_path = str(runtime_path(data_root, "staging") / identity)
    partial.have_pieces = [True] + [False] * (native.num_pieces() - 1)
    resume = runtime_path(data_root, "state") / f"{identity}.fastresume"
    stale = bytes(lt.write_resume_data_buf(partial))
    resume.write_bytes(stale)

    engine = Engine(data_root, config.read())
    try:
        handle = engine.add(identity, metadata, source.parent, recheck=True, upload_only=True)
        until = time.monotonic() + 10
        while not handle.status().is_seeding and time.monotonic() < until:
            engine.poll()
            time.sleep(0.01)
        assert handle.status().is_seeding and handle.status().progress == 1.0
    finally:
        engine.close()
    assert resume.read_bytes() == stale


def test_mirror_lists_completed_archive_and_uses_smaller_packages_after_correction(data_root):
    store = Store(Config(data_root).ensure().root)
    days = ["2010-01-04", "2010-01-05"]
    schema = market_schema(days=days)
    schema.calendars["1d"] = ["2009-12-31", *days, "2010-02-01"]
    store.register(schema)
    publisher = Publisher(store)
    entries = publisher.publish(f"{schema.id}/1d", market_frame(days=days))["entries"]
    publisher.aggregate(f"{schema.id}/1d", "month", "201001", complete=True)
    destination = data_root / "synthetic-mirror"
    scope = f"{schema.id}/1d"
    index = destination / "index.json"
    export_public_catalog(store, destination)
    assert json.loads(index.read_text())["packages"] == [package_path(scope, "201001")]
    assert all((store.root / entry["file"]).exists() for entry in entries)

    publisher.publish(f"{schema.id}/1d", market_frame(days=days[:1], correction=1))
    export_public_catalog(store, destination)
    assert json.loads(index.read_text())["packages"] == [package_path(scope, e["period"]) for e in entries]


@pytest.mark.parametrize("linked", [False, True])
def test_java_metadata_preserves_libtorrent_v1_identity(tmp_path, linked):
    original = tmp_path / "original.parquet"
    original.write_bytes(bytes(range(256)) * 1024)
    path = tmp_path / "标的数据.parquet"
    if linked:
        try:
            path.symlink_to(original)
        except OSError:
            pytest.skip("Creating symlinks requires platform support")
    else:
        original.rename(path)
    piece_size = 16 * 1024

    identity, payload = create_metadata(path, piece_size=piece_size)
    actual = lt.torrent_info(payload)

    storage = lt.file_storage()
    storage.add_file(path.name, path.stat().st_size)
    native = lt.create_torrent(storage, piece_size, flags=lt.create_torrent.v1_only)
    lt.set_piece_hashes(native, str(path.parent))
    reference = lt.torrent_info(lt.bencode(native.generate()))

    assert identity == str(reference.info_hashes().v1)
    assert str(actual.info_hashes().v1) == identity
    assert actual.num_pieces() == reference.num_pieces()
    assert actual.files().file_path(0) == path.name
    for index in range(reference.num_pieces()):
        assert actual.hash_for_piece(index) == reference.hash_for_piece(index)
