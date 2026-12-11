"""Offline day/month rollups reuse native publication bytes without installing candidates."""

import shutil
from pathlib import Path

import pytest

from fqdb.bt.torrents import verify_pieces
from bt_peer_fixtures import validate_daily
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.catalog.magnet_manifest import ROLLUP_FORMAT, ROLLUP_PIECE_SIZE, ROLLUP_PYARROW
from fqdb.catalog.models import Entry
from fqdb.config import Config
from fqdb.demo import market_frame, market_schema
from fqdb.publish.catalog import export_public_catalog
from fqdb.publish.paths import immutable_file
from fqdb.publish.publisher import Publisher
from fqdb.publish.reconstruct import reconstruct_rollup
from fqdb.backend.repositories.metadata import Store
from fqdb.schema.market import market_fields
from fqdb.util import FQDBError, sha256


def recipe(target, children):
    return {
        **target.to_dict(),
        "size_bytes": target.size,
        "rollup": {
            "format": ROLLUP_FORMAT,
            "pyarrow": ROLLUP_PYARROW,
            "piece_size": ROLLUP_PIECE_SIZE,
            "inputs": [
                {"period": child.period, "sha256": child.sha256, "info_hash": child.info_hash}
                for child in children
            ],
        },
    }


@pytest.mark.parametrize(("asset", "frequency", "price_limits"), [
    ("stock", "1d", False), ("future", "1m", False), ("etf", "1d", True),
])
def test_day_and_month_inputs_rebuild_original_bytes_offline(data_root, asset, frequency, price_limits):
    producer = Store(Config(data_root / "producer").ensure().root)
    # Keep the consumer's Store entirely empty, as on first use with only standardized Parquet.
    consumer = Store(Config(data_root / "consumer").ensure().root)
    dates = ["2026-09-11", "2026-09-15", "2026-10-12", "2026-10-15"]
    schema = market_schema(asset, days=dates, frequency=frequency, rows_per_day=2 if frequency == "1m" else 1)
    source = market_frame(asset, frequency, days=dates, n=2, night=asset == "future")
    if price_limits:
        fields = market_fields(frequency, asset=asset, price_limits=True)
        schema = schema.with_catalog_fields(frequency, list(fields))
        source = source.assign(limit_up=11.0, limit_down=float("nan"))
    producer.register(schema)
    pub = Publisher(producer)
    daily = [Entry(**x) for x in pub.publish(schema.id, frequency, source)["entries"]]
    months = [
        Entry(**pub.aggregate(schema.id, frequency, "month", month)["entries"][0])
        for month in ("202609", "202610")
    ]
    year = Entry(**pub.aggregate(schema.id, frequency, "year", "2026")["entries"][0])
    if price_limits:
        catalog = data_root / "SYNTHETIC-price-limit-rollup-catalog"
        export_public_catalog(producer, catalog, dataset=schema.id, frequency=frequency)
        MagnetCatalog(consumer.root).sync(str(catalog))
    scratch = data_root / "rebuild"
    for target, children in ((months[0], daily[:2]), (year, months)):
        for idx, child in enumerate(children):
            local = (consumer.root / child.file) if idx == 0 else immutable_file(consumer.root, child)
            local.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(producer.root / child.file, local)
        # No child's rich manifest or client source credentials are necessary.
        assert consumer.entries() == [] and consumer.active() == []
        rebuilt = scratch / Path(target.file).name
        payload = reconstruct_rollup(consumer, recipe(target, children), rebuilt)
        assert (
            sha256(rebuilt) == target.sha256
            and rebuilt.read_bytes() == (producer.root / target.file).read_bytes()
        )
        validate_daily(payload, target, consumer.root)
        assert verify_pieces(payload, rebuilt)
        assert consumer.entries() == [] and consumer.active() == [] and consumer.tasks() == []
        assert not (consumer.root / target.file).exists()


def test_rollup_disagreements_leave_existing_staging_and_active_state_untouched(data_root):
    store = Store(Config(data_root / "producer").ensure().root)
    dates = ["2026-11-13", "2026-11-17"]
    schema = market_schema(days=dates)
    store.register(schema)
    pub = Publisher(store)
    daily = [Entry(**x) for x in pub.publish(schema.id, "1d", market_frame(days=dates))["entries"]]
    target = Entry(**pub.aggregate(schema.id, "1d", "month", "202611")["entries"][0])
    ref = recipe(target, daily)
    output = data_root / "staging" / Path(target.file).name
    output.parent.mkdir()
    output.write_bytes(b"previous download")
    original = sha256(store.root / target.file)
    with pytest.raises(FQDBError, match="into staging"):
        reconstruct_rollup(store, ref, store.root / target.file)
    wrong = "c" * 40
    checks = [
        (ref | {"sha256": "f" * 64}, "SHA-256"),
        (ref | {"info_hash": wrong, "magnet": "magnet:?xt=urn:btih:" + wrong}, "info-hash"),
        (ref | {"rollup": ref["rollup"] | {"pyarrow": "1.2.3"}}, "Unsupported"),
        (
            ref
            | {
                "rollup": ref["rollup"]
                | {"inputs": [ref["rollup"]["inputs"][0] | {"sha256": "0" * 64}, ref["rollup"]["inputs"][1]]}
            },
            "unavailable",
        ),
    ]
    for invalid, message in checks:
        with pytest.raises(FQDBError, match=message):
            reconstruct_rollup(store, invalid, output)
        assert output.read_bytes() == b"previous download" and list(output.parent.iterdir()) == [output]
        assert sha256(store.root / target.file) == original
        assert store.active_revision(target.key)[0].info_hash == target.info_hash
