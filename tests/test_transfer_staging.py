"""Native transfer staging copies seedable bytes and protects resumed work."""

import os
from pathlib import Path

import pytest

from fqdb.backend.services.core import Owner
from fqdb.bt.torrents import create_metadata, torrent_cache_path
from fqdb.catalog.models import Entry
from fqdb.layout import runtime_path
from fqdb.publish.paths import immutable_file
from fqdb.util import FQDBError
from gateway_helpers import loopback_config


def test_transfer_preparation_preserves_detached_and_resumed_bytes(data_root):
    owner = Owner(loopback_config(data_root / "SYNTHETIC-staging-root"))
    try:
        source = data_root / "20261118.parquet"
        source.write_bytes(b"synthetic local package" * 1024)
        identity, payload = create_metadata(source)
        entry = Entry.from_magnet("cn/stock/base", "1d", "20261118", "magnet:?xt=urn:btih:" + identity)
        historical = immutable_file(owner.store.root, entry)
        historical.parent.mkdir(parents=True, exist_ok=True)
        historical.write_bytes(source.read_bytes())
        cached = torrent_cache_path(owner.store.root, entry)
        cached.write_bytes(payload)
        args = {"entry": entry.to_dict(), "attempt_token": "synthetic"}
        reported = []
        result = owner.transfers.prepare(args, lambda *progress: reported.append(progress))
        candidate = Path(result["save_path"]) / historical.name
        assert candidate.read_bytes() == historical.read_bytes()
        assert not os.path.samefile(candidate, historical)
        assert reported and reported[0][:2] == (1, 1)

        candidate.write_bytes(b"previously downloaded bytes")
        resume = runtime_path(owner.store.root, "state") / f"{identity}.fastresume"
        resume.write_bytes(b"synthetic resume marker")
        assert owner.transfers.prepare(args, lambda *progress: pytest.fail("Copied over partial bytes")) == result
        assert candidate.read_bytes() == b"previously downloaded bytes"
        assert resume.read_bytes() == b"synthetic resume marker"
        assert historical.read_bytes() == source.read_bytes()

        cached.write_bytes(b"not torrent metadata")
        with pytest.raises(FQDBError):
            owner.transfers.prepare(args, lambda *progress: pytest.fail("Used invalid torrent metadata"))
        assert candidate.read_bytes() == b"previously downloaded bytes"
        assert resume.read_bytes() == b"synthetic resume marker"
    finally:
        owner.close()
