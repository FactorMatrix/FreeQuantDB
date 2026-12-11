"""Validate original torrent metadata against the trusted manifest in Java."""

import base64
import hashlib
from types import SimpleNamespace

import libtorrent as lt
import pytest

from fqdb.backend.spring import manage
from fqdb.bt.torrents import check_metadata
from fqdb.util import FQDBError


def _arguments(body):
    raw = lt.bencode(body)
    return {
        "info": base64.b64encode(raw).decode("ascii"),
        "identity": hashlib.sha1(raw).hexdigest(),
        "name": "synthetic.parquet",
        "size": 10,
    }


def _body():
    return {b"name": b"synthetic.parquet", b"length": 10,
            b"piece length": 12_288, b"pieces": b"x" * 20}


def test_original_info_is_checked_in_java(data_root, monkeypatch):
    body = _body()
    info = lt.torrent_info(lt.bencode({b"info": body}))
    entry = SimpleNamespace(file="synthetic.parquet", size=10, info_hash=str(info.info_hashes().v1))
    metadata = lt.bencode({b"info": body})
    monkeypatch.setattr(lt, "bdecode", lambda *_: pytest.fail("Python must not validate the info dictionary"))
    assert check_metadata(metadata, entry, data_root)["size"] == entry.size
    entry.info_hash = "0" * 40
    with pytest.raises(FQDBError, match="does not match"):
        check_metadata(metadata, entry, data_root)


@pytest.mark.parametrize("change", [
    {b"files": []}, {b"file tree": {}}, {b"meta version": 2},
    {b"length": 0}, {b"piece length": 0}, {b"pieces": b"x" * 19},
    {b"attr": b"l"}, {b"symlink path": [b"elsewhere"]},
    {b"name": b"wrong.parquet"}, {b"name": b"\xff"},
])
def test_untrusted_or_malformed_info_is_rejected(change):
    body = _body() | change
    with pytest.raises(FQDBError):
        manage("torrent.validate_info", _arguments(body))


def test_manifest_size_and_path_are_checked(data_root):
    body = _body()
    args = _arguments(body)
    args["size"] = 11
    with pytest.raises(FQDBError, match="does not match"):
        manage("torrent.validate_info", args)
    body[b"name"] = b"../escape.parquet"
    metadata = lt.bencode({b"info": body})
    info = lt.torrent_info(metadata)
    entry = SimpleNamespace(file="escape.parquet", size=10, info_hash=str(info.info_hashes().v1))
    with pytest.raises(FQDBError):
        check_metadata(metadata, entry, data_root)
