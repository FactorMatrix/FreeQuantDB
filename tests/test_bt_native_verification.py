"""Check original BT pieces on local synthetic bytes without peers."""

import hashlib

import libtorrent as lt
import pytest

from fqdb.bt.torrents import verify_pieces


def test_native_piece_check_uses_original_geometry_and_accepts_a_local_filename(data_root, monkeypatch):
    # An imported v1 torrent can have a piece length the creator would reject.
    # Keep the original geometry, including the last partial piece.
    piece_length = 12_288
    payload = b"SYNTHETIC-BT-VERIFICATION" * 2_000
    metadata = lt.bencode({
        b"info": {
            b"name": b"SYNTHETIC-advertised.parquet",
            b"length": len(payload),
            b"piece length": piece_length,
            b"pieces": b"".join(
                hashlib.sha1(payload[i : i + piece_length]).digest()
                for i in range(0, len(payload), piece_length)
            ),
        }
    })
    info = lt.torrent_info(metadata)
    local = data_root / "SYNTHETIC-local.parquet"
    local.write_bytes(payload)
    def unexpected_python_session(*args, **kwargs):
        raise AssertionError("The v1 checker must use the Java libtorrent session")
    monkeypatch.setattr(lt, "session", unexpected_python_session)
    assert verify_pieces(metadata, local)
    assert local.read_bytes() == payload
    assert info.files().file_path(0) == "SYNTHETIC-advertised.parquet"
    assert not (data_root / "SYNTHETIC-advertised.parquet").exists()
    assert not (data_root / ".state/state/service.json").exists()

    local.write_bytes(payload[:-1] + b"!")
    assert not verify_pieces(metadata, local)
    local.write_bytes(payload + b"!")
    assert not verify_pieces(metadata, local)


@pytest.mark.parametrize("v2_only,size", [(True, 1), (True, 16_384), (True, 16_385),
                                         (True, 24_576), (True, 32_769), (True, 1_048_576),
                                         (False, 24_576), (False, 1_048_576)])
def test_java_checks_v2_and_hybrid_using_original_piece_layers(data_root, monkeypatch, v2_only, size):
    source = data_root / "SYNTHETIC-v2-source.bin"
    payload = (bytes(range(256)) * ((size + 255) // 256))[:size]
    source.write_bytes(payload)
    files = lt.file_storage()
    files.add_file(source.name, len(payload))
    flags = lt.create_torrent.v2_only if v2_only else 0
    torrent = lt.create_torrent(files, 16_384, flags=flags)
    lt.set_piece_hashes(torrent, str(data_root))
    metadata = lt.bencode(torrent.generate())
    assert lt.torrent_info(metadata).info_hashes().has_v2()
    if size > 16_384:
        assert b"piece layers" in lt.bdecode(metadata)
    target = data_root / "SYNTHETIC-v2-copy.bin"
    target.write_bytes(payload)

    def unexpected_python_session(*args, **kwargs):
        raise AssertionError("The checker must use the Java libtorrent session")

    monkeypatch.setattr(lt, "session", unexpected_python_session)
    assert verify_pieces(metadata, target)
    target.write_bytes(payload[:-1] + bytes([payload[-1] ^ 1]))
    assert not verify_pieces(metadata, target)


def test_java_rejects_multiple_real_files(data_root):
    data = b"abcdef"
    metadata = lt.bencode({b"info": {
        b"name": b"SYNTHETIC-dir", b"piece length": 16_384, b"pieces": hashlib.sha1(data).digest(),
        b"files": [{b"length": 3, b"path": [b"first"]}, {b"length": 3, b"path": [b"second"]}],
    }})
    target = data_root / "SYNTHETIC-single.bin"
    target.write_bytes(data)
    assert not verify_pieces(metadata, target)
