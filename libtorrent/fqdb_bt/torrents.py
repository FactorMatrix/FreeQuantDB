from __future__ import annotations

from pathlib import Path
import base64
from functools import lru_cache

from .. import __version__
from ..util import FQDBError, atomic_bytes, safe_path


def _run_torrent_job(operation, arguments):
    from fqdb.backend.spring import wait_native_job

    return wait_native_job(operation, arguments)


def create_metadata(path, piece_size=256 * 1024):
    """Hash a local file and return its v1 identity and encoded metadata."""
    path = Path(path)
    path.stat()
    result = _run_torrent_job("torrent.create", {
        "path": str(path.absolute()),
        "piece_size": piece_size,
        "creator": f"FreeQuantDB/{__version__}",
    })
    return result["identity"], base64.b64decode(result["metadata"], validate=True)


def create(path, output, piece_size=256 * 1024):
    identity, payload = create_metadata(path, piece_size)
    atomic_bytes(Path(output), payload, immutable=True)
    return identity


MAX_METADATA = 16 * 1024 * 1024


def check_metadata(payload, entry, root, *, trackers=False):
    """Read a trusted single-file torrent through the Java native binding."""
    from fqdb.backend.spring import manage

    name = Path(entry.file).name
    safe_path(root, name)
    if isinstance(payload, Path):
        evidence = {"path": str(payload.absolute())}
    else:
        if len(payload) > MAX_METADATA:
            raise FQDBError("Torrent metadata too large")
        evidence = {"metadata": base64.b64encode(payload).decode("ascii")}
    return manage("torrent.check_metadata", evidence | {
        "identity": entry.info_hash, "name": name, "size": entry.size, "trackers": trackers,
    })


def make_magnet(entry, trackers=()):
    from fqdb.backend.spring import manage

    return manage("torrent.make_magnet", {"identity": entry.info_hash, "name": Path(entry.file).name,
                                          "trackers": list(trackers)})


def torrent_cache_path(root, entry):
    """Return this current-format content identity's immutable metadata file."""
    from ..publish.paths import immutable_metadata

    return immutable_metadata(root, entry)


@lru_cache(maxsize=32768)
def _validated_magnet(uri):
    from fqdb.backend.spring import manage

    return manage("torrent.parse_magnet", {"uri": uri})


def magnet_hash(uri):
    return _magnet_evidence(uri)["identity"]


def _magnet_evidence(uri):
    if not isinstance(uri, str):
        raise FQDBError("Invalid or oversized magnet link")
    return _validated_magnet(uri)


def verify_pieces(metadata, path):
    """Check local bytes against the complete original torrent in Java libtorrent."""
    result = _run_torrent_job("torrent.verify_pieces", {
        "path": str(Path(path).absolute()),
        "metadata": base64.b64encode(metadata).decode("ascii"),
    })
    return result["valid"]
