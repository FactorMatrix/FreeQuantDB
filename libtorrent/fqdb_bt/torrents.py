from __future__ import annotations

from pathlib import Path
import base64
from functools import lru_cache

from .. import __version__
from ..util import FQDBError, atomic_bytes, safe_path


PUBLIC_TRACKERS = (
    "udp://tracker.opentrackr.org:1337/announce",
    "https://tracker.zhuqiy.com:443/announce",
)
# Older libtorrent versions lack WebTorrent settings. A 2.1 build with RTC
# disabled may reject WSS, while the regular trackers retain independent tiers.
WEBTORRENT_TRACKERS = None


@lru_cache(maxsize=1)
def _webtorrent_trackers():
    import libtorrent as lt

    if "webtorrent_stun_server" not in lt.default_settings():
        return ()
    return ("wss://tracker.webtorrent.dev", "wss://tracker.openwebtorrent.com", "wss://tracker.novage.com.ua")


def info_hash(info):
    return str(info.info_hashes().v1)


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


def inspect(payload, root):
    import libtorrent as lt

    if len(payload) > MAX_METADATA:
        raise FQDBError("Torrent metadata too large")
    info = lt.torrent_info(payload)
    fs = info.files()
    for i in range(fs.num_files()):
        safe_path(root, fs.file_path(i))
        if fs.file_flags(i) & lt.file_storage.flag_symlink:
            raise FQDBError("Symlinks in torrents are forbidden")
    return info


def validate_info(info, entry, root):
    from fqdb.backend.spring import manage

    raw = bytes(info.info_section())
    if len(raw) > MAX_METADATA:
        raise FQDBError("Torrent metadata too large")
    result = manage("torrent.validate_info", {
        "info": base64.b64encode(raw).decode("ascii"),
        "identity": entry.info_hash,
        "name": Path(entry.file).name,
        "size": entry.size,
    })
    name = result["name"]
    safe_path(root, name)
    return info


def validate_daily(payload, entry, root):
    return validate_info(inspect(payload, root), entry, root)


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


def metadata_torrent(info, trackers=()):
    from fqdb.backend.spring import manage

    result = manage("torrent.wrap_metadata", {
        "info": base64.b64encode(bytes(info.info_section())).decode("ascii"),
        "trackers": [{"url": tracker["url"], "tier": tracker["tier"]} for tracker in trackers],
    })
    return base64.b64decode(result["metadata"])


def use_public_trackers_if_missing(params):
    """Add public discovery to bare links and WebRTC signaling to FQDB defaults."""
    info = params.ti
    if info is not None and info.priv():
        return
    trackers = {tracker.url: tracker.tier for tracker in info.trackers()} if info is not None else {}
    tiers = params.tracker_tiers
    for index, url in enumerate(params.trackers):
        trackers[url] = tiers[index] if index < len(tiers) else 0
    # Keep an explicitly configured tracker set, including any private tracker.
    webtorrent = _webtorrent_trackers() if WEBTORRENT_TRACKERS is None else WEBTORRENT_TRACKERS
    defaults = PUBLIC_TRACKERS + webtorrent
    if trackers:
        if not set(PUBLIC_TRACKERS).issubset(trackers) or any(url not in defaults for url in trackers):
            return
    missing = [url for url in (webtorrent if trackers else defaults) if url not in trackers]
    if missing:
        first_tier = max(trackers.values(), default=-1) + 1
        trackers.update({url: first_tier + index for index, url in enumerate(missing)})
        params.trackers = list(trackers)
        params.tracker_tiers = list(trackers.values())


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


def parse_magnet(uri):
    """Bridge the Java-validated magnet to the remaining Python native session."""
    import libtorrent as lt

    normalized = _magnet_evidence(uri)["normalized"]
    try:
        return lt.parse_magnet_uri(normalized)
    except RuntimeError as exc:
        raise FQDBError("Invalid magnet link") from exc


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
