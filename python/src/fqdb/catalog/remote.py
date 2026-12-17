"""Bridge reads from a configured HTTP(S) or local catalog mirror."""

from base64 import b64decode
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlparse

from ..backend.spring import manage, wait_native_job
from ..util import FQDBError

MAX_CATALOG = 32 * 1024 * 1024


class MirrorRequestError(FQDBError):
    """A connection failure which permits the GitHub archive fallback."""


def source_root(source):
    value = str(source)
    if not urlparse(value).scheme or len(urlparse(value).scheme) == 1:
        value = str(Path(source).expanduser().resolve())
    return manage("catalog.location", {"source": value})


def _checked(result):
    if "network_error" in result:
        raise MirrorRequestError(result["network_error"])
    if "status" in result:
        raise FQDBError(f"Catalog mirror HTTP {result['status']}")
    if "failed" in result:
        raise FQDBError(result["failed"])
    return result


def _bytes(value):
    return b64decode(value, validate=True) if value is not None else None


def _native(operation, args):
    return _checked(wait_native_job(operation, args))


def _batch(operation, args, paths):
    offset, payloads = 0, []
    while offset < len(paths):
        result = _native(operation, args | {"paths": paths[offset:offset + 128]})
        if "failure" in result:
            try:
                _checked(result["failure"])
            except FQDBError as error:
                raise FQDBError(f"Cannot read catalog object {result['path']}: {error}") from error
        part = result["payloads"]
        payloads.extend(_bytes(value) for value in part)
        offset += len(part)
    return payloads


@contextmanager
def github_archive_reader(url, prefix):
    """Open a temporary archive index in Java and release it after reading the snapshot."""
    opened = _native("mirror.archive_open", {"url": url, "prefix": prefix})
    handle = {"id": opened["id"]}

    def read(relative, *, optional=False):
        result = _native("mirror.archive_read", handle | {"relative": relative, "optional": optional})
        return _bytes(result.get("payload"))

    read.many = lambda paths: _batch("mirror.archive_read_many", handle, paths)

    try:
        yield read
    finally:
        _native("mirror.archive_close", handle)


def _source(source, cache_dir):
    root = source_root(source)
    return {"root": root, "remote": urlparse(root).scheme in ("http", "https"),
            "cache": str(cache_dir) if cache_dir is not None else None}


def read_source(source, relative, *, cache_dir=None, optional=False):
    result = _native("mirror.read", _source(source, cache_dir) | {"relative": relative, "optional": optional})
    return _bytes(result.get("payload"))


def read_sources(source, relatives, *, cache_dir=None):
    return _batch("mirror.read_many", _source(source, cache_dir), relatives)
