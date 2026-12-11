"""Bridge reads from a configured HTTP(S) or local catalog mirror."""

from base64 import b64decode
from contextlib import contextmanager
from pathlib import Path
import re
from urllib.parse import urlparse, urlunparse

from ..backend.spring import wait_native_job
from ..util import FQDBError

MAX_CATALOG = 32 * 1024 * 1024
_GITHUB_PATH = re.compile(r"/([A-Za-z0-9-]+)/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)(/[^%]*)?")


class MirrorRequestError(FQDBError):
    """A connection failure which permits the GitHub archive fallback."""


def github_archive_location(root):
    source = urlparse(root)
    if source.scheme != "https" or source.netloc.lower() != "raw.githubusercontent.com":
        return None
    match = _GITHUB_PATH.fullmatch(source.path)
    if match is None:
        return None
    owner, repository, ref, directory = match.groups()
    if any(part in (".", "..") for part in (repository, ref, *(directory or "").split("/"))):
        return None
    return f"https://codeload.github.com/{owner}/{repository}/zip/{ref}", f"{repository}-{ref}{directory or ''}/"


def source_root(source):
    source = str(source)
    value = urlparse(source)
    if value.scheme in ("http", "https"):
        if value.hostname in ("github.com", "www.github.com"):
            raise FQDBError("Use a GitHub Raw catalog URL, not a repository/blob HTML page")
        if not value.hostname or value.username is not None:
            raise FQDBError("Catalog mirror requires a host and cannot embed credentials")
        path = value.path.rstrip("/").removesuffix("/index.json")
        return urlunparse(value._replace(path=path, query="", fragment="")).rstrip("/")
    if value.scheme and not (len(value.scheme) == 1 and source[1:2] == ":"):
        raise FQDBError("Catalog sources must be local paths or HTTP(S) URLs")
    path = Path(source).expanduser().resolve()
    return str(path.parent if path.name == "index.json" else path)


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
