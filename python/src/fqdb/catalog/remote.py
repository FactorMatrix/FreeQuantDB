"""Conditional reads for a configured HTTP(S) or filesystem catalog mirror."""

from base64 import b64decode, b64encode
from contextlib import contextmanager
import hashlib
from io import BytesIO
import json
from pathlib import Path, PurePosixPath
import re
from stat import S_ISLNK
from urllib.parse import urljoin, urlparse, urlunparse
from zipfile import ZIP_DEFLATED, ZIP_STORED, BadZipFile, ZipFile
from zlib import error as ZlibError

import httpx

from ..util import FQDBError, atomic_json, safe_path

MAX_CATALOG = 32 * 1024 * 1024
MAX_ARCHIVE_BYTES = 64 * 1024 * 1024
MAX_ARCHIVE_CATALOG_BYTES = 128 * 1024 * 1024
_GITHUB_PATH = re.compile(r"/([A-Za-z0-9-]+)/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)(/[^%]*)?")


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


@contextmanager
def github_archive_reader(client, url, prefix):
    """Read individual catalog members of a GitHub repository snapshot in memory."""
    with BytesIO() as buffer:
        with client.stream("GET", url, timeout=20, follow_redirects=False) as response:
            response.raise_for_status()
            for block in response.iter_bytes(chunk_size=64 * 1024):
                if buffer.tell() + len(block) > MAX_ARCHIVE_BYTES:
                    raise FQDBError("GitHub archive exceeds size limit")
                buffer.write(block)
        try:
            with ZipFile(buffer) as archive:
                members = {}
                for member in archive.infolist():
                    name = member.orig_filename
                    if name.startswith(prefix) and (name.endswith(".json") or name == prefix + "README.md"):
                        members[name] = None if name in members else member
                total = 0

                def read(relative, *, optional=False):
                    nonlocal total
                    name = prefix + relative
                    if optional and name not in members:
                        return None
                    info = members.get(name)
                    if info is None:
                        raise FQDBError(f"Missing or duplicate GitHub archive member: {relative}")
                    if S_ISLNK(info.external_attr >> 16) or info.compress_type not in (ZIP_STORED, ZIP_DEFLATED):
                        raise FQDBError(f"Invalid GitHub archive member: {relative}")
                    if info.file_size > MAX_CATALOG or total + info.file_size > MAX_ARCHIVE_CATALOG_BYTES:
                        raise FQDBError("GitHub archive catalog objects exceed size limit")
                    with archive.open(info) as stream:
                        payload = stream.read(info.file_size + 1)
                    if len(payload) != info.file_size:
                        raise FQDBError(f"Incomplete GitHub archive member: {relative}")
                    total += len(payload)
                    return payload

                yield read
        except (BadZipFile, EOFError, RuntimeError, ZlibError) as exc:
            raise FQDBError(f"Invalid GitHub catalog archive: {exc}") from exc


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


def _cached(path):
    if path is None:
        return {}, None
    try:
        if path.stat().st_size > 2 * MAX_CATALOG:
            return {}, None
        entry = json.loads(path.read_bytes())
        payload = b64decode(entry["payload"], validate=True)
        if len(payload) > MAX_CATALOG:
            return {}, None
        return {
            key: entry[key] for key in ("etag", "last-modified") if isinstance(entry.get(key), str)
        }, payload
    except (OSError, ValueError, TypeError, KeyError):
        return {}, None


def _remote(root, relative, cache_dir, client, *, optional):
    if any(char in relative for char in ("%", "?", "#")):
        raise FQDBError("URL escapes, queries and fragments are forbidden in catalog object paths")
    url = urljoin(root + "/", relative)
    cache = Path(cache_dir) / hashlib.sha256(url.encode()).hexdigest() if cache_dir is not None else None
    saved, cached_payload = _cached(cache)
    headers = {}
    if "etag" in saved:
        headers["If-None-Match"] = saved["etag"]
    elif "last-modified" in saved:
        headers["If-Modified-Since"] = saved["last-modified"]
    stream = httpx.stream if client is None else client.stream
    with stream("GET", url, timeout=20, follow_redirects=False, headers=headers) as response:
        if optional and response.status_code == 404:
            return None
        if response.status_code == 304 and cached_payload is not None:
            return cached_payload
        response.raise_for_status()
        data = bytearray()
        for block in response.iter_bytes():
            data.extend(block)
            if len(data) > MAX_CATALOG:
                raise FQDBError("Catalog object exceeds size limit")
        if cache is not None and any(key in response.headers for key in ("etag", "last-modified")):
            validators = {
                key: response.headers[key] for key in ("etag", "last-modified") if key in response.headers
            }
            atomic_json(cache, validators | {"payload": b64encode(data).decode()})
        return bytes(data)


def read_source(source, relative, *, cache_dir=None, client=None, optional=False):
    path = PurePosixPath(relative)
    if (
        not path.parts
        or path.is_absolute()
        or path.as_posix() != relative
        or ".." in path.parts
        or "\\" in relative
        or ":" in relative
    ):
        raise FQDBError(f"Unsafe relative path: {relative}")
    root = source_root(source)
    if urlparse(root).scheme in ("http", "https"):
        return _remote(root, relative, cache_dir, client, optional=optional)
    target = safe_path(Path(root), relative)
    try:
        with target.open("rb") as stream:
            payload = stream.read(MAX_CATALOG + 1)
    except FileNotFoundError:
        if optional:
            return None
        raise
    if len(payload) > MAX_CATALOG:
        raise FQDBError("Catalog object exceeds size limit")
    return payload
