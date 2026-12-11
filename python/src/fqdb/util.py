from __future__ import annotations

import hashlib
import json
import os
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path, PurePosixPath


class FQDBError(ValueError):
    """An actionable data, configuration or task error."""


def now():
    return datetime.now(timezone.utc).isoformat()


def day(value):
    return date.fromisoformat(str(value)).isoformat()


def safe_path(root: Path, relative: str, *, resolved_root: Path | None = None) -> Path:
    p = PurePosixPath(relative)
    if (
        not relative
        or p.is_absolute()
        or any(x in ("..", "") for x in p.parts)
        or "\\" in relative
        or ":" in relative
    ):
        raise FQDBError(f"Unsafe relative path: {relative}")
    target = root.joinpath(*p.parts).resolve()
    if not target.is_relative_to(root.resolve() if resolved_root is None else resolved_root):
        raise FQDBError(f"Path escapes data root: {relative}")
    return target


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def atomic_bytes(path: Path, value: bytes, immutable=False):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=".fqdb-")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(value)
            f.flush()
            os.fsync(f.fileno())
        if immutable:
            # Hard-link creation fails atomically if the version already exists.
            os.link(temporary, path)
        else:
            os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def atomic_json(path, value, immutable=False):
    atomic_bytes(path, json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False).encode(), immutable)


def install_immutable(source: Path, destination: Path, *, verify_copy=True):
    """Publish complete bytes exclusively, including across filesystems."""
    _native_file("files.install_immutable", source, destination, verify_copy)


def _native_file(operation, source, destination, verify_copy):
    from fqdb.backend.spring import wait_native_job

    result = wait_native_job(operation, {"source": str(Path(source).absolute()),
                                         "destination": str(Path(destination).absolute()),
                                         "verify_copy": verify_copy})
    status, message = result["status"], result.get("message", "")
    if status != "ok":
        error = {"exists": FileExistsError, "missing": FileNotFoundError,
                 "denied": PermissionError, "invalid_copy": FQDBError}.get(status, OSError)
        raise error(message)
