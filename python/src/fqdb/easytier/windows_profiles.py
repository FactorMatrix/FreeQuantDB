"""Connection profile SDK bridges. The backend owns the registry and credentials."""

import os
from pathlib import Path
import stat

from fqdb.backend.spring import manage, wait_native_job
from fqdb.layout import runtime_path
from .host_storage import host_directory_path


def _is_reparse_point(info):
    return bool(getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT)


def _regular_file(info):
    return stat.S_ISREG(info.st_mode) and not _is_reparse_point(info)


def _read_regular(path, limit, *, private=False):
    before = path.lstat()
    if not _regular_file(before):
        raise OSError("A regular file is required")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        current = os.fstat(stream.fileno())
        if not _regular_file(current) or not os.path.samestat(before, current):
            raise OSError("The file changed while opening")
        if private and os.name == "posix" and (current.st_uid != os.geteuid() or current.st_mode & 0o077):
            raise OSError("A private file is required")
        if current.st_size > limit:
            raise OSError("File exceeds its configured size limit")
        payload = stream.read(limit + 1)
    if len(payload) > limit:
        raise OSError("File exceeds its configured size limit")
    return payload


def _local_path(value):
    return manage("easytier.local_path", {"value": value})


def _registry(config, operation, **arguments):
    with config.pin():
        result = wait_native_job("easytier.profile_" + operation, arguments | {
            "directory": str(runtime_path(config.root, "config").parent),
            "connections": str(host_directory_path(config, "legacy", kind="connections").parent),
        })
        config.check_available()
        return result["value"]


def list_profiles(config):
    return _registry(config, "list")


def get_profile(config, identity):
    if identity == "public":
        return wait_native_job("easytier.profile_get", {"id": identity})["value"]
    return _registry(config, "get", id=identity)


def save_profile(config, args):
    return _registry(config, "save", **{k: v for k, v in args.items() if k == "id"},
                     profile={k: v for k, v in args.items() if k != "id"})


def remove_profile(config, identity):
    return _registry(config, "remove", id=identity)


def _load_auth(profile):
    return wait_native_job("easytier.profile_read_auth", {
        "path": str(profile["credentials"]), "mode": profile["auth_mode"],
    })["value"]


def load_profile(config, identity):
    runtime = _registry(config, "load", id=identity)
    if "peer_endpoint" in runtime:
        runtime["peer_endpoint"] = tuple(runtime["peer_endpoint"])
    return runtime
