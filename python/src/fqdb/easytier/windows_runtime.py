"""EasyTier runtime cache bridge for Windows and Linux deployments."""
from pathlib import Path

from fqdb.backend.spring import wait_native_job


def _ensure(cache_directory, windows):
    result = wait_native_job("easytier.runtime_install", {
        "cache": str(Path(cache_directory).absolute()), "windows": windows,
    })
    return tuple(Path(path) for path in result["paths"])


def ensure_runtime(cache_directory):
    """Return the verified Windows runtime paths without modifying system PATH."""
    return _ensure(cache_directory, True)


def ensure_linux_runtime(cache_directory):
    """Return the verified Linux runtime paths without modifying system PATH."""
    return _ensure(cache_directory, False)
