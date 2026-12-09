"""Fetch and cache the verified official EasyTier runtime on first use."""

from hashlib import file_digest, sha256
from pathlib import Path
import platform
import shutil
import sys
from tempfile import TemporaryDirectory
from time import sleep
from urllib.error import URLError
from urllib.request import urlopen
from zipfile import BadZipFile, ZipFile

from filelock import FileLock, Timeout

from fqdb.util import FQDBError


VERSION = "v2.7.1"
RELEASE = f"https://github.com/EasyTier/EasyTier/releases/download/{VERSION}"
MAX_ARCHIVE = 64 * 1024 * 1024
RUNTIME_ASSETS = {
    "x86_64": (
        "6279ce18906f345345780b2f0c507125fcae861a54c45cc62efe58d5312de46b",
        {
            "easytier-core.exe": "f0ebba93149fad5f520b9f35486f97459e5cbc949a70b9617b051e7e5260daa9",
            "easytier-cli.exe": "f37c5232d00a06a261eab22d048128f4f3300179ec37d5c7fde311880345a85a",
            "Packet.dll": "c7c03a87eac7243ccbe331554624b18803010b740e311fc8cfddb573096eacac",
        },
    ),
    "arm64": (
        "5f6f72024df93c17fa98719569b769298cb72cf528e74378f343ac4d136a4003",
        {
            "easytier-core.exe": "c7775a91b5b9074ec79a96b0c61db682fb974572c209a711eda925e240300571",
            "easytier-cli.exe": "8a3a8aa57a03324039b29e29da299247e60203eb6fd5ab340b9ab34f71395f0a",
            "Packet.dll": "fe56bf638c1f05751a4f36377d71f48fb7f43446e92475eda32dc0f4f2ebd60c",
        },
    ),
}
LINUX_ASSETS = {
    "x86_64": (
        "8dc4f8576c7a4978c1f000630014b75ec88d172f6cb10935e72092ddd5ec7a9a",
        {
            "easytier-core": "442d846bae32b644b42e69edbc15080c31ca0c5ae078e8e593d61b5ecf38114f",
            "easytier-cli": "3e251c060ba574cf124b9a36caf2663a63e4ea30ba746e96aee080905a2d9c5b",
        },
    ),
    "aarch64": (
        "7f4d78aefe7437d7f213089ac7184988665e9c4d1ff163b8ad08637c1c88bb0a",
        {
            "easytier-core": "ad9f26230ba5150af17be16e715522dbac2758995362f74bc413c89ba242a726",
            "easytier-cli": "6f26453d0beccb6f253840305278e5049047ba9c9205c3d6231752ef951d339e",
        },
    ),
}


def _asset_arch():
    if sys.platform != "win32":
        raise FQDBError("Windows EasyTier runtime requires Windows")
    machine = platform.machine().lower()
    if machine in {"amd64", "x86_64"}:
        return "x86_64"
    if machine in {"arm64", "aarch64"}:
        return "arm64"
    raise FQDBError("EasyTier downloads require Windows x64 or ARM64")


def _hash_matches(path, digest):
    if not path.is_file():
        return False
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest() == digest


def _download_archive(asset, path, digest):
    url = f"{RELEASE}/{asset}-{VERSION}.zip"
    for attempt in range(3):
        checksum = sha256()
        size = 0
        try:
            with urlopen(url, timeout=30) as response, path.open("xb") as target:
                while chunk := response.read(128 * 1024):
                    size += len(chunk)
                    if size > MAX_ARCHIVE:
                        raise FQDBError("EasyTier runtime archive exceeds the download limit")
                    checksum.update(chunk)
                    target.write(chunk)
        except (ConnectionError, TimeoutError, URLError):
            if attempt == 2:
                raise
            path.unlink(missing_ok=True)
            sleep(attempt + 1)
        else:
            break
    if checksum.hexdigest() != digest:
        raise FQDBError("EasyTier runtime archive SHA-256 verification failed")


def _install(asset, cache, directory, archive_digest, files, *, executable=False):
    with TemporaryDirectory(prefix=f"{asset}-", dir=cache) as temp:
        staging = Path(temp)
        archive = staging / "easytier.zip"
        _download_archive(asset, archive, archive_digest)
        with ZipFile(archive) as bundle:
            for name, digest in files.items():
                # Extract only the runtime allowlist. No zip path controls output.
                entry = f"{asset}/{name}"
                target = staging / name
                with bundle.open(entry) as source, target.open("xb") as output:
                    shutil.copyfileobj(source, output)
                if not _hash_matches(target, digest):
                    raise FQDBError("EasyTier runtime file SHA-256 verification failed")
                if executable:
                    target.chmod(0o700)
        directory.mkdir(exist_ok=True)
        for name in files:
            (staging / name).replace(directory / name)


def _ensure(cache_directory, asset, directory_name, spec, *, executable=False):
    archive_digest, files = spec
    cache = Path(cache_directory)
    directory = cache / directory_name
    try:
        cache.mkdir(parents=True, exist_ok=True)
        with FileLock(cache / f"{directory.name}.lock", timeout=180):
            if not all(_hash_matches(directory / name, digest) for name, digest in files.items()):
                _install(asset, cache, directory, archive_digest, files, executable=executable)
    except Timeout as exc:
        raise FQDBError("EasyTier runtime is being installed by another process") from exc
    except (OSError, BadZipFile, KeyError) as exc:
        raise FQDBError("Could not prepare the official EasyTier runtime") from exc
    return directory


def ensure_runtime(cache_directory):
    """Return the verified Windows runtime paths without modifying system PATH."""
    arch = _asset_arch()
    directory = _ensure(cache_directory, f"easytier-windows-{arch}", f"{VERSION}-{arch}", RUNTIME_ASSETS[arch])
    return directory / "easytier-core.exe", directory / "easytier-cli.exe"


def ensure_linux_runtime(cache_directory):
    """Provision an executable Linux runtime from the pinned release."""
    machine = platform.machine().lower()
    if sys.platform != "linux" or machine not in LINUX_ASSETS:
        raise FQDBError("EasyTier runtime downloads require Linux x64 or ARM64")
    directory = _ensure(
        cache_directory, f"easytier-linux-{machine}", f"{VERSION}-linux-{machine}",
        LINUX_ASSETS[machine], executable=True,
    )
    return directory / "easytier-core", directory / "easytier-cli"
