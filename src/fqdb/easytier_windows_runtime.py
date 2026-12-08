"""Fetch and cache the official EasyTier runtime on first Windows opt-in."""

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

from .util import FQDBError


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


def _download_archive(arch, path, digest):
    url = f"{RELEASE}/easytier-windows-{arch}-{VERSION}.zip"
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


def _install(arch, cache, directory, archive_digest, files):
    with TemporaryDirectory(prefix=f"{arch}-", dir=cache) as temp:
        staging = Path(temp)
        archive = staging / "easytier.zip"
        _download_archive(arch, archive, archive_digest)
        with ZipFile(archive) as bundle:
            for name, digest in files.items():
                # Extract only the runtime allowlist. No zip path controls output.
                entry = f"easytier-windows-{arch}/{name}"
                target = staging / name
                with bundle.open(entry) as source, target.open("xb") as output:
                    shutil.copyfileobj(source, output)
                if not _hash_matches(target, digest):
                    raise FQDBError("EasyTier runtime file SHA-256 verification failed")
        directory.mkdir(exist_ok=True)
        for name in files:
            (staging / name).replace(directory / name)


def ensure_runtime(cache_directory):
    """Return the verified core and CLI paths without modifying system PATH."""
    arch = _asset_arch()
    archive_digest, files = RUNTIME_ASSETS[arch]
    cache = Path(cache_directory)
    directory = cache / f"{VERSION}-{arch}"
    try:
        cache.mkdir(parents=True, exist_ok=True)
        with FileLock(cache / f"{directory.name}.lock", timeout=180):
            if not all(_hash_matches(directory / name, digest) for name, digest in files.items()):
                _install(arch, cache, directory, archive_digest, files)
    except Timeout as exc:
        raise FQDBError("EasyTier runtime is being installed by another process") from exc
    except (OSError, BadZipFile, KeyError) as exc:
        raise FQDBError("Could not prepare the official EasyTier Windows runtime") from exc
    return directory / "easytier-core.exe", directory / "easytier-cli.exe"
