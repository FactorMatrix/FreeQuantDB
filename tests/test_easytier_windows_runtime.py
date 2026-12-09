from hashlib import sha256
from io import BytesIO
from zipfile import ZipFile

import pytest

from fqdb.easytier import windows_runtime as runtime
from fqdb.util import FQDBError


@pytest.fixture
def official_archive(monkeypatch):
    members = {
        "easytier-core.exe": b"test core",
        "easytier-cli.exe": b"test CLI",
        "Packet.dll": b"test DLL",
    }
    stream = BytesIO()
    with ZipFile(stream, "w") as bundle:
        for name, data in members.items():
            bundle.writestr(f"easytier-windows-x86_64/{name}", data)
        bundle.writestr("../ignored.exe", b"not part of the runtime")
        bundle.writestr("easytier-windows-x86_64/wintun.dll", b"not needed in no-TUN mode")
    archive = stream.getvalue()
    asset = (sha256(archive).hexdigest(), {name: sha256(data).hexdigest() for name, data in members.items()})
    monkeypatch.setattr(runtime, "_asset_arch", lambda: "x86_64")
    monkeypatch.setitem(runtime.RUNTIME_ASSETS, "x86_64", asset)
    return archive, members


def test_runtime_verifies_caches_and_repairs_download(tmp_path, monkeypatch, official_archive):
    archive, members = official_archive
    requests = []

    def download(url, *, timeout):
        requests.append(url)
        return BytesIO(archive)

    monkeypatch.setattr(runtime, "urlopen", download)
    core, cli = runtime.ensure_runtime(tmp_path)
    assert cli.parent == core.parent
    assert {path.name: path.read_bytes() for path in core.parent.iterdir()} == members
    assert runtime.ensure_runtime(tmp_path) == (core, cli)
    assert requests == [f"{runtime.RELEASE}/easytier-windows-x86_64-{runtime.VERSION}.zip"]

    core.write_bytes(b"corrupted local cache")
    assert runtime.ensure_runtime(tmp_path) == (core, cli)
    assert core.read_bytes() == members[core.name]
    assert len(requests) == 2


def test_linux_runtime_installs_verified_executables(tmp_path, monkeypatch):
    members = {"easytier-core": b"synthetic core", "easytier-cli": b"synthetic cli"}
    stream = BytesIO()
    with ZipFile(stream, "w") as bundle:
        for name, data in members.items():
            bundle.writestr(f"easytier-linux-aarch64/{name}", data)
    archive = stream.getvalue()
    asset = sha256(archive).hexdigest(), {name: sha256(data).hexdigest() for name, data in members.items()}
    monkeypatch.setattr(runtime.sys, "platform", "linux")
    monkeypatch.setattr(runtime.platform, "machine", lambda: "aarch64")
    monkeypatch.setitem(runtime.LINUX_ASSETS, "aarch64", asset)

    def download(url, *, timeout):
        assert url == f"{runtime.RELEASE}/easytier-linux-aarch64-{runtime.VERSION}.zip"
        return BytesIO(archive)

    monkeypatch.setattr(runtime, "urlopen", download)
    for path in runtime.ensure_linux_runtime(tmp_path):
        assert path.read_bytes() == members[path.name]
        assert path.stat().st_mode & 0o100


def test_runtime_retries_partial_download(tmp_path, monkeypatch, official_archive):
    archive, _ = official_archive
    delays = []

    class ResetMidway(BytesIO):
        def read(self, _):
            if self.tell():
                raise ConnectionResetError("connection dropped during archive download")
            return super().read(8)

    responses = iter((ResetMidway(archive), BytesIO(archive)))
    monkeypatch.setattr(runtime, "urlopen", lambda *_args, **_kwargs: next(responses))
    monkeypatch.setattr(runtime, "sleep", delays.append)

    core, cli = runtime.ensure_runtime(tmp_path)

    assert delays == [1]
    assert core.is_file() and cli.is_file()


@pytest.mark.parametrize(
    ("archive_limit", "message"),
    [(None, "SHA-256 verification failed"), (8, "exceeds the download limit")],
)
def test_runtime_rejects_untrusted_archive(
    tmp_path, monkeypatch, official_archive, archive_limit, message
):
    archive, _ = official_archive
    monkeypatch.setattr(runtime, "urlopen", lambda *_args, **_kwargs: BytesIO(archive + b"tampered"))
    if archive_limit is not None:
        monkeypatch.setattr(runtime, "MAX_ARCHIVE", archive_limit)

    runtime_dir = tmp_path / "runtime"
    with pytest.raises(FQDBError, match=message):
        runtime.ensure_runtime(runtime_dir)

    assert not list(runtime_dir.glob("*/easytier-core.exe"))
    assert not any(path.is_dir() for path in runtime_dir.iterdir())
