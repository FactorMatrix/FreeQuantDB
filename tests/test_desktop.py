import asyncio
import os
import socket
from unittest.mock import AsyncMock, Mock

import pytest

from fqdb.util import FQDBError
from fqdb.backend import desktop


def test_headless_linux_never_launches_desktop(monkeypatch, empty_data_root):
    monkeypatch.setattr(desktop.sys, "platform", "linux")
    monkeypatch.setenv("DISPLAY", "example.org:7")
    monkeypatch.delenv("WAYLAND_DISPLAY", raising=False)
    launch = AsyncMock()
    monkeypatch.setattr(asyncio, "create_subprocess_exec", launch)
    assert desktop.capabilities() == {"open": False, "choose": False}
    with pytest.raises(FQDBError, match="桌面"):
        asyncio.run(desktop.choose_directory(empty_data_root))
    with pytest.raises(FQDBError, match="桌面"):
        asyncio.run(desktop.open_directory(empty_data_root, "root"))
    launch.assert_not_awaited()


def test_open_only_root_or_data(monkeypatch, empty_data_root):
    root = empty_data_root / "name & $(command)"
    data = root / "data"
    data.mkdir(parents=True)
    monkeypatch.setattr(desktop.sys, "platform", "linux")
    monkeypatch.setattr(desktop, "_tools", lambda: ("/usr/bin/xdg-open", None))
    launch = AsyncMock(return_value=Mock(wait=AsyncMock(return_value=0)))
    monkeypatch.setattr(asyncio, "create_subprocess_exec", launch)
    for target, path in (("root", root), ("data", data)):
        asyncio.run(desktop.open_directory(root, target))
        assert launch.await_args.args == ("/usr/bin/xdg-open", str(path))
    with pytest.raises(FQDBError):
        asyncio.run(desktop.open_directory(root, "../../other"))
    data.rmdir()
    data.symlink_to(empty_data_root, target_is_directory=True)
    with pytest.raises(FQDBError):
        asyncio.run(desktop.open_directory(root))
    assert launch.await_count == 2


def test_native_picker_returns_selected_directory_or_cancel(monkeypatch, empty_data_root):
    root = empty_data_root
    chosen = root / "目录 & spaces"
    chosen.mkdir()
    monkeypatch.setattr(desktop.sys, "platform", "linux")
    monkeypatch.setattr(desktop, "_tools", lambda: (None, "/usr/bin/zenity"))
    proc = Mock(returncode=0, communicate=AsyncMock(return_value=(os.fsencode(chosen) + b"\n", None)))
    launch = AsyncMock(return_value=proc)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", launch)
    assert asyncio.run(desktop.choose_directory(root)) == chosen
    assert "--filename=" + os.path.join(root, "") in launch.await_args.args
    proc.returncode = 1
    assert asyncio.run(desktop.choose_directory(root)) is None
    proc.returncode = 0
    proc.communicate.return_value = (b"../bogus\n", None)
    with pytest.raises(FQDBError, match="不存在"):
        asyncio.run(desktop.choose_directory(root))


def test_picker_times_out_and_releases_slot(monkeypatch, empty_data_root):
    async def hanging_dialog():
        await asyncio.sleep(60)

    proc = Mock(returncode=None, communicate=hanging_dialog, wait=AsyncMock())
    monkeypatch.setattr(desktop, "_tools", lambda: (None, "/usr/bin/zenity"))
    monkeypatch.setattr(desktop, "_timeout", 0.001)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=proc))
    with pytest.raises(FQDBError, match="超时"):
        asyncio.run(desktop.choose_directory(empty_data_root))
    proc.kill.assert_called_once()
    proc.wait.assert_awaited_once()
    assert not desktop._picker.locked()


def test_wayland_requires_live_socket_and_a_picker_tool(monkeypatch, tmp_path):
    if not hasattr(socket, "AF_UNIX"):
        pytest.skip("No Unix domain sockets")
    monkeypatch.setattr(desktop.sys, "platform", "linux")
    monkeypatch.delenv("DISPLAY", raising=False)
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    monkeypatch.setenv("WAYLAND_DISPLAY", "wayland-test")
    tools = {"xdg-open": "/usr/bin/xdg-open"}
    monkeypatch.setattr(desktop.shutil, "which", tools.get)
    assert desktop.capabilities() == {"open": False, "choose": False}
    with socket.socket(socket.AF_UNIX) as server:
        server.bind(str(tmp_path / "wayland-test"))
        assert desktop.capabilities() == {"open": True, "choose": False}
        tools["kdialog"] = "/usr/bin/kdialog"
        assert desktop.capabilities() == {"open": True, "choose": True}


@pytest.mark.parametrize(
    "platform,picker",
    [("darwin", "/usr/bin/osascript"), ("win32", "powershell.exe")],
)
def test_native_picker_keeps_root_out_of_script(monkeypatch, empty_data_root, platform, picker):
    root = empty_data_root / "dir ' ` $(special)"
    root.mkdir()
    monkeypatch.setattr(desktop.sys, "platform", platform)
    monkeypatch.setattr(desktop, "_tools", lambda: (None, picker))
    proc = Mock(returncode=0, communicate=AsyncMock(return_value=(b"", None)))
    launch = AsyncMock(return_value=proc)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", launch)
    assert asyncio.run(desktop.choose_directory(root)) is None
    if platform == "win32":
        assert launch.await_args.kwargs["env"]["FQDB_PICKER_START"] == str(root)
        assert str(root) not in launch.await_args.args[-1]
    else:
        assert launch.await_args.args[-1] == str(root)
        assert str(root) not in launch.await_args.args[-2]
