"""File manager and directory picker on the machine running the workbench."""

import asyncio
import ctypes
from importlib.util import find_spec
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from threading import Lock

from fqdb.util import FQDBError, safe_path

_picker = Lock()
_timeout = 180
_apple_picker = """
on run argv
    try
        return POSIX path of (choose folder default location (POSIX file (item 1 of argv)))
    on error number -128
        return ""
    end try
end run
"""
_windows_picker = """
Add-Type -AssemblyName System.Windows.Forms
$dialog = New-Object System.Windows.Forms.FolderBrowserDialog
try {
    $dialog.SelectedPath = $env:FQDB_PICKER_START
    if ($dialog.ShowDialog() -eq [System.Windows.Forms.DialogResult]::OK) {
        [Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
        [Console]::WriteLine($dialog.SelectedPath)
    }
} finally { $dialog.Dispose() }
"""
_tk_picker = """
import sys
from tkinter import Tk, filedialog
root = Tk()
root.withdraw()
try:
    path = filedialog.askdirectory(parent=root, initialdir=sys.argv[1], mustexist=True)
    print(path or "")
finally:
    root.destroy()
"""


def _tools():
    if sys.platform == "win32":
        if ctypes.windll.user32.GetShellWindow():
            return "startfile", shutil.which("powershell.exe")
    elif sys.platform == "darwin":
        console = Path("/dev/console")
        if console.exists() and console.stat().st_uid == os.getuid():
            return shutil.which("open"), shutil.which("osascript")
    elif sys.platform.startswith("linux"):
        display = re.fullmatch(r"(?:unix)?:([0-9]+)(?:\.[0-9]+)?", os.environ.get("DISPLAY", ""))
        x11 = display and Path("/tmp/.X11-unix", "X" + display[1]).is_socket()
        wayland = os.environ.get("WAYLAND_DISPLAY")
        runtime = os.environ.get("XDG_RUNTIME_DIR")
        if x11 or (wayland and runtime and (Path(runtime) / wayland).is_socket()):
            picker = shutil.which("zenity") or shutil.which("kdialog")
            if not picker and x11 and find_spec("tkinter") and find_spec("_tkinter"):
                picker = sys.executable
            return shutil.which("xdg-open"), picker
    return None, None


def capabilities():
    opener, picker = _tools()
    return {"open": bool(opener), "choose": bool(picker)}


async def open_directory(root: Path, target="data"):
    """Open only the configured root or its data/ directory."""
    if target not in ("root", "data"):
        raise FQDBError("请选择数据根目录或行情数据目录。")
    path = root.resolve() if target == "root" else safe_path(root, "data")
    if not path.is_dir():
        raise FQDBError("目录不存在。")
    opener, _ = _tools()
    if not opener:
        raise FQDBError("当前工作台未连接可用的桌面文件管理器。")
    try:
        if sys.platform == "win32":
            await asyncio.to_thread(os.startfile, str(path))
            return
        proc = await asyncio.create_subprocess_exec(
            opener,
            str(path),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            code = await asyncio.wait_for(proc.wait(), timeout=1)
        except TimeoutError:
            # Some file managers keep the launcher alive until their window closes.
            return
        if code != 0:
            raise FQDBError("桌面文件管理器未能打开该目录。")
    except OSError as exc:
        raise FQDBError("无法启动桌面文件管理器。") from exc


async def choose_directory(root: Path) -> Path | None:
    """Return a directory chosen on the local desktop, or None on cancellation."""
    _, picker = _tools()
    if not picker:
        raise FQDBError("当前工作台未连接可用的桌面目录选择器。")
    root = root.resolve()
    env = os.environ.copy()
    if sys.platform == "win32":
        env["FQDB_PICKER_START"] = str(root)
        args = ["-NoProfile", "-NonInteractive", "-STA", "-Command", _windows_picker]
    elif sys.platform == "darwin":
        args = ["-e", _apple_picker, str(root)]
    elif picker == sys.executable:
        env["PYTHONIOENCODING"] = "utf-8"
        args = ["-c", _tk_picker, str(root)]
    elif Path(picker).name == "zenity":
        args = ["--file-selection", "--directory", "--filename=" + os.path.join(root, "")]
    else:
        args = ["--getexistingdirectory", str(root)]
    if not _picker.acquire(blocking=False):
        raise FQDBError("已有目录选择窗口打开。")
    try:
        proc = await asyncio.create_subprocess_exec(
            picker,
            *args,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        )
        try:
            payload, _ = await asyncio.wait_for(proc.communicate(), timeout=_timeout)
        except (TimeoutError, asyncio.CancelledError):
            if proc.returncode is None:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
                await proc.wait()
            raise
        if proc.returncode == 1 and Path(picker).name in {"zenity", "kdialog"}:
            return None
        if proc.returncode:
            raise FQDBError("桌面目录选择器未能完成选择。")
        result = payload.removesuffix(b"\r\n" if sys.platform == "win32" else b"\n")
        if not result:
            return None
        path = Path(result.decode("utf-8") if sys.platform == "win32" else os.fsdecode(result))
        if not path.is_absolute() or not path.is_dir():
            raise FQDBError("所选目录不存在。")
        return path.resolve()
    except TimeoutError as exc:
        raise FQDBError("目录选择超时，请重新打开。") from exc
    except OSError as exc:
        raise FQDBError("无法启动桌面目录选择器。") from exc
    finally:
        _picker.release()
