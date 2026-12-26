"""Optional host-side Unix-socket upgrade helper for Docker deployments (stdlib-only, no docker.sock mount)."""

from __future__ import annotations

import argparse
import asyncio
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import threading
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows fallback
    fcntl = None  # type: ignore[assignment]

_VERSION_RE = re.compile(r"^\d+\.\d+\.\d+(?:[-.]?(?:dev|a|alpha|b|beta|rc)[-.]?\d*)?$", re.IGNORECASE)
DEFAULT_RAW_BASE = "https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


@contextmanager
def _nonblocking_file_lock(lock_path: Path):
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = lock_path.open("a+", encoding="utf-8")
    try:
        if fcntl is not None:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise TimeoutError("Lock already held") from exc
        yield handle
    finally:
        if fcntl is not None:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
        handle.close()


class HostUpdater:
    def __init__(self, install_dir: Path, script_path: Path):
        self.install_dir = install_dir.expanduser().resolve()
        self.script_path = script_path.expanduser().resolve()
        self.state_file = self.install_dir / ".fqdb-upgrade.json"
        self.lock_file = self.install_dir / ".fqdb-upgrade.lock"
        self.log_file = self.install_dir / ".fqdb-upgrade.log"
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None

    def status(self) -> dict:
        if self.state_file.is_file():
            try:
                return json.loads(self.state_file.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                pass
        return {"state": "idle", "message": "宿主机升级助手就绪"}

    def start(self, version: str, channel: str = "stable") -> dict:
        cleaned = version.strip().lstrip("v")
        if not _VERSION_RE.match(cleaned):
            return {"state": "failed", "error": f"Invalid version: {version}"}
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return {"state": "installing", "message": "宿主机升级正在进行中"}
            state = {
                "state": "starting",
                "target_version": cleaned,
                "channel": channel,
                "started_at": _now(),
                "finished_at": None,
                "message": f"正在调用宿主机升级脚本升级至 v{cleaned}…",
                "error": None,
            }
            self._write_state(state)
            self._thread = threading.Thread(target=self._run, args=(cleaned, state), daemon=True)
            self._thread.start()
            return state

    def _write_state(self, state: dict) -> None:
        self.install_dir.mkdir(parents=True, exist_ok=True)
        tmp = self.state_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, self.state_file)

    def _resolve_installer(self, version: str, log) -> tuple[Path, Path | None]:
        raw_base = os.environ.get("FQDB_RAW_BASE", DEFAULT_RAW_BASE).rstrip("/")
        url = f"{raw_base}/v{version}/install.sh"
        try:
            req = Request(url, headers={"User-Agent": f"FreeQuantDB-HostUpdater/{version}"})
            with urlopen(req, timeout=15) as resp:
                content = resp.read(512 * 1024).decode("utf-8")
            if resp.status == 200 and content.startswith("#!/usr/bin/env bash") and "main()" in content:
                fd, tmp_name = tempfile.mkstemp(prefix=".fqdb-install-", suffix=".sh", dir=str(self.install_dir))
                os.close(fd)
                tmp_path = Path(tmp_name)
                tmp_path.write_text(content, encoding="utf-8")
                tmp_path.chmod(0o700)
                return tmp_path, tmp_path
        except (HTTPError, URLError, OSError, UnicodeDecodeError) as exc:
            log.write(f"{_now()} Remote install.sh fetch skipped ({exc}); using local {self.script_path}\n")
        return self.script_path, None

    def _run(self, version: str, state: dict) -> None:
        try:
            with _nonblocking_file_lock(self.lock_file):
                state["state"] = "installing"
                state["message"] = f"正在拉取并启动 v{version} 容器镜像…"
                self._write_state(state)
                temp_script: Path | None = None
                try:
                    with self.log_file.open("a", encoding="utf-8") as log:
                        log.write(f"\n{_now()} Starting upgrade to v{version}\n")
                        installer, temp_script = self._resolve_installer(version, log)
                        if not installer.is_file():
                            raise FileNotFoundError(f"找不到安装脚本：{installer}")
                        log.flush()
                        env = {**os.environ, "FQDB_DISABLE_HOST_UPDATER": "1"}
                        proc = subprocess.run(
                            ["bash", str(installer), "--version", version, str(self.install_dir)],
                            stdout=log,
                            stderr=subprocess.STDOUT,
                            env=env,
                            check=False,
                            timeout=900,
                        )
                finally:
                    if temp_script is not None:
                        temp_script.unlink(missing_ok=True)
                if proc.returncode == 0:
                    state["state"] = "succeeded"
                    state["message"] = f"已升级至 v{version}"
                    state["error"] = None
                else:
                    state["state"] = "failed"
                    state["message"] = "升级失败（已尝试自动回滚）"
                    state["error"] = f"install.sh 退出码 {proc.returncode}"
        except TimeoutError:
            state["state"] = "failed"
            state["error"] = "升级锁被占用"
        except Exception as exc:
            state["state"] = "failed"
            state["message"] = "升级执行异常"
            state["error"] = str(exc)
        finally:
            state["finished_at"] = _now()
            self._write_state(state)


async def _serve(updater: HostUpdater, socket_path: Path) -> None:
    stopper = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stopper.set)
        except NotImplementedError:
            pass

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            raw = await asyncio.wait_for(reader.readline(), timeout=10)
            if not raw or len(raw) > 8192:
                return
            req = json.loads(raw.decode("utf-8"))
            action = req.get("action")
            if action == "status":
                resp = updater.status()
            elif action == "upgrade":
                resp = updater.start(str(req.get("version", "")), str(req.get("channel", "stable")))
            else:
                resp = {"state": "failed", "error": f"Unknown action: {action}"}
            writer.write((json.dumps(resp, ensure_ascii=False) + "\n").encode("utf-8"))
            await asyncio.wait_for(writer.drain(), timeout=10)
        except (OSError, ValueError, asyncio.TimeoutError):
            pass
        finally:
            writer.close()

    socket_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        socket_path.parent.chmod(0o755)
    except OSError:
        pass
    socket_path.unlink(missing_ok=True)
    old_mask = os.umask(0o111)
    try:
        server = await asyncio.start_unix_server(handle, path=str(socket_path))
    finally:
        os.umask(old_mask)
    try:
        # Container runs as uid 10001 (fqdb); allow local bind-mounted socket access.
        socket_path.chmod(0o666)
        async with server:
            await stopper.wait()
    finally:
        server.close()
        await server.wait_closed()
        socket_path.unlink(missing_ok=True)


def _ensure_daemon(install_dir: Path, socket_path: Path, script_path: Path) -> int:
    socket_path = socket_path.expanduser().resolve()
    pid_lock = socket_path.parent / "updater.pid"
    try:
        with _nonblocking_file_lock(pid_lock):
            pass
    except TimeoutError:
        # Already running and holding the daemon lock.
        return 0
    log_path = install_dir.expanduser().resolve() / ".fqdb-upgrade.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("ab") as out:
        subprocess.Popen(
            [
                sys.executable,
                str(Path(__file__).resolve()),
                "--install-dir", str(install_dir),
                "--socket", str(socket_path),
                "--script", str(script_path),
                "--hold-pid-lock", str(pid_lock),
            ],
            stdin=subprocess.DEVNULL,
            stdout=out,
            stderr=out,
            start_new_session=True,
            close_fds=True,
        )
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--install-dir", type=Path, required=True)
    parser.add_argument("--socket", type=Path, required=True)
    parser.add_argument("--script", type=Path, default=Path(__file__).resolve().parents[1] / "install.sh")
    parser.add_argument("--ensure-daemon", action="store_true")
    parser.add_argument("--hold-pid-lock", type=Path, default=None)
    args = parser.parse_args()
    if args.ensure_daemon:
        raise SystemExit(_ensure_daemon(args.install_dir, args.socket, args.script))
    if args.hold_pid_lock is not None:
        try:
            with _nonblocking_file_lock(args.hold_pid_lock) as lock_handle:
                lock_handle.seek(0)
                lock_handle.truncate()
                lock_handle.write(f"{os.getpid()}\n")
                lock_handle.flush()
                asyncio.run(_serve(HostUpdater(args.install_dir, args.script), args.socket))
        except TimeoutError:
            return
        return
    asyncio.run(_serve(HostUpdater(args.install_dir, args.script), args.socket))


if __name__ == "__main__":
    main()
