"""Optional host-side Unix-socket upgrade helper for Docker deployments (no docker.sock mount)."""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import threading

from filelock import FileLock, Timeout

_VERSION_RE = re.compile(r"^\d+\.\d+\.\d+(?:[-.]?(?:dev|a|alpha|b|beta|rc)[-.]?\d*)?$", re.IGNORECASE)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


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
                "message": f"正在调用宿主机 install.sh 升级至 v{cleaned}…",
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

    def _run(self, version: str, state: dict) -> None:
        file_lock = FileLock(str(self.lock_file), timeout=0)
        try:
            file_lock.acquire()
        except Timeout:
            state["state"] = "failed"
            state["error"] = "升级锁被占用"
            state["finished_at"] = _now()
            self._write_state(state)
            return
        try:
            state["state"] = "installing"
            state["message"] = f"正在拉取并启动 v{version} 镜像…"
            self._write_state(state)
            with self.log_file.open("a", encoding="utf-8") as log:
                log.write(f"\n{_now()} Starting upgrade to v{version}\n")
                log.flush()
                proc = subprocess.run(
                    ["bash", str(self.script_path), "--version", version, str(self.install_dir)],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    check=False,
                    timeout=900,
                )
            if proc.returncode == 0:
                state["state"] = "succeeded"
                state["message"] = f"已升级至 v{version}"
                state["error"] = None
            else:
                state["state"] = "failed"
                state["message"] = "升级失败（已尝试自动回滚）"
                state["error"] = f"install.sh 退出码 {proc.returncode}"
        except Exception as exc:
            state["state"] = "failed"
            state["message"] = "升级执行异常"
            state["error"] = str(exc)
        finally:
            state["finished_at"] = _now()
            self._write_state(state)
            file_lock.release()


async def _serve(updater: HostUpdater, socket_path: Path) -> None:
    stopper = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stopper.set)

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

    socket_path.unlink(missing_ok=True)
    socket_path.parent.mkdir(parents=True, exist_ok=True)
    old_mask = os.umask(0o117)
    try:
        server = await asyncio.start_unix_server(handle, path=str(socket_path))
    finally:
        os.umask(old_mask)
    try:
        socket_path.chmod(0o660)
        async with server:
            await stopper.wait()
    finally:
        server.close()
        await server.wait_closed()
        socket_path.unlink(missing_ok=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--install-dir", type=Path, required=True)
    parser.add_argument("--socket", type=Path, required=True)
    parser.add_argument("--script", type=Path, default=Path(__file__).resolve().parents[1] / "install.sh")
    args = parser.parse_args()
    asyncio.run(_serve(HostUpdater(args.install_dir, args.script), args.socket))


if __name__ == "__main__":
    main()
