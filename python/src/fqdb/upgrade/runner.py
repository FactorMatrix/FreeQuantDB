"""Detached pip upgrade runner with mutual exclusion, health checks, and rollback."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from filelock import FileLock, Timeout

DEFAULT_PYPI_BASE = "https://pypi.org"
_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
_VERSION_RE = re.compile(r"^v?(\d+\.\d+\.\d+(?:[-.]?(?:dev|a|alpha|b|beta|rc)[-.]?\d*)?)$", re.IGNORECASE)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _log(log_file: Path, message: str) -> None:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    with log_file.open("a", encoding="utf-8") as handle:
        handle.write(f"{_now()} [runner] {message}\n")


def _write_progress(progress_file: Path, data: dict) -> None:
    progress_file.parent.mkdir(parents=True, exist_ok=True)
    tmp = progress_file.with_name(f".{progress_file.name}.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, progress_file)


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    if sys.platform.startswith("linux"):
        try:
            stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
            return stat[stat.rfind(")") + 2] != "Z"
        except OSError:
            return False
    return True


def _wait_for_exit(pid: int, timeout: float = 45.0) -> bool:
    if pid <= 0:
        return True
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            return True
        time.sleep(0.2)
    return not _pid_alive(pid)


def _verify_pypi(version: str, pypi_base: str) -> None:
    url = f"{pypi_base.rstrip('/')}/pypi/fqdb/{version}/json"
    req = Request(url, headers={"Accept": "application/json", "User-Agent": f"FreeQuantDB/{version}"})
    try:
        with urlopen(req, timeout=15) as resp:
            if resp.status != 200:
                raise RuntimeError(f"PyPI returned HTTP {resp.status} for fqdb=={version}")
            payload = json.load(resp)
    except (HTTPError, URLError, OSError, ValueError) as exc:
        raise RuntimeError(f"Cannot verify fqdb=={version} on PyPI: {exc}") from exc
    urls = payload.get("urls") or []
    if not isinstance(urls, list) or not any(_SHA256_RE.match(str(u.get("digests", {}).get("sha256", ""))) for u in urls):
        raise RuntimeError(f"PyPI release fqdb=={version} lacks valid sha256 artifact digests")


def _run_pip(python: str, spec: str, *, force: bool = False, extra_args: list[str] | None = None, log_file: Path) -> None:
    cmd = [python, "-m", "pip", "install", "--disable-pip-version-check"]
    if force:
        cmd.append("--force-reinstall")
    else:
        cmd.append("--upgrade")
    if extra_args:
        cmd.extend(extra_args)
    cmd.append(spec)
    _log(log_file, f"Executing: {' '.join(cmd)}")
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False, timeout=600)
    if proc.stdout:
        _log(log_file, proc.stdout.strip()[-4000:])
    if proc.stderr:
        _log(log_file, proc.stderr.strip()[-4000:])
    if proc.returncode != 0:
        raise RuntimeError(f"pip install {spec} failed with exit code {proc.returncode}")


def _restart_service(python: str, root: Path, port: int, log_file: Path) -> dict:
    # Run in a fresh subprocess so the newly installed fqdb package is imported cleanly.
    script = (
        "import json, os, sys; "
        "os.environ['FQDB_AUTOSTART'] = '0'; "
        "from fqdb.service.client import Client; "
        "root, port = sys.argv[1], int(sys.argv[2]); "
        "ep = Client(root).ensure(port=port); "
        "print(json.dumps(ep))"
    )
    cmd = [python, "-c", script, str(root), str(port)]
    _log(log_file, f"Restarting service on port {port}")
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False, timeout=90)
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()[-2000:]
        raise RuntimeError(f"Service restart failed (exit {proc.returncode}): {detail}")
    lines = [ln for ln in proc.stdout.splitlines() if ln.strip()]
    if not lines:
        raise RuntimeError("Service restart produced no endpoint JSON")
    return json.loads(lines[-1])


def _check_health(endpoint: dict, expected_version: str | None, timeout: float = 30.0) -> dict:
    base = str(endpoint["url"]).rstrip("/")
    token = str(endpoint["token"])
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            req = Request(
                f"{base}/api/health",
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            )
            with urlopen(req, timeout=5) as resp:
                data = json.load(resp)
            if resp.status == 200 and data.get("status") == "running":
                actual = data.get("version")
                if expected_version and actual and actual.lstrip("v") != expected_version.lstrip("v"):
                    raise RuntimeError(f"Health check returned version {actual}, expected {expected_version}")
                return data
        except (HTTPError, URLError, OSError, ValueError, RuntimeError) as exc:
            last_error = exc
        time.sleep(0.5)
    raise RuntimeError(f"Health check timed out: {last_error}")


def run_upgrade(
    root: Path,
    *,
    old_pid: int,
    port: int,
    from_version: str,
    target_version: str,
    channel: str = "stable",
    python: str | None = None,
    pypi_base: str | None = None,
    skip_pypi_check: bool = False,
    skip_version_assert: bool = False,
    pip_args: list[str] | None = None,
) -> dict:
    if not _VERSION_RE.match(from_version) or not _VERSION_RE.match(target_version):
        raise ValueError(f"Invalid version strings: {from_version!r} -> {target_version!r}")
    root = root.expanduser().resolve()
    python_exe = python or sys.executable
    state_dir = root / ".state" / "state"
    log_file = root / ".state" / "logs" / "upgrade.log"
    progress_file = state_dir / "upgrade.json"
    lock_file = state_dir / "upgrade.lock"
    state_dir.mkdir(parents=True, exist_ok=True)
    log_file.parent.mkdir(parents=True, exist_ok=True)

    lock = FileLock(str(lock_file), timeout=15)
    try:
        lock.acquire()
    except Timeout as exc:
        _log(log_file, f"Could not acquire upgrade lock: {exc}")
        raise RuntimeError("Another upgrade is already running") from exc

    progress = {
        "state": "stopping",
        "from_version": from_version.lstrip("v"),
        "target_version": target_version.lstrip("v"),
        "channel": channel,
        "helper_pid": os.getpid(),
        "started_at": _now(),
        "finished_at": None,
        "message": "正在等待旧服务安全退出…",
        "error": None,
        "rollback_attempted": False,
        "rollback_succeeded": None,
    }
    _write_progress(progress_file, progress)
    _log(log_file, f"Upgrade runner pid={os.getpid()} started: {from_version} -> {target_version} (old_pid={old_pid})")

    def set_stage(state: str, message: str, **extra) -> None:
        progress["state"] = state
        progress["message"] = message
        progress.update(extra)
        _write_progress(progress_file, progress)
        _log(log_file, f"[{state}] {message}")

    try:
        try:
            if not _wait_for_exit(old_pid, timeout=45.0):
                raise RuntimeError(f"Previous service pid={old_pid} did not exit within 45s")

            if not skip_pypi_check:
                set_stage("verifying", f"正在校验目标版本 fqdb=={target_version} …")
                _verify_pypi(target_version.lstrip("v"), pypi_base or os.environ.get("FQDB_PYPI_BASE") or DEFAULT_PYPI_BASE)

            set_stage("installing", f"正在安装 fqdb=={target_version} …")
            _run_pip(python_exe, f"fqdb=={target_version.lstrip('v')}", extra_args=pip_args, log_file=log_file)

            set_stage("restarting", "正在重启 FreeQuantDB 服务…")
            endpoint = _restart_service(python_exe, root, port, log_file)

            set_stage("verifying_health", f"正在校验新版本 v{target_version} 健康状态…")
            _check_health(endpoint, None if skip_version_assert else target_version)

            set_stage("succeeded", f"已成功升级至 v{target_version.lstrip('v')}", finished_at=_now(), error=None)
            return progress
        except Exception as exc:
            error_message = str(exc)
            _log(log_file, f"Upgrade failed: {error_message}")
            set_stage(
                "rolling_back",
                f"升级失败，正在自动回滚至 v{from_version.lstrip('v')}…",
                error=error_message,
                rollback_attempted=True,
            )
            rollback_ok = False
            try:
                _run_pip(
                    python_exe,
                    f"fqdb=={from_version.lstrip('v')}",
                    force=True,
                    extra_args=pip_args,
                    log_file=log_file,
                )
                endpoint = _restart_service(python_exe, root, port, log_file)
                _check_health(endpoint, None if skip_version_assert else from_version)
                rollback_ok = True
                _log(log_file, f"Rollback to v{from_version.lstrip('v')} succeeded")
            except Exception as rb_exc:
                _log(log_file, f"Rollback failed: {rb_exc}")
                error_message = f"{error_message}；回滚失败：{rb_exc}"
            set_stage(
                "failed",
                f"升级失败，已自动回滚至 v{from_version.lstrip('v')}" if rollback_ok else "升级及回滚均失败，请查看升级日志",
                error=error_message,
                rollback_attempted=True,
                rollback_succeeded=rollback_ok,
                finished_at=_now(),
            )
            return progress
    finally:
        lock.release()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--pid", type=int, default=0)
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--from-version", required=True)
    parser.add_argument("--target-version", required=True)
    parser.add_argument("--channel", choices=["stable", "beta"], default="stable")
    parser.add_argument("--skip-pypi-check", action="store_true")
    parser.add_argument("--skip-version-assert", action="store_true")
    parser.add_argument("--pip-arg", action="append", default=[])
    args = parser.parse_args(argv)
    result = run_upgrade(
        args.root,
        old_pid=args.pid,
        port=args.port,
        from_version=args.from_version,
        target_version=args.target_version,
        channel=args.channel,
        skip_pypi_check=args.skip_pypi_check,
        skip_version_assert=args.skip_version_assert,
        pip_args=args.pip_arg or None,
    )
    return 0 if result["state"] == "succeeded" else 1


if __name__ == "__main__":
    raise SystemExit(main())
