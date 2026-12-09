"""Run private, no-TUN EasyTier seeds beside the existing local BT owner."""

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import lru_cache
from ipaddress import IPv4Interface, IPv4Network
import re
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from .profile import load_native_host, native_host_directory
from .windows import (
    _LOOPBACK, _cli_json, _copy, _core_config, _private_ports,
    _read_routes, _run_core, _runtime_binaries,
)
from fqdb.backend.spring import manage
from fqdb.util import FQDBError


@lru_cache(maxsize=64, typed=True)
def _check_target(host, port):
    manage("overlay.loopback_target", {"host": host, "port": port})


def _target_address(target):
    endpoint = target()
    if endpoint is None:
        return None
    host, port = endpoint
    _check_target(host, port)
    return host, port


class _Bridge:
    def __init__(self, target, stop):
        self.target = target
        self.stop = stop
        self.accepting = False
        self.clients = {}
        self.port = None

    async def connect(self):
        address = _target_address(self.target)
        if address is None or self.stop.is_set() or address[1] == self.port:
            raise OSError("No active local BT listener")
        reader, writer = await asyncio.wait_for(asyncio.open_connection(*address), timeout=3)
        try:
            if _target_address(self.target) != address:
                raise OSError("The local BT listener changed")
        except (OSError, FQDBError):
            writer.close()
            raise
        return reader, writer

    async def ready(self):
        try:
            _, writer = await self.connect()
            writer.close()
            return True
        except OSError:
            return False

    def accept(self, reader, writer):
        if not self.accepting or self.stop.is_set() or len(self.clients) >= 128:
            writer.close()
            return
        task = asyncio.create_task(self.forward(reader, writer))
        self.clients[task] = writer
        task.add_done_callback(self._release)

    def _release(self, task):
        writer = self.clients.pop(task, None)
        if writer is not None:
            writer.close()

    async def forward(self, reader, writer):
        bt_writer = None
        pipes = ()
        try:
            bt_reader, bt_writer = await self.connect()
            pipes = (
                asyncio.create_task(_copy(reader, bt_writer)),
                asyncio.create_task(_copy(bt_reader, writer)),
            )
            await asyncio.wait(pipes, return_when=asyncio.FIRST_COMPLETED)
        except (OSError, FQDBError):
            pass
        finally:
            for pipe in pipes:
                pipe.cancel()
            try:
                await asyncio.gather(*pipes, return_exceptions=True)
            finally:
                if bt_writer is not None:
                    bt_writer.close()

    async def pause(self):
        self.accepting = False
        active = tuple(self.clients)
        for client in active:
            client.cancel()
        await asyncio.gather(*active, return_exceptions=True)
        # A finished task's callback can still be queued on the event loop.
        for client in active:
            self._release(client)


@dataclass
class _Host:
    id: str
    network_name: str | None = None
    stop: threading.Event = field(default_factory=threading.Event)
    commands: threading.Lock = field(default_factory=threading.Lock)
    thread: threading.Thread | None = None
    state: str = "starting"
    virtual_ip: str | None = None
    port: int | None = None
    error: str | None = None
    connected_peers: int | None = None
    control: tuple | None = None

    def status(self):
        return {key: getattr(self, key) for key in (
            "id", "network_name", "state", "virtual_ip", "port", "error", "connected_peers",
        )}


class EasyTierHosts:
    def __init__(self, config, target, *, supported=True):
        self.config = config
        self.target = target
        self.supported = supported and sys.platform in ("linux", "win32")
        self.lock = threading.RLock()
        self.hosts = {}
        self.closing = False

    def status(self, identity=None):
        with self.lock:
            if identity is None:
                return [host.status() for host in self.hosts.values()]
            host = self.hosts.get(identity)
            if host is not None:
                return host.status()
            return _Host(identity, state="stopped").status()

    def _transition(self, action, host):
        return manage("network.host", {
            "action": action, "supported": self.supported, "closing": self.closing,
            "known": host is not None, "alive": host is not None and host.thread.is_alive(),
        })

    def start(self, identity):
        with self.lock:
            current = self.hosts.get(identity)
            if self._transition("start", current) == "none":
                return current.status()
            profile = load_native_host(self.config, identity)
            directory = native_host_directory(self.config, identity)
            host = _Host(identity, profile["network_name"])
            host.thread = threading.Thread(target=self._worker, args=(host, profile, directory), daemon=True,
                                           name="fqdb-easytier-host")
            self.hosts[identity] = host
            host.thread.start()
            return host.status()

    def stop(self, identity):
        with self.lock:
            host = self.hosts.get(identity)
            action = self._transition("stop", host)
            if action == "signal":
                host.stop.set()
                self._update(host, "stopping")
            elif action == "mark_stopped":
                self._update(host, "stopped")
            return self.status(identity)

    def has_work(self):
        with self.lock:
            return any(host.thread.is_alive() for host in self.hosts.values())

    def close(self):
        with self.lock:
            self.closing = True
            threads = []
            for host in self.hosts.values():
                host.stop.set()
                if host.thread.is_alive():
                    self._update(host, "stopping")
                    threads.append(host.thread)
        deadline = time.monotonic() + 7
        for thread in threads:
            thread.join(timeout=max(0, deadline - time.monotonic()))

    def _update(self, host, state, *, ip=None, port=None, error=None, peers=None, control=None):
        with self.lock:
            if host.stop.is_set() and state in ("starting", "online"):
                return
            host.state, host.virtual_ip, host.port = state, ip, port
            host.error, host.connected_peers, host.control = error, peers, control

    def _worker(self, host, profile, directory):
        error = None
        try:
            asyncio.run(self._serve(host, profile, directory))
        except FQDBError as exc:
            error = str(exc)
        except (OSError, ValueError, subprocess.SubprocessError):
            error = "EasyTier 本机组网启动或连接失败。"
        if host.stop.is_set() or error is None:
            self._update(host, "stopped")
        else:
            self._update(host, "error", error=error)

    async def _serve(self, host, profile, directory):
        core, cli = await asyncio.to_thread(_runtime_binaries)
        if host.stop.is_set():
            return
        subnet = IPv4Network(profile["ipv4_subnet"])
        address = IPv4Interface(profile["virtual_ip"]).ip
        credential_file = self._credential_file(directory) if profile["auth_mode"] == "credential" else None
        bridge = _Bridge(self.target, host.stop)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            if sys.platform == "win32":
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            sock.bind((_LOOPBACK, 0))
            bridge.port = sock.getsockname()[1]
            server = await asyncio.start_server(bridge.accept, sock=sock)
            async with server:
                while not host.stop.is_set():
                    self.config.check_available()
                    self._update(host, "starting")
                    port = bridge.port if await bridge.ready() else None
                    # EasyTier truncates longer hostnames before reporting them.
                    hostname = f"fqdb-bt-v1-{port}" if port is not None else f"fqdb-host-{host.id[:16]}"
                    _, rpc = _private_ports()
                    with tempfile.TemporaryDirectory(dir=directory, prefix="core-") as staging:
                        config = Path(staging) / "core.toml"
                        config.write_text(_core_config(profile, subnet, hostname, None, seed_port=port,
                                                       credential_file=credential_file), encoding="utf-8")
                        with _run_core(core, config, rpc, subnet) as process:
                            try:
                                await self._monitor(host, bridge, profile, subnet, address, port, hostname, cli, rpc, process)
                            finally:
                                # Finish any credential operation against this exact
                                # instance before releasing its loopback management port.
                                with host.commands:
                                    self._update(host, "stopping" if host.stop.is_set() else "starting")
                                await bridge.pause()

    async def _monitor(self, host, bridge, profile, subnet, address, port, hostname, cli, rpc, process):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 45
        while not host.stop.is_set():
            self.config.check_available()
            if process.poll() is not None:
                raise FQDBError("EasyTier 组件已退出，请检查本机组网配置后重试。")
            if (port is not None) != await bridge.ready():
                return  # Rebuild the isolated core with or without its single BT ingress rule.
            routes = await asyncio.to_thread(_read_routes, cli, rpc)
            observation = await asyncio.to_thread(manage, "overlay.host_state", {
                "routes": routes, "hostname": hostname, "subnet": str(subnet), "expected": str(address),
                "expired": loop.time() >= deadline,
            })
            if host.stop.is_set():
                return
            if observation["state"] == "online":
                bridge.accepting = port is not None
                control = (cli, rpc, process) if profile["auth_mode"] == "credential" else None
                self._update(host, "online", ip=str(address), port=port, peers=observation["peers"], control=control)
                deadline = loop.time() + 45
            else:
                await bridge.pause()
                self._update(host, "starting")
                if observation.get("error"):
                    raise FQDBError(observation["error"])
            until = loop.time() + observation["interval"]
            while not host.stop.is_set() and loop.time() < until:
                await asyncio.sleep(0.2)

    @staticmethod
    def _credential_file(directory):
        path = directory / "credentials.json"
        try:
            info = path.lstat()
        except FileNotFoundError:
            return path
        if not stat.S_ISREG(info.st_mode) or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            raise FQDBError("凭据库必须是组网专用目录下的常规文件。")
        return path

    def _credential_command(self, identity, *args):
        with self.lock:
            host = self.hosts.get(identity)
        if host is None:
            raise FQDBError("请先启动使用独立凭据的自建组网。")
        with host.commands:
            with self.lock:
                control = host.control
                if host.state != "online" or control is None or host.stop.is_set():
                    raise FQDBError("请先启动使用独立凭据的自建组网。")
            cli, rpc, process = control
            if process.poll() is not None:
                raise FQDBError("EasyTier 组网已关闭。")
            try:
                result = _cli_json(cli, rpc, "credential", *args)
            except (OSError, ValueError, subprocess.SubprocessError):
                raise FQDBError("无法完成本机 EasyTier 凭据操作。") from None
            if not isinstance(result, dict):
                raise FQDBError("EasyTier 凭据响应格式无效。")
            return result

    @staticmethod
    def _credential_summary(row):
        summary = {"id": row["credential_id"]}
        expiry = row.get("expiry_unix")
        # Protobuf JSON sends a signed 64-bit timestamp as a decimal string.
        if isinstance(expiry, str) and re.fullmatch(r"[0-9]{1,19}", expiry):
            expiry = int(expiry)
        if type(expiry) is int and expiry > 0:
            try:
                summary["expires_at"] = datetime.fromtimestamp(expiry, timezone.utc).isoformat()
            except (OverflowError, OSError, ValueError):
                pass
        if type(row.get("reusable")) is bool:
            summary["reusable"] = row["reusable"]
        return summary

    def list_credentials(self, identity):
        result = self._credential_command(identity, "list")
        rows = result.get("credentials", [])
        if not isinstance(rows, list):
            raise FQDBError("EasyTier 凭据响应格式无效。")
        return [self._credential_summary(row) for row in rows
                if isinstance(row, dict) and isinstance(row.get("credential_id"), str)]

    def issue_credential(self, identity, ttl, reusable):
        if type(ttl) is not int or ttl <= 0 or type(reusable) is not bool:
            raise FQDBError("入网凭据有效期必须是正整数秒数。")
        result = self._credential_command(identity, "generate", "--ttl", str(ttl), "--reusable", str(reusable).lower())
        if any(not isinstance(result.get(key), str) or not result[key] for key in ("credential_id", "credential_secret")):
            raise FQDBError("EasyTier 凭据响应格式无效。")
        return self._credential_summary(result) | {"credential": result["credential_secret"], "reusable": reusable}

    def revoke_credential(self, identity, credential_id):
        if not isinstance(credential_id, str) or not re.fullmatch(r"[0-9a-fA-F-]{1,64}", credential_id):
            raise FQDBError("入网凭据编号无效。")
        result = self._credential_command(identity, "revoke", "--", credential_id)
        return result.get("success") is True
