"""The opt-in Windows EasyTier client for a regular FreeQuantDB worker."""

import asyncio
from contextlib import contextmanager
from ipaddress import IPv4Address, IPv4Interface, IPv4Network
import json
import secrets
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from .catalog.magnet import default_catalog_source
from .catalog.remote import source_root
from .config import user_config_path
from .easytier_public import _fetch_public_config
from .easytier_swarm import _route_endpoints
from .easytier_windows_runtime import ensure_runtime
from .util import FQDBError

_LOOPBACK = "127.0.0.1"
_DISABLED_FORWARDS = ()
_SETTING = "easytier_public_enabled"
_ROUTE_INTERVAL = 5
_CONNECTION_LIMIT = 128


def _private_ports():
    with socket.socket() as proxy, socket.socket() as rpc:
        proxy.bind((_LOOPBACK, 0))
        rpc.bind((_LOOPBACK, 0))
        return proxy.getsockname()[1], rpc.getsockname()[1]


def _core_config(profile, subnet, hostname, proxy):
    # The --socks5 CLI shortcut binds to every physical interface.
    def quote(value):
        return json.dumps(value, ensure_ascii=False)

    return "\n".join([
        'instance_name = "fqdb"',
        f"hostname = {quote(hostname)}",
        f"dhcp = {quote(str(subnet))}",
        f'socks5_proxy = "socks5://{_LOOPBACK}:{proxy}"',
        "listeners = []",
        "[network_identity]",
        f"network_name = {quote(profile['network_name'])}",
        f"network_secret = {quote(profile['network_secret'])}",
        *(f"[[peer]]\nuri = {quote(uri)}" for uri in profile["bootstrap"]),
        "[flags]",
        "no_tun = true",
        "private_mode = true",
        "enable_exit_node = false",
        "enable_ipv6 = false",
        "disable_kcp_input = true",
        "disable_quic_input = true",
        'relay_network_whitelist = ""',
        # No-TUN normally forwards unsolicited overlay connections to local
        # services. The inbound drop chain allows only tracked outbound replies.
        "[[acl.acl_v1.chains]]",
        'name = "fqdb-inbound"',
        "chain_type = 1",
        "enabled = true",
        "default_action = 2",
        "[[acl.acl_v1.chains]]",
        'name = "fqdb-outbound"',
        "chain_type = 2",
        "enabled = true",
        "default_action = 2",
        "[[acl.acl_v1.chains.rules]]",
        'name = "fqdb-overlay-tcp"',
        "priority = 1000",
        "enabled = true",
        "action = 1",
        "protocol = 1",
        f"destination_ips = [{quote(str(subnet))}]",
        "stateful = true",
        "[[acl.acl_v1.chains]]",
        'name = "fqdb-forward"',
        "chain_type = 3",
        "enabled = true",
        "default_action = 2",
        "",
    ])


@contextmanager
def _run_core(binary, config, rpc, subnet):
    from ctypes import WinDLL, WinError, byref, sizeof
    from ctypes.wintypes import BOOL, DWORD, HANDLE, LPVOID

    kernel = WinDLL("kernel32", use_last_error=True)
    kernel.CreateJobObjectW.argtypes = (LPVOID, LPVOID)
    kernel.CreateJobObjectW.restype = HANDLE
    kernel.SetInformationJobObject.argtypes = (HANDLE, DWORD, LPVOID, DWORD)
    kernel.SetInformationJobObject.restype = BOOL
    kernel.AssignProcessToJobObject.argtypes = (HANDLE, HANDLE)
    kernel.AssignProcessToJobObject.restype = BOOL
    kernel.CloseHandle.argtypes = (HANDLE,)
    kernel.CloseHandle.restype = BOOL

    from .easytier_windows_job import ExtendedLimitInformation

    job = kernel.CreateJobObjectW(None, None)
    if not job:
        raise WinError()
    process = None
    try:
        limits = ExtendedLimitInformation()
        limits.basic.limit_flags = 0x2000   # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        if not kernel.SetInformationJobObject(job, 9, byref(limits), sizeof(limits)):
            raise WinError()
        process = subprocess.Popen(
            [
                str(binary), "-c", str(config), "--no-listener",
                "--rpc-portal", f"{_LOOPBACK}:{rpc}", "--rpc-portal-whitelist", f"{_LOOPBACK}/32",
                "--disable-upnp", "true", "--disable-env-parsing", "--manual-routes", str(subnet),
                "--console-log-level", "off", "--file-log-level", "off",
            ],
            cwd=binary.parent, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        # subprocess already holds a native process handle. Kill the child
        # explicitly below if it could not join the job.
        if not kernel.AssignProcessToJobObject(job, int(process._handle)):
            raise WinError()
        yield process
    finally:
        kernel.CloseHandle(job)
        if process is not None:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=5)


def _read_routes(binary, rpc):
    try:
        result = subprocess.run(
            [str(binary), "-p", f"{_LOOPBACK}:{rpc}", "-o", "json", "route"],
            cwd=binary.parent,
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            timeout=3, check=True, creationflags=subprocess.CREATE_NO_WINDOW,
        )
        return json.loads(result.stdout)
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


def _local_address(routes, hostname, subnet):
    if not isinstance(routes, list):
        return None
    local = [
        row for row in routes
        if isinstance(row, dict) and row.get("hostname") == hostname and row.get("path_len") == 0
    ]
    if len(local) != 1:
        return None
    try:
        address = IPv4Interface(local[0].get("ipv4", ""))
    except (TypeError, ValueError):
        return None
    if address.network == subnet and address.ip not in (subnet.network_address, subnet.broadcast_address):
        return address.ip
    return None


async def _socks_connect(reader, writer, endpoint):
    writer.write(b"\x05\x01\x00")
    await writer.drain()
    if await reader.readexactly(2) != b"\x05\x00":
        raise OSError("EasyTier rejected the local SOCKS handshake")
    host, port = endpoint
    writer.write(b"\x05\x01\x00\x01" + IPv4Address(host).packed + struct.pack("!H", port))
    await writer.drain()
    version, status, reserved, address_type = await reader.readexactly(4)
    if (version, status, reserved) != (5, 0, 0):
        raise OSError("EasyTier could not connect to the advertised BT port")
    if address_type == 3:
        length = (await reader.readexactly(1))[0]
    elif address_type in (1, 4):
        length = 4 if address_type == 1 else 16
    else:
        raise OSError("EasyTier returned an unsupported SOCKS address")
    await reader.readexactly(length + 2)


async def _copy(source, target):
    while block := await source.read(64 * 1024):
        target.write(block)
        await target.drain()


class _Forwarders:
    """Ephemeral loopback BT peers using one already joined EasyTier process."""

    def __init__(self, proxy):
        self.proxy = proxy
        self.servers = {}
        self.clients = {}

    async def set_routes(self, endpoints):
        closing = []
        for endpoint in self.servers.keys() - set(endpoints):
            server = self.servers.pop(endpoint)
            server.close()
            closing.append(server.wait_closed())
            for task, target in list(self.clients.items()):
                if target == endpoint:
                    task.cancel()
                    closing.append(task)
        await asyncio.gather(*closing, return_exceptions=True)
        for endpoint in endpoints:
            if endpoint not in self.servers:
                self.servers[endpoint] = await asyncio.start_server(
                    lambda reader, writer, target=endpoint: self._accept(reader, writer, target),
                    _LOOPBACK, 0, family=socket.AF_INET,
                )
        return tuple((_LOOPBACK, self.servers[target].sockets[0].getsockname()[1]) for target in endpoints)

    def _accept(self, reader, writer, endpoint):
        if len(self.clients) >= _CONNECTION_LIMIT:
            writer.close()
            return
        task = asyncio.create_task(self._forward(reader, writer, endpoint))
        self.clients[task] = endpoint
        task.add_done_callback(self.clients.pop)

    async def _forward(self, reader, writer, endpoint):
        proxy_writer = None
        pipes = ()
        try:
            async with asyncio.timeout(12):
                proxy_reader, proxy_writer = await asyncio.open_connection(_LOOPBACK, self.proxy)
                await _socks_connect(proxy_reader, proxy_writer, endpoint)
            pipes = (
                asyncio.create_task(_copy(reader, proxy_writer)),
                asyncio.create_task(_copy(proxy_reader, writer)),
            )
            await asyncio.wait(pipes, return_when=asyncio.FIRST_COMPLETED)
        except (OSError, ValueError, asyncio.IncompleteReadError):
            return
        finally:
            for pipe in pipes:
                pipe.cancel()
            await asyncio.gather(*pipes, return_exceptions=True)
            writer.close()
            if proxy_writer is not None:
                proxy_writer.close()


class WindowsPublicEasyTier:
    """Own the setup thread and current peer forwards for one data root."""

    def __init__(self, config, *, supported=True):
        self.config = config
        self.supported = supported and sys.platform == "win32"
        self.lock = threading.RLock()
        self.enabled = self.starting = self.connected = False
        self.error = None
        self.forwards = _DISABLED_FORWARDS
        self.stop = threading.Event()
        self.thread = None

    def restore(self):
        if self.supported and self.config.read().get(_SETTING) is True:
            with self.lock:
                self.enabled = True
                self._start()

    def _start(self):
        if self.thread is not None and self.thread.is_alive() and not self.stop.is_set():
            return
        self.starting = True
        self.error = None
        self.stop = threading.Event()
        self.thread = threading.Thread(
            target=self._worker, args=(self.stop,), daemon=True, name="fqdb-easytier-windows",
        )
        self.thread.start()

    def set_enabled(self, enabled):
        if not self.supported:
            raise FQDBError("一键加入组网当前适用于 Windows 下载端。")
        if type(enabled) is not bool:
            raise FQDBError("组网开关需要布尔值。")
        with self.lock:
            self.config.update(**{_SETTING: enabled})
            self.enabled = enabled
            if enabled:
                self._start()
            else:
                self._disable()
            return self.status()

    def _disable(self):
        self.stop.set()
        self.starting = self.connected = False
        self.error = None
        self.forwards = _DISABLED_FORWARDS

    def close(self):
        with self.lock:
            self._disable()
            thread = self.thread
        if thread is not None:
            thread.join(timeout=5)

    def status(self):
        with self.lock:
            return {
                "supported": self.supported,
                "enabled": self.enabled,
                "starting": self.starting,
                "connected": self.connected,
                "peers": len(self.forwards),
                "error": self.error,
            }

    def endpoints(self):
        with self.lock:
            return self.forwards

    def _update(self, stop, *, connected=False, forwards=_DISABLED_FORWARDS, error=None, starting=False):
        with self.lock:
            if self.stop is stop and not stop.is_set():
                self.connected, self.forwards, self.error, self.starting = connected, forwards, error, starting

    def _worker(self, stop):
        try:
            try:
                profile = _fetch_public_config(source_root(default_catalog_source()))
            except (ValueError, OSError):
                raise FQDBError("读取公开组网配置失败，请稍后重试。") from None
            if not profile.get("ipv4_subnet") or not profile.get("bootstrap"):
                raise FQDBError("公开组网配置缺少网络地址或可用入口。")
            if stop.is_set():
                return
            state = user_config_path().parent
            try:
                core, cli = ensure_runtime(state / "easytier-runtime")
            except (ValueError, OSError):
                raise FQDBError("获取 EasyTier 组件失败，请检查网络后重试。") from None
            if stop.is_set():
                return
            proxy, rpc = _private_ports()
            subnet = IPv4Network(profile["ipv4_subnet"])
            hostname = f"fqdb-win-{secrets.token_hex(8)}"
            with tempfile.TemporaryDirectory(dir=state, prefix="easytier-") as directory:
                config = Path(directory) / "core.toml"
                config.write_text(_core_config(profile, subnet, hostname, proxy), encoding="utf-8")
                with _run_core(core, config, rpc, subnet) as process:
                    asyncio.run(self._discover(stop, process, cli, rpc, proxy, hostname, subnet))
        except FQDBError as exc:
            self._update(stop, error=str(exc))
        except (OSError, ValueError, subprocess.SubprocessError):
            self._update(stop, error="EasyTier 启动或连接失败，请重试。")

    async def _discover(self, stop, process, cli, rpc, proxy, hostname, subnet):
        forwards = _Forwarders(proxy)
        deadline = time.monotonic() + 40
        joined = False
        try:
            while not stop.is_set():
                if process.poll() is not None:
                    raise FQDBError("EasyTier 组件已退出，请重试。")
                routes = await asyncio.to_thread(_read_routes, cli, rpc)
                if stop.is_set():
                    return
                local = _local_address(routes, hostname, subnet)
                # Confirm the loopback SOCKS endpoint belongs to the launched instance
                # before sending any BT data. Keep the live route identity check on refresh.
                listening = False
                if local is not None:
                    try:
                        async with asyncio.timeout(1):
                            reader, writer = await asyncio.open_connection(_LOOPBACK, proxy)
                            try:
                                writer.write(b"\x05\x01\x00")
                                await writer.drain()
                                listening = await reader.readexactly(2) == b"\x05\x00"
                            finally:
                                writer.close()
                    except (OSError, asyncio.IncompleteReadError):
                        pass
                if local is not None and listening:
                    ends = _route_endpoints(routes, subnet, local, hostname)
                    ports = await forwards.set_routes(ends)
                    self._update(stop, connected=True, forwards=ports)
                    joined = True
                else:
                    await forwards.set_routes(())
                    self._update(stop, starting=True)
                    if not joined and time.monotonic() >= deadline:
                        raise FQDBError("连接公开 EasyTier 网络超时，请稍后重试。")
                seconds = _ROUTE_INTERVAL if joined else 1
                until = time.monotonic() + seconds
                while not stop.is_set() and time.monotonic() < until:
                    await asyncio.sleep(0.2)
        finally:
            await forwards.set_routes(())
