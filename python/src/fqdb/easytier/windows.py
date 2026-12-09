"""The opt-in EasyTier client for a regular FreeQuantDB worker."""

import asyncio
from contextlib import contextmanager
import errno
from ipaddress import IPv4Address, IPv4Interface, IPv4Network
import json
import os
import secrets
import shutil
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from fqdb.backend.spring import manage
from fqdb.catalog.magnet import default_catalog_source
from fqdb.catalog.remote import source_root
from fqdb.config import user_config_path
from .public import _fetch_public_config
from .swarm import _route_endpoints
from .windows_profiles import get_profile, load_profile
from .windows_runtime import ensure_linux_runtime, ensure_runtime
from fqdb.util import FQDBError, now

_LOOPBACK = "127.0.0.1"
_DISABLED_FORWARDS = ()
_SETTING = "easytier_public_enabled"
_PROFILE_SETTING = "easytier_profile_id"
_PUBLIC_PROFILE = "public"
_ROUTE_INTERVAL = 5
_CONNECTION_LIMIT = 128


def _private_ports():
    with socket.socket() as proxy, socket.socket() as rpc:
        proxy.bind((_LOOPBACK, 0))
        rpc.bind((_LOOPBACK, 0))
        return proxy.getsockname()[1], rpc.getsockname()[1]


def _core_config(profile, subnet, hostname, proxy, *, seed_port=None, credential_file=None):
    # The --socks5 CLI shortcut binds to every physical interface.
    def quote(value):
        return json.dumps(value, ensure_ascii=False)

    address = (
        ["dhcp = false", f"ipv4 = {quote(profile['virtual_ip'])}"]
        if profile.get("virtual_ip") else [f"dhcp = {quote(str(subnet))}"]
    )
    if profile.get("auth_mode") == "credential" and seed_port is None and credential_file is None:
        authentication = ["[secure_mode]", "enabled = true", f"local_private_key = {quote(profile['credential'])}"]
    else:
        authentication = [f"network_secret = {quote(profile['network_secret'])}"]
        if profile.get("auth_mode") == "credential":
            if credential_file is None:
                raise FQDBError("独立入网凭据的组网主机需要专用凭据库。")
            authentication.extend(["[secure_mode]", "enabled = true"])
    inbound = []
    if seed_port is not None:
        if type(seed_port) is not int or not 1 <= seed_port <= 65535:
            raise FQDBError("做种端口无效。")
        address_ip = IPv4Interface(profile["virtual_ip"]).ip
        seed_ip = quote(f"{address_ip}/32")
        inbound = [
            "[[acl.acl_v1.chains.rules]]", 'name = "fqdb-seed-tcp"',
            "priority = 1000", "enabled = true", "action = 1", "protocol = 1",
            f'source_ips = [{quote(str(subnet))}]', f"destination_ips = [{seed_ip}]",
            f'ports = ["{seed_port}"]',
        ]
    allow_outbound = [
        "[[acl.acl_v1.chains.rules]]", 'name = "fqdb-overlay-tcp"',
        "priority = 1000", "enabled = true", "action = 1", "protocol = 1",
        f"destination_ips = [{quote(str(subnet))}]", "stateful = true",
    ] if seed_port is not None or proxy is not None else []
    return "\n".join([
        'instance_name = "fqdb"',
        f"hostname = {quote(hostname)}",
        *address,
        *([f'socks5_proxy = "socks5://{_LOOPBACK}:{proxy}"'] if proxy is not None else []),
        *([f"credential_file = {quote(str(credential_file))}"] if credential_file is not None else []),
        "listeners = []",
        "[network_identity]",
        f"network_name = {quote(profile['network_name'])}",
        *authentication,
        *(f"[[peer]]\nuri = {quote(uri)}" for uri in profile["bootstrap"]),
        "[flags]",
        "no_tun = true",
        "private_mode = true",
        "bind_device = false",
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
        *inbound,
        "[[acl.acl_v1.chains]]",
        'name = "fqdb-outbound"',
        "chain_type = 2",
        "enabled = true",
        "default_action = 2",
        *allow_outbound,
        "[[acl.acl_v1.chains]]",
        'name = "fqdb-forward"',
        "chain_type = 3",
        "enabled = true",
        "default_action = 2",
        "",
    ])


@contextmanager
def _run_windows_core(args):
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

    from .windows_job import ExtendedLimitInformation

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
            args, cwd=Path(args[0]).parent, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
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


_LINUX_CORE_START = """
import ctypes, os, signal, sys
prctl = ctypes.CDLL(None).prctl
prctl.argtypes = (ctypes.c_int, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong)
if prctl(1, signal.SIGKILL, 0, 0, 0) != 0 or os.getppid() != int(sys.argv[1]):
    sys.exit(1)
os.execv(sys.argv[2], sys.argv[2:])
"""


@contextmanager
def _run_core(binary, config, rpc, subnet):
    args = [
        str(binary), "-c", str(config), "--no-listener",
        "--rpc-portal", f"{_LOOPBACK}:{rpc}", "--rpc-portal-whitelist", f"{_LOOPBACK}/32",
        "--disable-upnp", "true", "--disable-env-parsing", "--manual-routes", str(subnet),
        "--console-log-level", "off", "--file-log-level", "off",
    ]
    if sys.platform == "win32":
        with _run_windows_core(args) as process:
            yield process
        return
    # The bridge port must not remain advertised if the supervisor disappears.
    with subprocess.Popen(
        [sys.executable, "-IS", "-c", _LINUX_CORE_START, str(os.getpid()), *args],
        cwd=config.parent, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        start_new_session=True,
    ) as process:
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def _runtime_binaries():
    cache = user_config_path().parent / "easytier-runtime"
    if sys.platform == "win32":
        return ensure_runtime(cache)

    from .supervisor import _CREDENTIAL_CORE_BUILD

    binaries = []
    try:
        for name in ("easytier-core", "easytier-cli"):
            found = shutil.which(name)
            if found is None:
                raise OSError("Binary missing")
            binary = Path(found).resolve(strict=True)
            # Linux clears a child-death signal when executing a privileged file.
            if binary.stat().st_mode & (stat.S_ISUID | stat.S_ISGID):
                raise OSError("Privileged runtime executable")
            try:
                if os.getxattr(binary, "security.capability"):
                    raise FQDBError("请使用未授予额外权限的 EasyTier 官方运行文件。")
            except OSError as exc:
                if exc.errno not in (errno.ENODATA, errno.ENOTSUP):
                    raise
            result = subprocess.run(
                [str(binary), "--version"], capture_output=True, timeout=5, check=True,
            )
            if result.stdout.strip() != f"{name} {_CREDENTIAL_CORE_BUILD}".encode():
                raise OSError("Unsupported EasyTier version")
            binaries.append(binary)
    except (OSError, subprocess.SubprocessError):
        return ensure_linux_runtime(cache)
    return tuple(binaries)


def _cli_json(binary, rpc, *args):
    result = subprocess.run(
        [str(binary), "-p", f"{_LOOPBACK}:{rpc}", "-o", "json", *args],
        cwd=binary.parent, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        timeout=3, check=True, creationflags=subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0,
    )
    return json.loads(result.stdout)


def _read_routes(binary, rpc):
    try:
        return _cli_json(binary, rpc, "route")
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


def _seed_nodes(routes, subnet, local, hostname, peer_endpoint):
    """Summarize the same route snapshot used to permit local BT forwarding."""
    detected = _route_endpoints(routes, subnet, local, hostname)
    endpoints = (peer_endpoint,) if peer_endpoint is not None else detected
    if not endpoints or not isinstance(routes, list):
        return ()
    requested = dict(endpoints)
    nodes = {}
    for route in routes:
        if not isinstance(route, dict) or route.get("hostname") == hostname:
            continue
        hops = route.get("path_len")
        if type(hops) is not int or not 1 <= hops <= 2**31 - 1:
            continue
        try:
            address = IPv4Interface(route.get("ipv4", ""))
        except (ValueError, TypeError):
            continue
        ip = str(address.ip)
        port = requested.get(ip)
        if port is None or address.network != subnet or address.ip in (local, subnet.network_address, subnet.broadcast_address):
            continue
        if peer_endpoint is None and route.get("hostname") != f"fqdb-bt-v1-{port}":
            continue
        if ip in nodes and nodes[ip]["hops"] <= hops:
            continue
        # The pinned CLI measures the next hop only. This is the end peer
        # for a direct route, and a relay for a longer route.
        measured = route.get("next_hop_lat")
        latency = measured if hops == 1 and type(measured) in (float, int) and 0 < measured <= 60_000 else None
        nodes[ip] = {"ip": ip, "port": port, "hops": hops, "latency_ms": latency}
    return tuple(nodes[ip] for ip, _ in endpoints if ip in nodes)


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
        self.active_clients = set()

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
        client = asyncio.current_task()
        try:
            async with asyncio.timeout(12):
                proxy_reader, proxy_writer = await asyncio.open_connection(_LOOPBACK, self.proxy)
                await _socks_connect(proxy_reader, proxy_writer, endpoint)
            self.active_clients.add(client)
            pipes = (
                asyncio.create_task(_copy(reader, proxy_writer)),
                asyncio.create_task(_copy(proxy_reader, writer)),
            )
            await asyncio.wait(pipes, return_when=asyncio.FIRST_COMPLETED)
        except (OSError, ValueError, asyncio.IncompleteReadError):
            return
        finally:
            self.active_clients.discard(client)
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
        self.supported = supported and sys.platform in ("linux", "win32")
        self.lock = threading.RLock()
        self.enabled = self.starting = self.waiting = self.connected = False
        self.profile_id = _PUBLIC_PROFILE
        self.error = None
        self.forwards = _DISABLED_FORWARDS
        self.network_name = self.virtual_ip = self.updated_at = None
        self.seed_nodes = ()
        self.stop = threading.Event()
        self.pending = None
        self.thread = None

    def restore(self):
        if not self.supported:
            return
        settings = self.config.read()
        with self.lock:
            self.profile_id = settings.get(_PROFILE_SETTING, _PUBLIC_PROFILE)
            if settings.get(_SETTING) is True:
                self.enabled = True
                self._start(None)

    def _start(self, profile):
        self._disable()
        self.starting = True
        self.stop = threading.Event()
        self.pending = (self.stop, self.profile_id, profile)
        if self.thread is None or not self.thread.is_alive():
            self.thread = threading.Thread(target=self._run_pending, daemon=True, name="fqdb-easytier-client")
            self.thread.start()

    def _run_pending(self):
        while True:
            with self.lock:
                pending = self.pending
                self.pending = None
                if pending is None:
                    self.thread = None
                    return
            if not pending[0].is_set():
                # Wait for the previous core and its forwards to close before
                # launching another. Repeated switches retain only the latest.
                self._worker(*pending)

    def set_enabled(self, enabled, profile_id=None):
        with self.lock:
            plan = manage("network.client", {
                "supported": self.supported, "enable": enabled, "requestedProfile": profile_id,
                "currentProfile": self.profile_id, "enabled": self.enabled,
                "active": self.starting or self.waiting or self.connected,
            })
            if plan["action"] == "none":
                return self.status()
            selected = plan["profile"]
            profile = load_profile(self.config, selected) if plan["profileRead"] == "load" else None
            if plan["profileRead"] == "check":
                get_profile(self.config, selected)
            self.config.update(**{_SETTING: enabled, _PROFILE_SETTING: selected})
            self.enabled = enabled
            self.profile_id = selected
            if plan["action"] == "start":
                self._start(profile)
            else:
                self._disable()
            return self.status()

    def _disable(self):
        self.stop.set()
        self.pending = None
        self.starting = self.waiting = self.connected = False
        self.error = None
        self.forwards = _DISABLED_FORWARDS
        self.network_name = self.virtual_ip = self.updated_at = None
        self.seed_nodes = ()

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
                "waiting": self.waiting,
                "connected": self.connected,
                "peers": len(self.forwards),
                "error": self.error,
                "profile_id": self.profile_id,
                "network_name": self.network_name,
                "virtual_ip": self.virtual_ip,
                "seed_nodes": [dict(node) for node in self.seed_nodes],
                "updated_at": self.updated_at,
            }

    def endpoints(self):
        with self.lock:
            return self.forwards

    def _update(
        self, stop, *, connected=False, forwards=_DISABLED_FORWARDS, error=None, starting=False, waiting=False,
        network_name=None, virtual_ip=None, seed_nodes=(),
    ):
        with self.lock:
            if self.stop is stop and not stop.is_set():
                self.connected, self.forwards, self.error, self.starting = connected, forwards, error, starting
                self.waiting = waiting
                if network_name is not None:
                    self.network_name = network_name
                self.virtual_ip, self.seed_nodes = virtual_ip, seed_nodes
                self.updated_at = now() if connected or waiting else None

    def _worker(self, stop, profile_id, profile):
        try:
            if profile_id == _PUBLIC_PROFILE:
                try:
                    profile = _fetch_public_config(source_root(default_catalog_source()))
                except (ValueError, OSError):
                    raise FQDBError("读取公开组网配置失败，请稍后重试。") from None
            elif profile is None:
                profile = load_profile(self.config, profile_id)
            if not profile.get("ipv4_subnet") or not profile.get("bootstrap"):
                raise FQDBError("组网配置缺少网络地址或可用入口。")
            if stop.is_set():
                return
            self._update(stop, starting=True, network_name=profile["network_name"])
            state = user_config_path().parent
            try:
                core, cli = _runtime_binaries()
            except (ValueError, OSError):
                raise FQDBError("获取 EasyTier 组件失败，请检查网络后重试。") from None
            if stop.is_set():
                return
            proxy, rpc = _private_ports()
            subnet = IPv4Network(profile["ipv4_subnet"])
            hostname = f"fqdb-join-{secrets.token_hex(8)}"
            with tempfile.TemporaryDirectory(dir=state, prefix="easytier-") as directory:
                config = Path(directory) / "core.toml"
                config.write_text(_core_config(profile, subnet, hostname, proxy), encoding="utf-8")
                with _run_core(core, config, rpc, subnet) as process:
                    asyncio.run(self._discover(stop, process, cli, rpc, proxy, hostname, subnet, profile.get("peer_endpoint")))
        except FQDBError as exc:
            self._update(stop, error=str(exc))
        except (OSError, ValueError, subprocess.SubprocessError):
            self._update(stop, error="EasyTier 启动或连接失败，请重试。")

    async def _discover(self, stop, process, cli, rpc, proxy, hostname, subnet, peer_endpoint):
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
                ready = local is not None and listening
                has_peer = ready and any(
                    isinstance(row, dict) and row.get("hostname") != hostname
                    and type(row.get("path_len")) is int and row["path_len"] > 0 for row in routes
                )
                if has_peer:
                    nodes = _seed_nodes(routes, subnet, local, hostname, peer_endpoint)
                    ends = tuple((node["ip"], node["port"]) for node in nodes)
                    ports = await forwards.set_routes(ends)
                    active = {endpoint for task, endpoint in forwards.clients.items() if task in forwards.active_clients}
                    self._update(
                        stop, connected=True, forwards=ports, virtual_ip=str(local),
                        seed_nodes=tuple(node | {"active": endpoint in active} for endpoint, node in zip(ends, nodes)),
                    )
                    joined = True
                else:
                    await forwards.set_routes(())
                    self._update(stop, waiting=ready, starting=not ready, virtual_ip=str(local) if ready else None)
                    if not ready and not joined and time.monotonic() >= deadline:
                        raise FQDBError("连接 EasyTier 网络超时，请稍后重试。")
                seconds = _ROUTE_INTERVAL if ready or joined else 1
                until = time.monotonic() + seconds
                while not stop.is_set() and time.monotonic() < until:
                    await asyncio.sleep(0.2)
        finally:
            await forwards.set_routes(())
