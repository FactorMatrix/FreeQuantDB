"""The opt-in EasyTier client for a regular FreeQuantDB worker."""

import asyncio
from contextlib import contextmanager
from ipaddress import IPv4Address, IPv4Network
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from fqdb.backend.spring import manage, wait_native_job
from fqdb.catalog.magnet import default_catalog_source
from fqdb.catalog.remote import source_root
from fqdb.config import user_config_path
from .public import _fetch_public_config, read_public_cache
from .windows_profiles import get_profile, load_profile
from .windows_runtime import ensure_linux_runtime, ensure_runtime
from fqdb.util import FQDBError, now

_LOOPBACK = "127.0.0.1"
_DISABLED_FORWARDS = ()
_SETTING = "easytier_public_enabled"
_PROFILE_SETTING = "easytier_profile_id"
_PUBLIC_PROFILE = "public"


def _private_ports():
    with socket.socket() as proxy, socket.socket() as rpc:
        proxy.bind((_LOOPBACK, 0))
        rpc.bind((_LOOPBACK, 0))
        return proxy.getsockname()[1], rpc.getsockname()[1]


def _core_config(profile, subnet, hostname, proxy, *, seed_port=None, credential_file=None):
    fields = ("network_name", "network_secret", "credential", "bootstrap", "auth_mode", "virtual_ip")
    return manage("easytier.config_no_tun", {
        "profile": {key: profile[key] for key in fields if key in profile},
        "subnet": str(subnet), "hostname": hostname, "proxy": proxy,
        "seedPort": seed_port, "credentialFile": str(credential_file) if credential_file is not None else None,
    })


class _CoreController:
    def __init__(self, identity, pid=None):
        self.identity = identity
        self.pid = pid

    def poll(self):
        return manage("easytier.core_status", {"id": self.identity})

    def stop(self):
        wait_native_job("easytier.core_stop", {"id": self.identity})


@contextmanager
def _run_core(binary, config, rpc, subnet):
    identity = manage("easytier.core_start", {
        "binary": str(Path(binary).absolute()), "config": str(Path(config).absolute()),
        "rpc": rpc, "subnet": str(subnet), "interpreter": sys.executable,
    })
    process = _CoreController(identity)
    try:
        yield process
    finally:
        process.stop()


def _runtime_binaries():
    cache = user_config_path().parent / "easytier-runtime"
    if sys.platform == "win32":
        return ensure_runtime(cache)
    paths = wait_native_job("easytier.find_linux_runtime", {})["value"]
    return tuple(Path(path) for path in paths) if paths else ensure_linux_runtime(cache)


def _cli_json(binary, rpc, *args):
    try:
        return wait_native_job("easytier.cli_json", {
            "binary": str(Path(binary).absolute()), "rpc": rpc, "command": args,
        })["value"]
    except FQDBError as error:
        raise OSError("EasyTier command did not complete") from error


def _read_routes(binary, rpc):
    try:
        return _cli_json(binary, rpc, "route")
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


def _local_address(routes, hostname, subnet):
    local = manage("overlay.identity", {"routes": routes, "hostname": hostname, "subnet": str(subnet)})["local"]
    return IPv4Address(local) if local is not None else None


def _seed_nodes(routes, subnet, local, hostname, peer_endpoint):
    """Summarize the same route snapshot used to permit local BT forwarding."""
    return tuple(manage("overlay.seeds", {
        "routes": routes, "subnet": str(subnet), "local": str(local) if local is not None else None,
        "hostname": hostname, "peer_endpoint": peer_endpoint,
    }))


async def _copy(source, target):
    while block := await source.read(64 * 1024):
        target.write(block)
        await target.drain()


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
                    profile = read_public_cache(self.config.root / ".state") or _fetch_public_config(
                        source_root(default_catalog_source())
                    )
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
        identity = await asyncio.to_thread(manage, "easytier.client_routes_start", {
            "core": process.identity, "cli": str(cli), "rpc": rpc, "proxy": proxy, "hostname": hostname,
            "subnet": str(subnet), "peer_endpoint": peer_endpoint,
        })
        try:
            last = None
            while not stop.is_set():
                state = await asyncio.to_thread(manage, "easytier.client_routes_get", {"id": identity})
                if "error" in state:
                    raise FQDBError(state["error"])
                if state != last:
                    self._update(
                        stop, **({key: value for key, value in state.items() if key != "observed_at"} | {
                            "forwards": tuple(tuple(endpoint) for endpoint in state.get("forwards", ())),
                            "seed_nodes": tuple(state.get("seed_nodes", ())),
                        }),
                    )
                    last = state
                for _ in range(5):
                    if stop.is_set():
                        return
                    await asyncio.sleep(0.2)
        finally:
            await asyncio.to_thread(manage, "easytier.client_routes_stop", {"id": identity})
