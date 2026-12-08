"""Publish one authorized local BT stream on the public EasyTier network."""

import argparse
import asyncio
from contextlib import suppress
from ipaddress import IPv4Network
import json
import os
from pathlib import Path
import signal
import socket
import stat
import subprocess
import sys
from tempfile import TemporaryDirectory


_LOOPBACK = "127.0.0.1"
_MAX_CONNECTIONS = 128
_STARTUP_SECONDS = 45
_ROUTE_INTERVAL = 5
_COMMAND_TIMEOUT = 3


def _native_config(profile, port):
    def quote(value):
        return json.dumps(value, ensure_ascii=False)

    subnet = quote(profile["ipv4_subnet"])
    return "\n".join([
        'instance_name = "fqdb-seed"',
        f'hostname = "fqdb-bt-v1-{port}"',
        f"dhcp = {subnet}",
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
        "[[acl.acl_v1.chains]]",
        'name = "fqdb-inbound"',
        "chain_type = 1",
        "enabled = true",
        "default_action = 2",
        "[[acl.acl_v1.chains.rules]]",
        'name = "fqdb-seed-tcp"',
        "enabled = true",
        "priority = 1000",
        "action = 1",
        "protocol = 1",
        f'ports = ["{port}"]',
        "[[acl.acl_v1.chains]]",
        'name = "fqdb-outbound"',
        "chain_type = 2",
        "enabled = true",
        "default_action = 2",
        "[[acl.acl_v1.chains.rules]]",
        'name = "fqdb-overlay-tcp"',
        "enabled = true",
        "priority = 1000",
        "action = 1",
        "protocol = 1",
        f"destination_ips = [{subnet}]",
        "stateful = true",
        "[[acl.acl_v1.chains]]",
        'name = "fqdb-forward"',
        "chain_type = 3",
        "enabled = true",
        "default_action = 2",
        "",
    ])


def _public_profile(path):
    from fqdb.catalog.magnet import OFFICIAL_SOURCE
    from fqdb.catalog.remote import source_root
    from fqdb.easytier_public import _fetch_public_config, _public_config

    if path is None:
        profile = _fetch_public_config(source_root(OFFICIAL_SOURCE))
    else:
        profile = _public_config(path.read_bytes())
    if not profile.get("ipv4_subnet") or not profile.get("bootstrap"):
        raise ValueError("The public EasyTier profile requires an IPv4 subnet and bootstrap endpoints")
    return profile


def _socket_identity(path):
    info = path.lstat()
    if not stat.S_ISSOCK(info.st_mode):
        raise ValueError("The BT target must be a Unix-domain socket, including at the mount point")
    return info.st_dev, info.st_ino


async def _copy(source, target):
    while block := await source.read(64 * 1024):
        target.write(block)
        await target.drain()
    target.write_eof()


class _Bridge:
    def __init__(self, path):
        self.path = path
        self.identity = _socket_identity(path)
        self.connections = set()
        self.accepting = False

    async def connect(self):
        if _socket_identity(self.path) != self.identity:
            raise ValueError("The mounted BT socket changed; restart the bridge with the current socket")
        return await asyncio.wait_for(asyncio.open_unix_connection(self.path), _COMMAND_TIMEOUT)

    async def check(self):
        _, writer = await self.connect()
        writer.close()
        await writer.wait_closed()

    def accept(self, reader, writer):
        if not self.accepting or len(self.connections) >= _MAX_CONNECTIONS:
            writer.close()
            return
        task = asyncio.create_task(self._forward(reader, writer))
        self.connections.add(task)
        task.add_done_callback(self.connections.discard)

    async def _forward(self, reader, writer):
        other = None
        pipes = ()
        try:
            peer, other = await self.connect()
            pipes = (asyncio.create_task(_copy(reader, other)), asyncio.create_task(_copy(peer, writer)))
            await asyncio.gather(*pipes)
        except (OSError, ValueError):
            pass
        finally:
            for pipe in pipes:
                pipe.cancel()
            await asyncio.gather(*pipes, return_exceptions=True)
            if other is not None:
                other.close()
            writer.close()

    async def close(self):
        self.accepting = False
        active = tuple(self.connections)
        for task in active:
            task.cancel()
        await asyncio.gather(*active, return_exceptions=True)


async def _stop(process):
    if process.returncode is None:
        with suppress(ProcessLookupError):
            process.terminate()
        try:
            await asyncio.wait_for(process.wait(), 5)
        except TimeoutError:
            with suppress(ProcessLookupError):
                process.kill()
            await process.wait()


async def _command(*args):
    child = await asyncio.create_subprocess_exec(
        *args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
    )
    try:
        output, _ = await asyncio.wait_for(child.communicate(), _COMMAND_TIMEOUT)
    finally:
        await _stop(child)
    if child.returncode:
        raise ValueError(f"{Path(args[0]).name} exited with status {child.returncode}")
    return output


async def _route(cli, rpc, subnet, hostname):
    from fqdb.easytier_windows import _local_address

    try:
        routes = json.loads(await _command(cli, "-p", rpc, "-o", "json", "route"))
    except (OSError, TimeoutError, ValueError):
        return None
    address = _local_address(routes, hostname, subnet)
    if address is not None and any(
        isinstance(row, dict) and type(row.get("path_len")) is int and row["path_len"] > 0
        for row in routes
    ):
        return address
    return None


async def _serve(args, profile):
    from fqdb.easytier import _CREDENTIAL_CORE_BUILD
    from fqdb.util import atomic_json

    for binary, name in ((args.core, "easytier-core"), (args.cli, "easytier-cli")):
        if (await _command(binary, "--version")).decode().strip() != f"{name} {_CREDENTIAL_CORE_BUILD}":
            raise ValueError("Use the verified official EasyTier v2.7.1 core and CLI")

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    if args.ready_file:
        args.ready_file.unlink(missing_ok=True)

    bridge = _Bridge(args.socket)
    await bridge.check()
    server = await asyncio.start_server(bridge.accept, _LOOPBACK, 0, family=socket.AF_INET)
    actual_port = server.sockets[0].getsockname()[1]
    with socket.socket(socket.AF_INET) as probe:
        probe.bind((_LOOPBACK, 0))
        rpc = f"{_LOOPBACK}:{probe.getsockname()[1]}"
    subnet = IPv4Network(profile["ipv4_subnet"])
    hostname = f"fqdb-bt-v1-{actual_port}"
    async with server:
        with TemporaryDirectory(prefix="fqdb-seed-") as directory:
            config = Path(directory) / "core.toml"
            config.write_text(_native_config(profile, actual_port), encoding="utf-8")
            config.chmod(0o600)
            process = await asyncio.create_subprocess_exec(
                args.core, "-c", str(config), "--no-listener",
                "--rpc-portal", rpc, "--rpc-portal-whitelist", f"{_LOOPBACK}/32",
                "--disable-upnp", "true", "--disable-env-parsing", "--manual-routes", str(subnet),
                "--console-log-level", "off", "--file-log-level", "off",
                cwd=directory, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            deadline = loop.time() + _STARTUP_SECONDS
            last = None
            try:
                while not stop.is_set():
                    if process.returncode is not None:
                        raise ValueError(f"EasyTier core exited with status {process.returncode}")
                    address = await _route(args.cli, rpc, subnet, hostname)
                    if address is not None:
                        await bridge.check()
                        bridge.accepting = True
                        deadline = loop.time() + _STARTUP_SECONDS
                        if address != last:
                            endpoint = {"ip": str(address), "port": actual_port}
                            if args.ready_file:
                                atomic_json(args.ready_file, endpoint)
                            print(json.dumps(endpoint), flush=True)
                    else:
                        await bridge.close()
                        if last is not None and args.ready_file:
                            args.ready_file.unlink(missing_ok=True)
                        if loop.time() >= deadline:
                            raise ValueError("Could not verify a public EasyTier route for this seed")
                    last = address
                    try:
                        await asyncio.wait_for(stop.wait(), _ROUTE_INTERVAL if address else 1)
                    except TimeoutError:
                        continue
            finally:
                try:
                    if args.ready_file:
                        args.ready_file.unlink(missing_ok=True)
                    await bridge.close()
                finally:
                    await _stop(process)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", type=Path, required=True, help="mounted BT Unix stream socket")
    parser.add_argument("--core", type=Path, required=True, help="verified EasyTier v2.7.1 executable")
    parser.add_argument("--cli", type=Path, required=True, help="verified EasyTier v2.7.1 CLI executable")
    parser.add_argument("--public-config", type=Path, help="local copy of the public catalog/easytier.json")
    parser.add_argument("--ready-file", type=Path, help="optional local endpoint readiness file")
    args = parser.parse_args()
    if not sys.platform.startswith("linux"):
        parser.error("the EasyTier seed bridge requires Linux")
    # This bridge owns no FQDB data root or service. Never activate one on import.
    os.environ["FQDB_AUTOSTART"] = "0"
    args.core, args.cli = args.core.resolve(), args.cli.resolve()
    try:
        asyncio.run(_serve(args, _public_profile(args.public_config)))
    except (OSError, ValueError, TimeoutError) as error:
        raise SystemExit(f"EasyTier seed bridge: {error}") from None


if __name__ == "__main__":
    main()
