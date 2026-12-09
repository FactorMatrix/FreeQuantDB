"""Discover public BT endpoints through the isolated EasyTier routing table."""

from contextlib import ExitStack
from ipaddress import IPv4Address
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile
import time

from .supervisor import _signals, _start_core, _stop, _worker
from .network import isolated_network
from fqdb.backend.spring import manage
from fqdb.util import FQDBError, atomic_json


_ROUTE_REFRESH = 5


def _route_endpoints(routes, subnet, local, joining_hostname=None):
    endpoints = manage("overlay.endpoints", {
        "routes": routes, "subnet": str(subnet), "local": str(local) if local is not None else None,
        "hostname": joining_hostname,
    })
    return tuple(tuple(endpoint) for endpoint in endpoints)


class _Swarm:
    def __init__(self, stack, net, binary, cli, state, profile, subnet, gid):
        self.stack = stack
        self.net = net
        self.binary = binary
        self.cli = cli
        self.state = state
        self.profile = profile
        self.subnet = subnet
        self.gid = gid
        self.joining_hostname = f"fqdb-join-{secrets.token_hex(8)}"
        self.peer_file = state / "discovered.json"
        self.peers = ()
        self.next_refresh = 0

    def publish(self, core, port):
        # The first core obtains the IPv4 address. The second advertises the actual
        # verified BT socket in its route without running a discovery listener.
        _stop(core)
        subprocess.run(
            [*self.net.prefix, "ip", "-4", "address", "flush", "dev", self.net.interface],
            check=True, timeout=5,
        )
        profile = self.profile | {"virtual_ip": f"{self.net.ip}/{self.subnet.prefixlen}"}
        return _start_core(
            self.stack, self.net, self.binary, self.state, profile, self.subnet,
            hostname=f"fqdb-bt-v1-{port}",
        )

    def refresh(self):
        if time.monotonic() < self.next_refresh:
            return
        self.next_refresh = time.monotonic() + _ROUTE_REFRESH
        try:
            result = subprocess.run(
                [*self.net.prefix, self.cli, "-p", "127.0.0.1:15888", "-o", "json", "route"],
                capture_output=True, timeout=3, check=True,
            )
            routes = json.loads(result.stdout)
        except (OSError, ValueError, subprocess.SubprocessError):
            routes = []
        peers = _route_endpoints(routes, self.subnet, IPv4Address(self.net.ip), self.joining_hostname)
        if peers != self.peers:
            self.net.allow_peers(peers)
            staging = self.peer_file.with_suffix(".tmp")
            atomic_json(staging, peers)
            os.chown(staging, -1, self.gid)
            staging.chmod(0o640)
            staging.replace(self.peer_file)
            self.peers = peers


def run_public(profile, subnet, user, binary):
    cli = shutil.which("easytier-cli")
    if not cli:
        raise FQDBError("Missing easytier-cli on PATH for public BT discovery")
    with _signals(), tempfile.TemporaryDirectory(prefix="fqdb-et-", dir="/run") as directory:
        state = Path(directory)
        os.chown(state, -1, user.pw_gid)
        state.chmod(0o750)
        with isolated_network(subnet.network_address + 1, state_dir=state) as net, ExitStack() as stack:
            # Retain the interface index across the EasyTier process handover.
            subprocess.run(
                [*net.prefix, "ip", "tuntap", "add", "dev", net.interface, "mode", "tun"],
                check=True, timeout=5,
            )
            swarm = _Swarm(stack, net, binary, cli, state, profile, subnet, user.pw_gid)
            core = _start_core(stack, net, binary, state, profile, subnet, dhcp=True, hostname=swarm.joining_hostname)
            _worker(net, profile, None, user, state, core, swarm=swarm)
