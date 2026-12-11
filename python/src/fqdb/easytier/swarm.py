"""Discover public BT endpoints through the isolated EasyTier routing table."""

from contextlib import ExitStack
import os
from pathlib import Path
import secrets
import shutil
import tempfile

from .supervisor import _signals, _start_core, _worker
from .network import isolated_network
from fqdb.backend.spring import manage
from fqdb.util import FQDBError



def _route_endpoints(routes, subnet, local, joining_hostname=None):
    endpoints = manage("overlay.endpoints", {
        "routes": routes, "subnet": str(subnet), "local": str(local) if local is not None else None,
        "hostname": joining_hostname,
    })
    return tuple(tuple(endpoint) for endpoint in endpoints)


class _Swarm:
    def __init__(self, stack, net, binary, cli, state, profile, subnet):
        self.stack = stack
        self.net = net
        self.binary = binary
        self.cli = cli
        self.state = state
        self.profile = profile
        self.subnet = subnet
        self.joining_hostname = f"fqdb-join-{secrets.token_hex(8)}"

    def publish(self, core, port):
        # The first core obtains the IPv4 address. The second advertises the actual
        # verified BT socket in its route without running a discovery listener.
        core.stop()
        self.net.flush_tun()
        profile = self.profile | {"virtual_ip": f"{self.net.ip}/{self.subnet.prefixlen}"}
        return _start_core(
            self.stack, self.net, self.binary, self.state, profile, self.subnet,
            hostname=f"fqdb-bt-v1-{port}",
        )

    def start(self):
        self.net.start_swarm(self.cli, self.subnet, self.joining_hostname)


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
            net.make_tun()
            swarm = _Swarm(stack, net, binary, cli, state, profile, subnet)
            core = _start_core(stack, net, binary, state, profile, subnet, dhcp=True, hostname=swarm.joining_hostname)
            _worker(net, profile, None, user, core, swarm=swarm)
