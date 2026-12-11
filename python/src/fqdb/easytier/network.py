"""CLI bridge for the Java supervisor of an isolated Linux overlay."""

from contextlib import contextmanager
from pathlib import Path
import sys

from fqdb.backend.spring import manage, wait_native_job


class _IsolatedNetwork:
    interface = "fqdbtun0"

    def __init__(self, name, ip):
        self.name = name
        self.ip = ip

    def _operation(self, action, **args):
        return wait_native_job("easytier.namespace_" + action, {"id": self.name, **args})

    def check(self):
        return manage("easytier.namespace_check", {"id": self.name})

    def close(self):
        self._operation("stop")

    def wait_core(self, core, subnet, dhcp):
        result = self._operation("wait_core", core=core.identity, pid=core.pid, subnet=str(subnet), dhcp=dhcp)
        self.ip = result["address"]

    def make_tun(self):
        self._operation("tun")

    def flush_tun(self):
        self._operation("flush_tun")

    def start_swarm(self, cli, subnet, hostname):
        self._operation("swarm", cli=str(Path(cli).absolute()), subnet=str(subnet), hostname=hostname)

    def start_worker(self, user, core, options, public):
        return self._operation(
            "worker_start", uid=user.pw_uid, gid=user.pw_gid, home=user.pw_dir,
            interpreter=sys.executable, core=core.identity, options=options, public=public,
        )["port"]

    def enable_worker(self, core, peer):
        result = self._operation("worker_enable", core=core.identity, peer=peer)
        return {key: result[key] for key in ("namespace", "node_file", "ip", "port")}

    def worker_status(self):
        return manage("easytier.namespace_worker_get", {"id": self.name})

    def stop_worker(self):
        self._operation("worker_stop")


@contextmanager
def isolated_network(virtual_ip, state_dir):
    created = wait_native_job("easytier.namespace_start", {
        "address": str(virtual_ip),
        "state": str(state_dir),
        "interpreter": sys.executable,
        "reaper": str(Path(__file__).with_name("reaper.py").resolve()),
    })
    network = _IsolatedNetwork(created["id"], created["address"])
    try:
        yield network
    finally:
        network.close()
