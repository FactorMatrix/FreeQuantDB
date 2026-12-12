"""Typed probes of private Java operations for synthetic route and process tests."""

from contextlib import contextmanager
from pathlib import Path
import socket
import sys

from fqdb.backend.spring import manage, wait_native_job


def _private_ports():
    with socket.socket() as proxy, socket.socket() as rpc:
        proxy.bind(("127.0.0.1", 0))
        rpc.bind(("127.0.0.1", 0))
        return proxy.getsockname()[1], rpc.getsockname()[1]


def _client_config(profile, subnet, hostname, proxy, *, seed_port=None, credential_file=None):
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


def _seed_nodes(routes, subnet, local, hostname, peer_endpoint):
    """Summarize the same route snapshot used to permit local BT forwarding."""
    return tuple(manage("overlay.seeds", {
        "routes": routes, "subnet": str(subnet), "local": str(local) if local is not None else None,
        "hostname": hostname, "peer_endpoint": peer_endpoint,
    }))


def _require_credential_support(binary):
    manage("easytier.instance_version", {"binary": str(Path(binary).absolute())})


def _credential_database(profile_path, instance_dir, worker_uid, *, directory=Path("/var/lib/fqdb-easytier")):
    return Path(manage("easytier.instance_database", {
        "path": str(Path(profile_path).absolute()), "instance": str(Path(instance_dir).absolute()),
        "uid": worker_uid, "directory": str(directory.absolute()),
    }))


def _node(path, subnet):
    return manage("easytier.instance_peer", {"path": str(Path(path).absolute()), "subnet": str(subnet.network), "local": str(subnet.ip)})


def _core_config(profile, interface, *, credential_file=None, dhcp=None, hostname=None):
    return manage("easytier.instance_config", {
        "profile": {key: str(value) if isinstance(value, Path) else value for key, value in profile.items()},
        "interface": interface, "hostname": hostname or "fqdb",
        "database": str(credential_file) if credential_file else None, "dhcp": str(dhcp) if dhcp else None,
    })


def _route_endpoints(routes, subnet, local, joining_hostname=None):
    endpoints = manage("overlay.endpoints", {
        "routes": routes, "subnet": str(subnet), "local": str(local) if local is not None else None,
        "hostname": joining_hostname,
    })
    return tuple(tuple(endpoint) for endpoint in endpoints)
