"""Start an explicitly configured, isolated Linux EasyTier BT instance."""

from contextlib import ExitStack, contextmanager
import ipaddress
import json
import os
from pathlib import Path
import re
import select
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
import tomllib
from urllib.parse import urlsplit

from .util import FQDBError, atomic_json


def _path(parent, value):
    return (parent / value).resolve()


def _profile(path):
    path = Path(path).resolve()
    data = tomllib.loads(path.read_text())
    required = {"virtual_ip", "bootstrap", "credentials", "instance_dir"}
    if not required <= data.keys() or data.keys() - required - {"peer_file", "catalog", "package"}:
        raise FQDBError("Invalid EasyTier profile fields")
    ip = ipaddress.IPv4Interface(data["virtual_ip"])
    if ip.network.prefixlen == 32 or ip.ip in (ip.network.network_address, ip.network.broadcast_address):
        raise FQDBError("Supply a virtual host IPv4 address with its overlay subnet prefix")
    if any(
        ip.network.overlaps(ipaddress.IPv4Network(cidr))
        for cidr in (
            "0.0.0.0/8",
            "10.0.2.0/24",
            "127.0.0.0/8",
            "169.254.0.0/16",
            "224.0.0.0/4",
            "240.0.0.0/4",
        )
    ):
        raise FQDBError("The overlay subnet must be separate from local and isolated NAT addresses")
    entries = data["bootstrap"]
    if not isinstance(entries, list) or not entries:
        raise FQDBError("At least one local bootstrap entry is required")
    for endpoint in entries:
        if not isinstance(endpoint, str) or not re.fullmatch(
            r"(?:tcp|udp)://[A-Za-z0-9.-]+:[0-9]{1,5}", endpoint
        ):
            raise FQDBError("Use tcp://host:port or udp://host:port without credentials for bootstrap")
        if not urlsplit(endpoint).port:
            raise FQDBError("Invalid bootstrap port")
    for key in ("credentials", "instance_dir", "peer_file", "catalog"):
        if key in data:
            data[key] = _path(path.parent, data[key])
    if data.get("peer_file") == data["credentials"]:
        raise FQDBError("The peer file and credentials must be separate files")
    return data, ip


def _node(path, subnet):
    data = json.loads(path.read_bytes())
    if not isinstance(data, dict) or data.keys() != {"ip", "port"}:
        raise FQDBError("A peer file must contain only ip and port")
    address, port = ipaddress.IPv4Address(data["ip"]), data["port"]
    if (
        address not in subnet.network
        or address in (subnet.ip, subnet.network.network_address, subnet.network.broadcast_address)
        or type(port) is not int
        or not 0 < port < 65536
    ):
        raise FQDBError("Peer must have another unicast overlay address and an actual TCP port")
    return {"ip": str(address), "port": port}


def _core_config(profile, interface):
    # Never echo EasyTier's configuration dump or put its secret in the process arguments.
    fd = os.open(profile["credentials"], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as f:
        mode = os.fstat(f.fileno()).st_mode
        if not stat.S_ISREG(mode) or mode & 0o077:
            raise FQDBError("EasyTier credentials require a private regular file (0600)")
        try:
            auth = tomllib.load(f)
        except ValueError:
            raise FQDBError("Invalid EasyTier credentials file") from None
    if auth.keys() != {"network_name", "network_secret"} or not all(
        isinstance(v, str) and v.strip() and v.isprintable() for v in auth.values()
    ):
        raise FQDBError("Supply network_name and network_secret in the credentials file")

    def dump(value):
        return json.dumps(value, ensure_ascii=False)

    return "\n".join(
        [
            'instance_name = "fqdb"',
            "dhcp = false",
            "listeners = []",
            f"ipv4 = {dump(profile['virtual_ip'])}",
            "[network_identity]",
            f"network_name = {dump(auth['network_name'])}",
            f"network_secret = {dump(auth['network_secret'])}",
            *(f"[[peer]]\nuri = {dump(uri)}" for uri in profile["bootstrap"]),
            "[flags]",
            f"dev_name = {dump(interface)}",
            "private_mode = true",
            "enable_exit_node = false",
            "enable_ipv6 = false",
            "disable_kcp_input = true",
            "disable_quic_input = true",
            'relay_network_whitelist = ""',
            "",
        ]
    )


def _stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=12)
        except subprocess.TimeoutExpired:
            proc.kill()
    proc.wait()


def _finish_worker(worker):
    worker.stdin.close()
    try:
        worker.wait(timeout=30)  # Allow Owner.close() to save native resume data.
    except subprocess.TimeoutExpired:
        _stop(worker)


@contextmanager
def _signals():
    def stop(*_):
        raise KeyboardInterrupt

    old = {sig: signal.signal(sig, stop) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        yield
    finally:
        for sig, handler in old.items():
            signal.signal(sig, handler)


def _worker(net, profile, peer, user, state, core):
    options = {k: str(profile[k]) for k in ("instance_dir", "catalog", "package") if k in profile}
    options["virtual_ip"] = net.ip
    # Only the unprivileged worker handles download paths. No overlay credentials are passed to it.
    with ExitStack() as stack:
        rd, wr = os.pipe()
        ready = stack.enter_context(os.fdopen(rd, "r"))
        with os.fdopen(wr, "w") as dest:
            worker = subprocess.Popen(
                [
                    *net.prefix,
                    "setpriv",
                    f"--reuid={user.pw_uid}",
                    f"--regid={user.pw_gid}",
                    "--clear-groups",
                    "--no-new-privs",
                    sys.executable,
                    "-m",
                    "fqdb.easytier_worker",
                    json.dumps(options),
                    str(wr),
                ],
                pass_fds=(dest.fileno(),),
                stdin=subprocess.PIPE,
                text=True,
                env=os.environ | {"HOME": user.pw_dir, "FQDB_AUTOSTART": "0", "PYTHONNOUSERSITE": "1"},
            )
        stack.callback(_finish_worker, worker)
        stack.callback(net.revoke)
        if not select.select([ready], [], [], 45)[0] or not (line := ready.readline()):
            raise FQDBError("BT worker did not bind its EasyTier listener")
        endpoint = json.loads(line)
        if endpoint["ip"] != net.ip or core.poll() is not None:
            raise FQDBError("EasyTier endpoint or process changed during startup")
        if peer:
            net.allow_peer(peer["ip"], peer["port"])
        net.allow_port(endpoint["port"], owner_pid=worker.pid)
        worker.stdin.write(json.dumps(peer) + "\n")
        worker.stdin.flush()
        announcement = state / "node.json"
        atomic_json(announcement, endpoint)
        announcement.chmod(0o640)
        os.chown(announcement, -1, user.pw_gid)
        stack.callback(announcement.unlink, missing_ok=True)
        print(json.dumps({"namespace": net.name, "node_file": str(announcement), **endpoint}), flush=True)
        while worker.poll() is None and core.poll() is None:
            net.check()
            time.sleep(0.5)
        raise FQDBError("BT worker or EasyTier process stopped")


def run(path, worker_user=None):
    if sys.platform != "linux" or os.geteuid() != 0:
        raise FQDBError("Use a Linux administrator to launch the dedicated EasyTier namespace")
    import pwd
    from .easytier_network import isolated_network

    user = pwd.getpwnam(worker_user) if worker_user else pwd.getpwuid(int(os.environ.get("SUDO_UID", 0)))
    if user.pw_uid == 0:
        raise FQDBError("Supply --worker-user with an unprivileged local account")
    profile, subnet = _profile(path)
    peer = _node(profile["peer_file"], subnet) if "peer_file" in profile else None
    binary = shutil.which("easytier-core")
    if not binary:
        raise FQDBError("Missing easytier-core on PATH")
    with _signals(), tempfile.TemporaryDirectory(prefix="fqdb-et-", dir="/run") as tmp:
        state = Path(tmp)
        os.chown(state, -1, user.pw_gid)
        state.chmod(0o750)
        with isolated_network(str(subnet.ip), state_dir=state) as net, ExitStack() as stack:
            cfg = state / "core.toml"
            with os.fdopen(os.open(cfg, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as f:
                f.write(_core_config(profile, net.interface))
            clean = {k: os.environ[k] for k in ("PATH", "LD_LIBRARY_PATH") if k in os.environ}
            clean.update(HOME=str(state), XDG_CONFIG_HOME=str(state), XDG_DATA_HOME=str(state))
            core = subprocess.Popen(
                [
                    *net.prefix,
                    "setpriv",
                    "--pdeathsig",
                    "KILL",
                    binary,
                    "-c",
                    str(cfg),
                    "--no-listener",
                    "--rpc-portal",
                    "127.0.0.1:15888",
                    "--rpc-portal-whitelist",
                    "127.0.0.1/32",
                    "--disable-upnp",
                    "true",
                    "--disable-env-parsing",
                    "--manual-routes",
                    str(subnet.network),
                    "--console-log-level",
                    "off",
                    "--file-log-level",
                    "off",
                ],
                cwd=state,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env=clean,
            )
            stack.callback(_stop, core)
            deadline = time.monotonic() + 30
            while core.poll() is None:
                result = subprocess.run(
                    [*net.prefix, "ip", "-j", "-4", "addr", "show"], capture_output=True, check=True
                )
                if any(
                    d["ifname"] == net.interface and any(a["local"] == net.ip for a in d["addr_info"])
                    for d in json.loads(result.stdout)
                ):
                    break
                if time.monotonic() >= deadline:
                    raise FQDBError("EasyTier did not configure the requested virtual address")
                time.sleep(0.2)
            if core.poll() is not None:
                raise FQDBError(f"EasyTier exited before configuring the tunnel (status {core.returncode})")
            net.check_rpc(15888, core.pid)
            _worker(net, profile, peer, user, state, core)
