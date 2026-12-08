"""Start an explicitly configured, isolated Linux EasyTier BT instance."""

from contextlib import ExitStack, contextmanager
from hashlib import sha256
import ipaddress
import json
import os
from pathlib import Path
import select
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
import tomllib

from filelock import FileLock, Timeout

from .easytier_profile import load_profile as _profile
from .util import FQDBError, atomic_json


_CREDENTIAL_CORE_BUILD = "2.7.1-0d9c52b1-20261115"
_CREDENTIAL_DATABASES = Path("/var/lib/fqdb-easytier")


def _require_credential_support(binary):
    # EasyTier 2.6.4 does not enter credential identity mode when loading TOML.
    try:
        version = subprocess.run(
            [binary, "--version"], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, timeout=5, check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        raise FQDBError("无法确认 EasyTier 版本，不能启动独立入网凭据模式。") from None
    if version.returncode or version.stdout.strip() != f"easytier-core {_CREDENTIAL_CORE_BUILD}".encode():
        raise FQDBError("独立入网凭据需要已验证的官方 EasyTier v2.7.1。共享密码模式仍可使用原版本。")


def _credential_database(profile_path, instance_dir, worker_uid, *, directory=_CREDENTIAL_DATABASES):
    # The privileged core writes this store. Never direct those writes into an unprivileged instance.
    directory.mkdir(mode=0o700, exist_ok=True)
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise FQDBError("EasyTier 凭据库必须位于管理员专用目录。")
    identity = f"{worker_uid}\0{Path(profile_path).resolve()}\0{instance_dir}"
    path = directory / f"{sha256(identity.encode()).hexdigest()}.json"
    try:
        info = path.lstat()
    except FileNotFoundError:
        return path
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise FQDBError("EasyTier 凭据库需要管理员私有的常规文件。")
    return path


def _node_payload(data, network, local=None):
    if not isinstance(data, dict) or data.keys() != {"ip", "port"}:
        raise FQDBError("A peer file must contain only ip and port")
    address, port = ipaddress.IPv4Address(data["ip"]), data["port"]
    if (
        address not in network
        or address in (local, network.network_address, network.broadcast_address)
        or type(port) is not int
        or not 0 < port < 65536
    ):
        raise FQDBError("Peer must have another unicast overlay address and an actual TCP port")
    return {"ip": str(address), "port": port}


def _node(path, subnet):
    return _node_payload(json.loads(path.read_bytes()), subnet.network, subnet.ip)


def _local_auth(profile, auth_field):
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
    if auth.keys() != {"network_name", auth_field} or not all(
        isinstance(v, str) and v.strip() and v.isprintable() for v in auth.values()
    ):
        raise FQDBError(f"Supply network_name and {auth_field} in the credentials file")
    return auth


def _core_config(profile, interface, *, credential_file=None, dhcp=None, hostname=None):
    secure_mode = profile.get("auth_mode") == "credential"
    joining = secure_mode and "peer_file" in profile
    auth_field = "credential" if joining else "network_secret"
    auth = profile.get("public_config") or _local_auth(profile, auth_field)

    def dump(value):
        return json.dumps(value, ensure_ascii=False)

    persistent_store = []
    if secure_mode and not joining:
        if credential_file is None:
            raise FQDBError("独立入网凭据的开启端需要持久化凭据库。")
        persistent_store = [f"credential_file = {dump(str(credential_file))}"]
    identity = ["[network_identity]", f"network_name = {dump(auth['network_name'])}"]
    if not joining:
        identity.append(f"network_secret = {dump(auth['network_secret'])}")
    secure = ["[secure_mode]", "enabled = true"] if secure_mode else []
    if joining:
        secure.append(f"local_private_key = {dump(auth['credential'])}")
    address = [f"dhcp = {dump(str(dhcp))}"] if dhcp else [
        "dhcp = false", f"ipv4 = {dump(profile['virtual_ip'])}",
    ]
    return "\n".join(
        [
            'instance_name = "fqdb"',
            f"hostname = {dump(hostname or 'fqdb')}",
            "listeners = []",
            *address,
            *persistent_store,
            *identity,
            *secure,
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


def _worker(net, profile, peer, user, state, core, *, swarm=None):
    options = {k: str(profile[k]) for k in ("instance_dir", "catalog", "package") if k in profile}
    options["virtual_ip"] = net.ip
    if swarm is not None:
        options["discovered_peers"] = str(swarm.peer_file)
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
        net.allow_port(endpoint["port"], owner_pid=worker.pid)
        if swarm is not None:
            core = swarm.publish(core, endpoint["port"])
            net.allow_port(endpoint["port"], owner_pid=worker.pid)
        if peer:
            net.allow_peer(peer["ip"], peer["port"])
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
            if swarm is not None:
                swarm.refresh()
            time.sleep(0.5)
        raise FQDBError("BT worker or EasyTier process stopped")


def _start_core(stack, net, binary, state, profile, subnet, *, credential_file=None, dhcp=False,
                hostname=None):
    cfg = state / f"core-{'dhcp' if dhcp else 'fixed'}.toml"
    with os.fdopen(os.open(cfg, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as f:
        f.write(_core_config(
            profile, net.interface, credential_file=credential_file, dhcp=subnet if dhcp else None,
            hostname=hostname,
        ))
    clean = {k: os.environ[k] for k in ("PATH", "LD_LIBRARY_PATH") if k in os.environ}
    clean.update(HOME=str(state), XDG_CONFIG_HOME=str(state), XDG_DATA_HOME=str(state))
    core = subprocess.Popen(
        [
            *net.prefix, "setpriv", "--pdeathsig", "KILL", binary, "-c", str(cfg), "--no-listener",
            "--rpc-portal", "127.0.0.1:15888", "--rpc-portal-whitelist", "127.0.0.1/32",
            "--disable-upnp", "true", "--disable-env-parsing", "--manual-routes", str(subnet),
            "--console-log-level", "off", "--file-log-level", "off",
        ],
        cwd=state, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        env=clean, umask=0o077,
    )
    stack.callback(_stop, core)
    deadline = time.monotonic() + 35
    while core.poll() is None:
        result = subprocess.run(
            [*net.prefix, "ip", "-j", "-4", "addr", "show"], capture_output=True, check=True, timeout=5,
        )
        addresses = [
            a["local"] for d in json.loads(result.stdout) if d["ifname"] == net.interface
            for a in d["addr_info"]
        ]
        if dhcp and addresses:
            address = ipaddress.IPv4Address(addresses[0])
            if address not in subnet or address in (subnet.network_address, subnet.broadcast_address):
                raise FQDBError("EasyTier obtained an IPv4 address outside the configured public network")
            net.configure_address(address)
        if net.ip in addresses:
            net.check_rpc(15888, core.pid)
            return core
        if time.monotonic() >= deadline:
            raise FQDBError("EasyTier did not configure the requested virtual address")
        time.sleep(0.2)
    raise FQDBError(f"EasyTier exited before configuring the tunnel (status {core.returncode})")


def run(path, worker_user=None):
    if sys.platform != "linux" or os.geteuid() != 0:
        raise FQDBError("Use a Linux administrator to launch the dedicated EasyTier namespace")
    import pwd
    from .easytier_network import isolated_network

    user = pwd.getpwnam(worker_user) if worker_user else pwd.getpwuid(int(os.environ.get("SUDO_UID", 0)))
    if user.pw_uid == 0:
        raise FQDBError("Supply --worker-user with an unprivileged local account")
    profile, subnet = _profile(path)
    binary = shutil.which("easytier-core")
    if not binary:
        raise FQDBError("Missing easytier-core on PATH")
    if "public_config" in profile:
        from .easytier_swarm import run_public

        return run_public(profile, subnet, user, binary)
    peer = _node(profile["peer_file"], subnet) if "peer_file" in profile else None
    credential_file = None
    if profile.get("auth_mode") == "credential":
        _require_credential_support(binary)
        if peer is None:
            credential_file = _credential_database(path, profile["instance_dir"], user.pw_uid)
    with ExitStack() as lifecycle, _signals(), tempfile.TemporaryDirectory(prefix="fqdb-et-", dir="/run") as tmp:
        if credential_file is not None:
            try:
                lifecycle.enter_context(FileLock(credential_file.with_suffix(".lock"), timeout=0, mode=0o600))
            except Timeout:
                raise FQDBError("此 EasyTier 凭据库正在使用。") from None
        state = Path(tmp)
        os.chown(state, -1, user.pw_gid)
        state.chmod(0o750)
        with isolated_network(str(subnet.ip), state_dir=state) as net, ExitStack() as stack:
            core = _start_core(stack, net, binary, state, profile, subnet.network, credential_file=credential_file)
            _worker(net, profile, peer, user, state, core)
