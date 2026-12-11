"""Start an explicitly configured, isolated Linux EasyTier BT instance."""

from contextlib import ExitStack, contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
import tomllib

from filelock import FileLock, Timeout

from . import _CREDENTIAL_CORE_BUILD
from .profile import load_profile as _profile
from .windows import _CoreController
from fqdb.backend.spring import manage
from fqdb.util import FQDBError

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
    return manage("overlay.peer_file", {
        "data": data, "subnet": str(network), "local": str(local) if local is not None else None,
    })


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

    choices = {key: profile[key] for key in ("auth_mode", "virtual_ip", "bootstrap") if key in profile}
    if "peer_file" in profile:
        choices["peer_file"] = True
    return manage("easytier.config_isolated", {
        "profile": choices, "auth": auth, "interface": interface, "hostname": hostname or "fqdb",
        "credentialFile": str(credential_file) if credential_file is not None else None,
        "dhcp": str(dhcp) if dhcp else None,
    })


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


def _worker(net, profile, peer, user, core, *, swarm=None):
    options = {key: str(profile[key]) for key in ("instance_dir", "catalog", "package") if key in profile}
    port = net.start_worker(user, core, options, public=swarm is not None)
    try:
        if swarm is not None:
            core = swarm.publish(core, port)
        print(json.dumps(net.enable_worker(core, peer)), flush=True)
        if swarm is not None:
            swarm.start()
        while True:
            status = net.worker_status()
            for event in status["events"]:
                print(event, flush=True)
            if not status["running"] or core.poll() is not None:
                break
            net.check()
            time.sleep(0.5)
        raise FQDBError("BT worker or EasyTier process stopped")
    finally:
        net.stop_worker()


def _start_core(stack, net, binary, state, profile, subnet, *, credential_file=None, dhcp=False,
                hostname=None):
    cfg = state / f"core-{'dhcp' if dhcp else 'fixed'}.toml"
    with os.fdopen(os.open(cfg, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as f:
        f.write(_core_config(
            profile, net.interface, credential_file=credential_file, dhcp=subnet if dhcp else None,
            hostname=hostname,
        ))
    launched = manage("easytier.isolated_core_start", {
        "namespace": net.name, "binary": str(Path(binary).absolute()), "config": str(cfg), "subnet": str(subnet),
    })
    core = _CoreController(launched["id"], launched["pid"])
    stack.callback(core.stop)
    net.wait_core(core, subnet, dhcp)
    return core


def run(path, worker_user=None):
    if sys.platform != "linux" or os.geteuid() != 0:
        raise FQDBError("Use a Linux administrator to launch the dedicated EasyTier namespace")
    import pwd
    from .network import isolated_network

    user = pwd.getpwnam(worker_user) if worker_user else pwd.getpwuid(int(os.environ.get("SUDO_UID", 0)))
    if user.pw_uid == 0:
        raise FQDBError("Supply --worker-user with an unprivileged local account")
    profile, subnet = _profile(path)
    binary = shutil.which("easytier-core")
    if not binary:
        raise FQDBError("Missing easytier-core on PATH")
    if "public_config" in profile:
        from .swarm import run_public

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
            _worker(net, profile, peer, user, core)
