"""One Linux network namespace and outbound-only IPv4 NAT for an EasyTier instance."""

from contextlib import ExitStack, contextmanager
from ipaddress import IPv4Address, IPv4Network, collapse_addresses, ip_network
import json
import os
from pathlib import Path
import re
import secrets
import select
import shutil
import subprocess
import sys
import time

from .util import FQDBError


_TUN = "fqdbtun0"
_TAP = "fqdbwan0"
_TABLE = "fqdb_easytier"
_PRIVATE_MOUNT = ["unshare", "--mount", "--propagation", "private"]
# Underlay connections go to Internet peers. DNS is handled by slirp's virtual resolver.
_NON_PUBLIC = (
    "0.0.0.0/8 10.0.0.0/8 100.64.0.0/10 127.0.0.0/8 169.254.0.0/16 172.16.0.0/12 "
    "192.0.0.0/24 192.0.2.0/24 192.88.99.0/24 192.168.0.0/16 198.18.0.0/15 "
    "198.51.100.0/24 203.0.113.0/24 224.0.0.0/4 240.0.0.0/4"
)


def _underlay_exclusions():
    routes = json.loads(_command(["ip", "-j", "-4", "route", "show", "scope", "link"]))
    # Include directly attached public LANs, as well as private/reserved address space.
    networks = [ip_network(row["dst"], strict=False) for row in routes if row.get("dst") != "default"]
    networks.extend(IPv4Network(cidr) for cidr in _NON_PUBLIC.split())
    return ", ".join(str(n) for n in collapse_addresses(networks))


def _policy(ip, exclusions):
    return f"""table inet {_TABLE} {{
    set bt {{ type inet_service; }}
    set peer {{ type ipv4_addr . inet_service; }}
    chain input {{ type filter hook input priority filter; policy drop;
        iifname "lo" accept
        iifname "{_TAP}" ct direction reply ct state established,related accept
        iifname "{_TUN}" ip daddr {ip} tcp dport @bt ct direction original counter accept
        iifname "{_TUN}" ip daddr {ip} ip saddr . tcp sport @peer ct direction reply ct state established accept
        iifname "{_TUN}" counter drop
    }}
    chain forward {{ type filter hook forward priority filter; policy drop;
        iifname "{_TUN}" counter drop
    }}
    chain output {{ type filter hook output priority filter; policy drop;
        oifname "lo" accept
        oifname "{_TUN}" ip saddr {ip} tcp sport @bt ct direction reply ct state established accept
        oifname "{_TUN}" ip saddr {ip} ip daddr . tcp dport @peer ct direction original accept
        oifname "{_TAP}" meta skuid 0 ip daddr 10.0.2.3 meta l4proto {{ tcp, udp }} th dport 53 accept
        oifname "{_TAP}" ip daddr {{ {exclusions} }} drop
        oifname "{_TAP}" meta skuid 0 meta nfproto ipv4 meta l4proto {{ tcp, udp }} accept
    }}
}}
"""


def _command(argv, *, rules=None):
    # Commands here contain only namespace names, port numbers, or network addresses.
    proc = subprocess.run(argv, input=rules, capture_output=True, text=True, timeout=10)
    if proc.returncode:
        raise FQDBError(f"{Path(argv[0]).name} failed: {proc.stderr.strip()}")
    return proc.stdout


def _address(value):
    address = IPv4Address(value)
    if address.is_unspecified or address.is_loopback or address.is_multicast or address.is_link_local:
        raise FQDBError("An explicit unicast EasyTier IPv4 address is required")
    if address in IPv4Network("10.0.2.0/24"):
        raise FQDBError("The EasyTier address overlaps the isolated NAT subnet")
    return str(address)


def _port(value):
    if type(value) is not int or not 0 < value <= 65535:
        raise FQDBError("An actual TCP port from 1 to 65535 is required")
    return value


class _IsolatedNetwork:
    interface = _TUN

    def __init__(self, name, ip, exclusions=None):
        self.name = name
        self.ip = ip
        self.exclusions = exclusions
        self.prefix = ["ip", "netns", "exec", name]
        self.nat = None
        self.reaper = None

    def _nft(self, rules):
        _command([*self.prefix, "nft", "-f", "-"], rules=rules)

    def check(self):
        if self.reaper is not None and self.reaper.poll() is not None:
            raise FQDBError("The EasyTier crash cleanup process stopped")
        if self.nat is None or self.nat.poll() is not None:
            raise FQDBError("The isolated EasyTier underlay has stopped")

    def check_rpc(self, port, owner_pid):
        """Verify what the running core actually bound, including IPv6 wildcard listeners."""
        port = _port(port)
        deadline = time.monotonic() + 3
        while True:
            self.check()
            listing = _command([*self.prefix, "ss", "-Hlnpt", f"sport = :{port}"])
            sockets = listing.splitlines()
            if sockets:
                expected = {f"127.0.0.1:{port}", f"127.0.0.1%lo:{port}"}
                if all(
                    line.split()[3] in expected and re.search(rf"\bpid={int(owner_pid)},", line)
                    for line in sockets
                ):
                    return
                raise FQDBError("EasyTier management must listen exclusively on the namespace loopback")
            if time.monotonic() >= deadline:
                raise FQDBError("No loopback management listener from the EasyTier core")
            time.sleep(0.1)

    def _replace(self, name, element=None):
        # One netlink transaction; established flows also match the current set on every packet.
        commands = f"flush set inet {_TABLE} {name}\n"
        if element is not None:
            commands += f"add element inet {_TABLE} {name} {{ {element} }}\n"
        self._nft(commands)

    def revoke(self):
        try:
            self._nft(f"flush set inet {_TABLE} bt\nflush set inet {_TABLE} peer\n")
        except BaseException:
            if self.nat is not None:
                _stop(self.nat)
            raise

    def allow_peer(self, ip, port):
        """Permit a locally configured outbound BT/TCP destination and its replies."""
        self.allow_peers(((ip, port),))

    def allow_peers(self, peers):
        """Atomically replace the allowed overlay TCP destinations and their replies."""
        try:
            self.check()
            elements = ", ".join(f"{_address(ip)} . {_port(port)}" for ip, port in peers)
            self._replace("peer", elements or None)
        except BaseException:
            self.revoke()
            raise

    def configure_address(self, address):
        """Select the actual overlay address before any BT ports are opened."""
        ip = _address(address)
        self._nft(f"delete table inet {_TABLE}\n" + _policy(ip, self.exclusions))
        self.ip = ip

    def allow_port(self, port, owner_pid=None):
        """Publishable only after the exact TCP socket and the installed policy are verified."""
        try:
            self.check()
            port = _port(port)
            devices = json.loads(_command([*self.prefix, "ip", "-j", "-4", "address", "show", "dev", _TUN]))
            if not any(a["local"] == self.ip for dev in devices for a in dev["addr_info"]):
                raise FQDBError("EasyTier virtual address is absent from the dedicated TUN interface")
            sockets = _command([*self.prefix, "ss", "-4Hlnpt"])
            for line in sockets.splitlines():
                columns = line.split(None, 5)
                if columns[3] in (f"{self.ip}:{port}", f"{self.ip}%{_TUN}:{port}") and (
                    owner_pid is None or re.search(rf"\bpid={int(owner_pid)},", line)
                ):
                    break
            else:
                raise FQDBError("The BT worker has no TCP listener at the announced EasyTier endpoint")
            self._replace("bt", port)
            objects = json.loads(
                _command([*self.prefix, "nft", "-n", "-j", "list", "table", "inet", _TABLE])
            )["nftables"]
            policies = {obj["chain"]["hook"]: obj["chain"]["policy"] for obj in objects if "chain" in obj}
            ports = next(
                obj["set"].get("elem", []) for obj in objects if obj.get("set", {}).get("name") == "bt"
            )
            if ports != [port] or policies != dict.fromkeys(("input", "forward", "output"), "drop"):
                raise FQDBError("The isolated firewall does not match the requested one-port policy")
        except BaseException:
            self.revoke()
            raise


def _stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def _start_nat(network, stack):
    # The kernel closes the sole writer if the supervisor dies, also on SIGKILL.
    exit_read, exit_write = os.pipe()
    stack.callback(os.close, exit_write)
    with ExitStack() as launch:
        launch.callback(os.close, exit_read)
        ready_read, ready_write = os.pipe()
        launch.callback(os.close, ready_read)
        with os.fdopen(ready_write, "wb") as ready:
            proc = subprocess.Popen(
                [
                    # Some slirp versions detach an old mount tree after pivot_root.
                    # Make *all* inherited mounts private before its sandbox starts.
                    *_PRIVATE_MOUNT,
                    "--",
                    "slirp4netns",
                    "--configure",
                    "--disable-host-loopback",
                    "--enable-sandbox",
                    "--enable-seccomp",
                    "--netns-type=path",
                    f"--ready-fd={ready.fileno()}",
                    f"--exit-fd={exit_read}",
                    f"/run/netns/{network.name}",
                    _TAP,
                ],
                pass_fds=(ready.fileno(), exit_read),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
            )
            stack.callback(_stop, proc)
        if not select.select([ready_read], [], [], 10)[0] or os.read(ready_read, 1) != b"1":
            raise FQDBError("slirp4netns failed to initialize the isolated outbound network")
        network.nat = proc
        network.check()


def _finish_reaper(proc):
    proc.stdin.close()
    if proc.wait(timeout=15):
        raise FQDBError("EasyTier crash cleanup failed")


def _start_reaper(net, resolver, state_dir, cleanup):
    with ExitStack() as fds:

        def pin(path, flags):
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | flags)
            fds.callback(os.close, fd)
            return fd

        namespace_fd = pin(Path("/run/netns") / net.name, 0)
        resolver_fd = pin(resolver, os.O_DIRECTORY)
        pinned = [namespace_fd, resolver_fd]
        arguments = [net.name, str(namespace_fd), str(resolver_fd)]
        if state_dir is not None:
            state_fd = pin(state_dir, os.O_DIRECTORY)
            pinned.append(state_fd)
            arguments.extend((str(state_dir), str(state_fd)))
        proc = subprocess.Popen(
            [sys.executable, "-IS", str(Path(__file__).with_name("easytier_reaper.py")), *arguments],
            pass_fds=pinned,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            start_new_session=True,
        )
        cleanup.callback(_finish_reaper, proc)
        with proc.stdout as ready:
            if not select.select([ready], [], [], 10)[0] or ready.read(1) != b"1":
                raise FQDBError("Could not register EasyTier crash cleanup")
        net.reaper = proc


@contextmanager
def isolated_network(virtual_ip, state_dir=None):
    """Yield a fresh fail-closed namespace. Only EasyTier runs as root inside it."""
    ip = _address(virtual_ip)
    if os.geteuid() != 0:
        raise FQDBError(
            "Creating an isolated EasyTier network requires Linux network administrator privileges"
        )
    for binary in ("ip", "ss", "nft", "slirp4netns", "sysctl", "unshare", "nsenter"):
        if shutil.which(binary) is None:
            raise FQDBError(f"Missing EasyTier isolation dependency: {binary}")
    exclusions = _underlay_exclusions()
    net = _IsolatedNetwork(f"fqdb-et-{secrets.token_hex(8)}", ip, exclusions)
    with ExitStack() as cleanup, ExitStack() as stack:
        _command(["ip", "netns", "add", net.name])
        stack.callback(_command, ["ip", "netns", "del", net.name])
        # ip netns exec bind-mounts only this instance's resolver into the child mount namespace.
        resolver_dir = Path("/etc/netns") / net.name
        resolver_dir.mkdir(parents=True, mode=0o700)
        stack.callback(resolver_dir.rmdir)
        _start_reaper(net, resolver_dir, state_dir, cleanup)
        resolver = resolver_dir / "resolv.conf"
        stack.callback(resolver.unlink, missing_ok=True)
        resolver.write_text("nameserver 10.0.2.3\n", encoding="ascii")
        # A container can inherit ip_forward=1 and mount /proc/sys read-only. A fresh
        # private proc mount exposes only this namespace's network sysctl for the write.
        _command(
            [*net.prefix, *_PRIVATE_MOUNT, "--mount-proc", "--", "sysctl", "-qw", "net.ipv4.ip_forward=0"]
        )
        if _command([*net.prefix, "sysctl", "-n", "net.ipv4.ip_forward"]).strip() != "0":
            raise FQDBError("Could not disable IPv4 forwarding in the dedicated EasyTier namespace")
        net._nft(_policy(ip, exclusions))
        _start_nat(net, stack)
        stack.callback(net.revoke)
        yield net
