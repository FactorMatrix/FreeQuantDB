"""Linux crash cleanup helper. Run via python -IS, independently of the fqdb package."""

from contextlib import ExitStack
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys


def _matches(path, fd):
    try:
        return os.path.samestat(path.lstat(), os.fstat(fd))
    except FileNotFoundError:
        return False


def _remove_directory(path, fd):
    # The parent directory is root-controlled. Operate relative to the original
    # directory descriptor, never follow a replacement directory or a symlink.
    if not _matches(path, fd):
        return
    for entry in os.listdir(fd):
        if stat.S_ISDIR(os.stat(entry, dir_fd=fd, follow_symlinks=False).st_mode):
            shutil.rmtree(entry, dir_fd=fd)
        else:
            os.unlink(entry, dir_fd=fd)
    if _matches(path, fd):
        path.rmdir()


def _pin(stack, path, stamp, directory=False):
    flags = os.O_RDONLY | os.O_NOFOLLOW | (os.O_DIRECTORY if directory else 0)
    fd = os.open(path, flags)
    stack.callback(os.close, fd)
    metadata = os.fstat(fd)
    if f"{metadata.st_dev}:{metadata.st_ino}" != stamp or not _matches(path, fd):
        raise ValueError("EasyTier runtime changed before cleanup registration")
    if directory and (metadata.st_uid or metadata.st_mode & 0o022):
        raise ValueError("EasyTier cleanup requires a private administrator-owned directory")
    return fd


def _run():
    name, namespace_stamp, resolver_stamp, state, state_stamp = sys.argv[1:]
    if not re.fullmatch(r"fqdb-et-[a-f0-9]{16}", name):
        raise ValueError("Invalid EasyTier namespace")
    state = Path(state)
    if state.parent != Path("/run") or not re.fullmatch(r"fqdb-et-[a-zA-Z0-9_-]+", state.name):
        raise ValueError("Invalid EasyTier runtime directory")
    namespace = Path("/run/netns") / name
    resolver = Path("/etc/netns") / name
    with ExitStack() as stack:
        return _cleanup(
            name, namespace, _pin(stack, namespace, namespace_stamp),
            [(path, _pin(stack, path, stamp, directory=True)) for path, stamp in (
                (resolver, resolver_stamp), (state, state_stamp),
            )],
        )


def _cleanup(name, namespace, nsfd, directories):
    try:
        os.write(1, b"1")
    except BrokenPipeError:
        pass  # Supervisor died during startup. The inherited descriptors still identify our resources.
    os.read(0, 1)  # Only the supervisor holds the writer; SIGKILL closes it too.

    failure = False
    command = ["nsenter", f"--net=/proc/self/fd/{nsfd}", "--", "nft"]
    try:
        table = subprocess.run(
            [*command, "list", "table", "inet", "fqdb_easytier"],
            pass_fds=(nsfd,),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5,
        )
        if table.returncode == 0:
            cleared = subprocess.run(
                [*command, "-f", "-"],
                pass_fds=(nsfd,),
                input=b"flush set inet fqdb_easytier bt\nflush set inet fqdb_easytier peer\n",
                timeout=5,
            )
            failure = cleared.returncode != 0
    except (OSError, subprocess.TimeoutExpired):
        failure = True
    if _matches(namespace, nsfd):
        try:
            failure |= subprocess.run(["ip", "netns", "del", name], timeout=5).returncode != 0
        except (OSError, subprocess.TimeoutExpired):
            failure = True
    for path, fd in directories:
        try:
            _remove_directory(path, fd)
        except OSError:
            failure = True
    return int(failure)


if __name__ == "__main__":
    raise SystemExit(_run())
