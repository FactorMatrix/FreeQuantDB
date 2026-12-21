"""Select the runtime libraries used by one wheel or container architecture."""
from io import BytesIO
import re
import shutil
import sys
from zipfile import ZipFile


def copy_platform_core(jar, destination, machine, windows):
    if windows and machine in ("amd64", "x86_64"):
        torrent, sqlite = "windows", "windows"
    elif not windows and sys.platform == "linux" and machine in ("amd64", "x86_64"):
        torrent, sqlite = "linux-x86_64", "linux"
    elif not windows and sys.platform == "linux" and machine in ("arm64", "aarch64"):
        torrent, sqlite = "linux-arm64", "linux"
    else:
        shutil.copyfile(jar, destination)
        return
    arm = machine in ("arm64", "aarch64")
    arch = "aarch64" if arm else "x86_64"
    os_label = "Windows" if sqlite == "windows" else "Linux"
    native_resources = {
        "sqlite-jdbc-": (f"org/sqlite/native/{os_label}/{arch}/", f"org/sqlite/native/Linux-Musl/{arch}/"),
        "jna-": (f"com/sun/jna/{'win32' if sqlite == 'windows' else 'linux'}-{'aarch64' if arm else 'x86-64'}/",),
        "snappy-java-": (f"org/xerial/snappy/native/{os_label}/{arch}/",),
        "zstd-jni-": (f"{'win' if sqlite == 'windows' else 'linux'}/{'aarch64' if arm else 'amd64'}/",),
    }
    native_torrent = re.compile(r"BOOT-INF/lib/jlibtorrent-(windows|linux-arm64|linux-x86_64)-.+\.jar")
    native_sqlite = re.compile(r"BOOT-INF/lib/sqlite-jdbc-.+-natives-(linux|windows)\.jar")
    with ZipFile(jar) as source:
        excluded = set()
        for name in source.namelist():
            torrent_match = native_torrent.fullmatch(name)
            sqlite_match = native_sqlite.fullmatch(name)
            if (torrent_match and torrent_match[1] != torrent) or (sqlite_match and sqlite_match[1] != sqlite):
                excluded.add(name)
        with ZipFile(destination, "w") as output:
            for member in source.infolist():
                if member.filename in excluded:
                    continue
                body = source.read(member)
                if member.filename == "BOOT-INF/classpath.idx":
                    remove_lines = {f'- "{name}"'.encode() for name in excluded}
                    body = b"".join(line for line in body.splitlines(keepends=True) if line.strip() not in remove_lines)
                elif member.filename.startswith("BOOT-INF/lib/"):
                    name = member.filename.removeprefix("BOOT-INF/lib/")
                    prefixes = next((paths for library, paths in native_resources.items() if name.startswith(library)), ())
                    if prefixes:
                        body = platform_jar(body, prefixes)
                # Spring Boot opens nested dependencies in place. Preserve stored entries.
                output.writestr(member, body)


def platform_jar(body, resource_prefixes):
    native_extensions = (".a", ".so", ".dll", ".dylib", ".jnilib")
    with ZipFile(BytesIO(body)) as source:
        entries = source.infolist()
        natives = [member.filename for member in entries if member.filename.endswith(native_extensions)]
        if not natives or not any(name.startswith(resource_prefixes) for name in natives):
            return body
        if any(member.filename.startswith("META-INF/") and member.filename.endswith((".SF", ".RSA", ".DSA", ".EC"))
               for member in entries):
            return body
        excluded = {name for name in natives if not name.startswith(resource_prefixes)}
        buffer = BytesIO()
        with ZipFile(buffer, "w") as output:
            for member in entries:
                if member.filename not in excluded:
                    output.writestr(member, source.read(member))
        return buffer.getvalue()


if __name__ == "__main__":
    _, source, output, target = sys.argv
    copy_platform_core(source, output, {"amd64": "x86_64", "arm64": "aarch64"}[target], False)
