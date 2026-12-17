"""Build the Java core from a checkout and ship it in both Python distributions."""

import json
import os
from io import BytesIO
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tempfile
from zipfile import ZipFile

from setuptools import Distribution, find_packages, setup
from setuptools.command.bdist_wheel import bdist_wheel
from setuptools.command.build_py import build_py
from setuptools.command.sdist import sdist


ROOT = Path(__file__).resolve().parent
PACKAGE_JAR = Path("fqdb/_jvm/fqdb-core.jar")
# Optional x64 Linux build host. The supplied Windows JRE must execute both checks.
WINE = os.environ.get("FQDB_BUILD_WINDOWS_WINE")
WINDOWS = sys.platform == "win32" or bool(WINE)
if WINE and (sys.platform != "linux" or platform.machine().lower() not in {"x86_64", "amd64"}
             or not os.environ.get("FQDB_BUILD_JAVA_RUNTIME")):
    raise RuntimeError("Windows cross-builds require Linux x64, Wine and FQDB_BUILD_JAVA_RUNTIME.")


def java_command(runtime):
    executable = runtime / "bin" / ("java.exe" if WINDOWS else "java")
    return [WINE, str(executable)] if WINE else [str(executable)]


def copy_core(package_root, *, wheel=False):
    jar = ROOT / "python/src" / PACKAGE_JAR
    if not jar.is_file():
        maven = shutil.which("mvn")
        if not maven:
            raise RuntimeError(
                "Building a FreeQuantDB checkout requires Maven and JDK 17. "
                "Source distributions include the core JAR. Wheels also include the Java runtime."
            )
        subprocess.run(
            [maven, "--batch-mode", "--no-transfer-progress", "-DskipTests", "package"],
            cwd=ROOT / "backend",
            check=True,
        )
        jar = ROOT / "backend/target/fqdb-core.jar"
    destination = Path(package_root) / PACKAGE_JAR
    destination.parent.mkdir(parents=True, exist_ok=True)
    if not destination.exists() or not destination.samefile(jar):
        if wheel:
            copy_platform_core(jar, destination)
        else:
            shutil.copyfile(jar, destination)


def copy_platform_core(jar, destination):
    machine = platform.machine().lower()
    if WINDOWS and machine in ("amd64", "x86_64"):
        torrent, sqlite = "windows", "windows"
    elif sys.platform == "linux" and machine in ("amd64", "x86_64"):
        torrent, sqlite = "linux-x86_64", "linux"
    elif sys.platform == "linux" and machine in ("arm64", "aarch64"):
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


def link_runtime(destination):
    if destination.exists():
        shutil.rmtree(destination)
    modules = (ROOT / "backend/runtime-modules.txt").read_text().strip()
    supplied = os.environ.get("FQDB_BUILD_JAVA_RUNTIME")
    if supplied:
        # A container build can reuse an already linked runtime for its target architecture.
        runtime = Path(supplied)
        shutil.copytree(runtime, destination)
    else:
        jlink_name = "jlink.exe" if os.name == "nt" else "jlink"
        home = os.environ.get("JAVA_HOME")
        jlink = Path(home, "bin", jlink_name) if home else shutil.which(jlink_name)
        if not jlink or not Path(jlink).is_file():
            raise RuntimeError("Building a platform wheel requires JDK 17 with jlink.")
        subprocess.run([
            str(jlink), "--module-path", str(Path(jlink).resolve().parents[1] / "jmods"),
            "--add-modules", modules,
            "--strip-debug", "--no-header-files", "--no-man-pages", "--compress=1", "--output", str(destination),
        ], check=True)
    if sys.platform == "linux" and not WINDOWS:
        # Jackson uses java.beans from java.desktop. Our headless subprocess never opens X11 or ALSA.
        for library in ("libawt_xawt.so", "libjsound.so", "libjawt.so", "libsplashscreen.so"):
            (destination / "lib" / library).unlink(missing_ok=True)
    java = java_command(destination)
    settings = subprocess.run([*java, "-XshowSettings:properties", "-version"],
                              capture_output=True, text=True, errors="replace", check=True).stderr
    machine = platform.machine().lower()
    expected_arch = {"x86_64": "amd64", "arm64": "aarch64"}.get(machine, machine)
    if not re.search(r"(?m)^\s*java\.specification\.version\s*=\s*17\s*$", settings) or not re.search(
        rf"(?m)^\s*os\.arch\s*=\s*{re.escape(expected_arch)}\s*$", settings
    ):
        raise RuntimeError(f"The platform wheel requires Java 17 for {machine}.")
    if WINDOWS and not re.search(r"(?m)^\s*os\.name\s*=\s*Windows", settings):
        raise RuntimeError("Expected a Windows Java runtime")
    installed = subprocess.check_output([*java, "--list-modules"], text=True)
    missing = set(modules.split(",")) - {line.split("@", 1)[0] for line in installed.splitlines()}
    if missing:
        raise RuntimeError(f"The platform runtime lacks required modules: {', '.join(sorted(missing))}")


class BuildPy(build_py):
    def run(self):
        super().run()
        assets = ROOT / "frontend"
        for source in assets.rglob("*"):
            if source.suffix in {".html", ".css", ".js", ".png", ".svg", ".woff2", ".txt"} and source.is_file():
                destination = Path(self.build_lib) / "fqdb/frontend/static" / source.relative_to(assets)
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, destination)
        skill = ROOT / "skills/fqdb/SKILL.md"
        if skill.is_file():
            destination = Path(self.build_lib) / "fqdb/ai/SKILL.md"
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(skill, destination)
        copy_core(self.build_lib, wheel=not self.editable_mode)
        if not self.editable_mode:
            jar = Path(self.build_lib) / PACKAGE_JAR
            runtime = jar.parent / "runtime"
            link_runtime(runtime)
            verify_java_bt(jar, runtime)


def verify_java_bt(jar, runtime):
    request = {"kind": "management", "operation": "bt.session.capabilities", "args": {}}
    # Wine does not implement the Windows JVM's available() on anonymous stdin pipes.
    with tempfile.TemporaryFile() as stdin:
        stdin.write(f"1\t{json.dumps(request)}\n".encode())
        stdin.seek(0)
        result = subprocess.run([*java_command(runtime), "-jar", os.path.relpath(jar) if WINE else str(jar)],
                                stdin=stdin, text=True, encoding="utf-8", capture_output=True, timeout=90)
    response = result.stdout.strip().partition("\t")[2]
    if result.returncode or not response or json.loads(response).get("result") != {"peer_classes": True}:
        raise RuntimeError("The wheel requires the patched JNI artifacts. Run scripts/install_jlibtorrent_artifacts.sh <native-jars> before building the core.")


class PlatformDistribution(Distribution):
    def has_ext_modules(self):
        # The JRE is OS/architecture specific; the Python API has no CPython ABI dependency.
        return True


class PlatformWheel(bdist_wheel):
    def get_tag(self):
        _, _, platform = super().get_tag()
        return "py3", "none", "win_amd64" if WINE else platform


class SourceDistribution(sdist):
    def make_release_tree(self, base_dir, files):
        super().make_release_tree(base_dir, files)
        copy_core(Path(base_dir) / "python/src")


setup(
    packages=[*find_packages("python/src"), "fqdb.bt"],
    package_dir={"": "python/src", "fqdb.bt": "libtorrent/fqdb_bt"},
    distclass=PlatformDistribution,
    cmdclass={"build_py": BuildPy, "bdist_wheel": PlatformWheel, "sdist": SourceDistribution},
)
