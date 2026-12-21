"""Build the Java core from a checkout and ship it in both Python distributions."""

import json
import os
from pathlib import Path
import platform
import re
import runpy
import shutil
import subprocess
import sys
import tempfile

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
            trim = runpy.run_path(str(ROOT / "scripts/platform_core.py"))["copy_platform_core"]
            trim(jar, destination, platform.machine().lower(), WINDOWS)
        else:
            shutil.copyfile(jar, destination)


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
