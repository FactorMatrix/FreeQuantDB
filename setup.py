"""Thin setuptools build hook delegating Java/JRE packaging logic to scripts/build_backend.py."""

from pathlib import Path
import runpy

from setuptools import Distribution, find_packages, setup
from setuptools.command.bdist_wheel import bdist_wheel
from setuptools.command.build_py import build_py
from setuptools.command.sdist import sdist


ROOT = Path(__file__).resolve().parent
BACKEND = runpy.run_path(str(ROOT / "scripts/build_backend.py"))
BACKEND["validate_cross_build_env"]()


class BuildPy(build_py):
    def run(self):
        super().run()
        BACKEND["build_package_assets"](self.build_lib, editable=self.editable_mode)


class PlatformDistribution(Distribution):
    def has_ext_modules(self):
        # The JRE is OS/architecture specific; the Python API has no CPython ABI dependency.
        return True


class PlatformWheel(bdist_wheel):
    def get_tag(self):
        _, _, platform = super().get_tag()
        return "py3", "none", "win_amd64" if BACKEND["WINE"] else platform


class SourceDistribution(sdist):
    def make_release_tree(self, base_dir, files):
        super().make_release_tree(base_dir, files)
        BACKEND["copy_core"](Path(base_dir) / "python/src")


setup(
    packages=[*find_packages("python/src"), "fqdb.bt"],
    package_dir={"": "python/src", "fqdb.bt": "libtorrent/fqdb_bt"},
    distclass=PlatformDistribution,
    cmdclass={"build_py": BuildPy, "bdist_wheel": PlatformWheel, "sdist": SourceDistribution},
)
