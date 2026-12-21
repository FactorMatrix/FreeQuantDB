"""Build and install the public fqdb artifact."""

import configparser
import importlib.util
import json
import os
import shutil
from pathlib import Path
import subprocess
import sys
import tarfile
import zipfile


def test_only_fqdb_is_shipped_and_installed(data_root):
    repo = Path(__file__).resolve().parents[1]
    # Each interpreter builds in its own source tree; concurrent compatibility
    # runs must not share setuptools' build/lib and bdist directories.
    source = data_root / "SYNTHETIC-package-source"
    source.mkdir()
    for name in ("pyproject.toml", "setup.py", "README.md", "LICENSE", "MANIFEST.in"):
        shutil.copy2(repo / name, source / name)
    for name in ("python", "frontend", "libtorrent", "docs", "skills", "examples", "scripts", "tests", "backend"):
        if (repo / name).exists():
            shutil.copytree(
                repo / name,
                source / name,
                ignore=shutil.ignore_patterns("__pycache__", "*.egg-info", ".pytest_cache", "target"),
            )
    (source / "tools").mkdir()
    (source / "tools/local_only_example.py").write_text("# Synthetic private local file\n")
    distribution = data_root / "SYNTHETIC-package-output"
    result = subprocess.run(
        [sys.executable, "-m", "build", "--no-isolation", "--outdir", str(distribution)],
        cwd=source,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    static = source / "frontend"
    static_files = {f"fqdb/frontend/static/{p.relative_to(static).as_posix()}" for p in static.rglob("*") if p.is_file()}
    assert "fqdb/frontend/static/index.html" in static_files
    source_distributions = list(distribution.glob("fqdb-*.tar.gz"))
    assert len(source_distributions) == 1
    with tarfile.open(source_distributions[0]) as archive:
        names = archive.getnames()
        assert not any("/tools/" in name for name in names)
        assert not any("/node_modules/" in name for name in names)
        assert {name.removeprefix("fqdb/frontend/static/") for name in static_files} <= {
            name.partition("/frontend/")[2] for name in names if "/frontend/" in name
        }
        assert any(name.endswith("/libtorrent/fqdb_bt/java_engine.py") for name in names)
        assert not any(name.endswith("/libtorrent/fqdb_bt/engine.py") for name in names)
        jar = archive.extractfile(next(n for n in names if n.endswith("/src/fqdb/_jvm/fqdb-core.jar"))).read()
        assert any(n.endswith("/skills/fqdb/SKILL.md") for n in names)
        assert any(n.endswith("/backend/pom.xml") for n in names)
        assert any(n.endswith("/scripts/frontend/package-lock.json") for n in names)
    wheels = list(distribution.glob("fqdb-*.whl"))
    assert len(wheels) == 1
    with zipfile.ZipFile(wheels[0]) as archive:
        names = archive.namelist()
        from io import BytesIO
        import platform

        wheel_jar = archive.read("fqdb/_jvm/fqdb-core.jar")
        with zipfile.ZipFile(BytesIO(jar)) as source_jar, zipfile.ZipFile(BytesIO(wheel_jar)) as trimmed_jar:
            source_classes = {n: source_jar.read(n) for n in source_jar.namelist() if n.startswith("BOOT-INF/classes/")}
            trimmed_classes = {n: trimmed_jar.read(n) for n in trimmed_jar.namelist() if n.startswith("BOOT-INF/classes/")}
            assert trimmed_classes == source_classes and trimmed_classes
            machine = platform.machine().lower()
            if sys.platform == "linux" and machine in ("x86_64", "amd64"):
                assert any(n.startswith("BOOT-INF/lib/jlibtorrent-linux-x86_64-") for n in trimmed_jar.namelist())
                assert not any(n.startswith(("BOOT-INF/lib/jlibtorrent-windows-", "BOOT-INF/lib/jlibtorrent-linux-arm64-")) for n in trimmed_jar.namelist())
                assert not any(n.startswith("BOOT-INF/lib/sqlite-jdbc-") and "-natives-windows.jar" in n for n in trimmed_jar.namelist())
        assert archive.read("fqdb/bt/java_engine.py") == (source / "libtorrent/fqdb_bt/java_engine.py").read_bytes()
        assert "fqdb/bt/engine.py" not in names
        executable = "java.exe" if os.name == "nt" else "java"
        assert f"fqdb/_jvm/runtime/bin/{executable}" in names
        assert not wheels[0].name.endswith("-any.whl")
        assert not any(name.startswith("free_quant_db/") for name in names)
        assert not any(name.startswith("tools/") for name in names)
        assert not any("/node_modules/" in name or name.startswith("scripts/frontend/") for name in names)
        assert "fqdb/catalog/__init__.py" in names and "fqdb/catalog/models.py" in names
        assert "fqdb/web/__init__.py" in names
        assert {
            "fqdb/web/app.py", "fqdb/backend/controllers/app.py", "fqdb/backend/controllers/access.py",
        }.isdisjoint(names)
        assert "fqdb/api.py" in names and "fqdb/service/daemon.py" not in names
        assert "fqdb/ai/mcp.py" in names
        assert archive.read("fqdb/ai/SKILL.md") == (source / "skills/fqdb/SKILL.md").read_bytes()
        assert not any(name.startswith(("fqdb/frontend/static/", "fqdb/web/static/")) for name in names)
        root = "BOOT-INF/classes/workbench/"
        for asset in [static / "index.html", static / "icons.svg", *list((static / "assets").glob("*"))]:
            assert trimmed_classes[root + asset.relative_to(static).as_posix()] == asset.read_bytes()
        assert root + "app.js" not in trimmed_classes
        metadata = next(name for name in names if name.endswith(".dist-info/METADATA"))
        metadata = archive.read(metadata).decode()
        assert "\nName: fqdb\n" in metadata
        assert "\nRequires-Dist: starlette" not in metadata
        assert "\nRequires-Python: >=3.11\n" in metadata
        assert [name.split("/", 1)[1] for name in names if ".dist-info/licenses/" in name] == [
            "licenses/LICENSE"
        ]
        entry_points = next(name for name in names if name.endswith(".dist-info/entry_points.txt"))
        parser = configparser.ConfigParser()
        parser.read_string(archive.read(entry_points).decode())
        assert dict(parser["console_scripts"]) == {"fqdb": "_fqdb_cli:main"}
        assert "_fqdb_cli.py" in names
    target = data_root / "SYNTHETIC-installed-package"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "install",
            "--no-index",
            "--no-deps",
            "--target",
            str(target),
            str(wheels[0]),
        ],
        cwd=data_root,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    script = r"""
import importlib.util
import json
from pathlib import Path
import sys
root = Path(sys.argv[1])
sys.path.insert(0, str(root))
import fqdb
from fqdb import ai
from fqdb.catalog import models
from fqdb import query
for module in (fqdb, fqdb.ai, fqdb.catalog, fqdb.web, models, query):
    assert Path(module.__file__).is_relative_to(root), module.__file__
assert ai.SKILL_FILE.is_relative_to(root) and ai.SKILL_FILE.is_file() and ai.read_skill()
assert importlib.util.find_spec("free_quant_db") is None
assert callable(fqdb.catalog.add) and callable(fqdb.web.run)
assert importlib.util.find_spec("fqdb.web.app") is None
assert callable(fqdb.download) and callable(fqdb.subscribe)
print(json.dumps({"package":fqdb.__name__, "version":fqdb.__version__, "origin":fqdb.__file__}))
"""
    result = subprocess.run(
        [sys.executable, "-I", "-c", script, str(target)],
        cwd=data_root,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(result.stdout)["package"] == "fqdb"
    script_directory = target / ("Scripts" if os.name == "nt" else "bin")
    assert not (script_directory / ("fqd.exe" if os.name == "nt" else "fqd")).exists()
    if os.name != "nt":
        environment = os.environ | {"PYTHONPATH": str(target)}
        environment.pop("FQDB_AUTOSTART", None)
        result = subprocess.run(
            [str(script_directory / "fqdb"), "--help"],
            cwd=data_root,
            env=environment,
            capture_output=True,
            text=True,
            timeout=20,
        )
        assert result.returncode == 0 and "usage: fqdb" in result.stdout
        assert "gateway" in result.stdout and "catalog" in result.stdout
        assert "serve" not in result.stdout
        assert not (Path(environment["HOME"]) / ".fqdb").exists()
    assert importlib.util.find_spec("free_quant_db") is None
