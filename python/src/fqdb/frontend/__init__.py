"""Read the Vue workbench from the source checkout or the installed Spring JAR."""

from pathlib import Path
import zipfile

_package = Path(__file__).resolve().parent.parent
if _package.parent.name == "src" and (_package.parents[2] / "frontend").is_dir():
    STATIC_DIR = _package.parents[2] / "frontend"
else:
    STATIC_DIR = zipfile.Path(_package / "_jvm/fqdb-core.jar", "BOOT-INF/classes/workbench/")
