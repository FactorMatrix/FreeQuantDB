"""Read Spring's packaged declarations without starting a JVM during a java import."""

from pathlib import Path
from zipfile import ZipFile
import json

from fqdb.util import FQDBError, atomic_json, safe_path, sha256

DESCRIPTION_POINTS_TO_RESOURCE = True


def declaration(name):
    resource = "org/freequantdb/core/" + name
    package = Path(__file__).resolve().parents[1]
    jar_path = package / "_jvm" / "fqdb-core.jar"
    if jar_path.is_file():
        with ZipFile(jar_path) as archive:
            return json.loads(archive.read("BOOT-INF/classes/" + resource))
    return json.loads((package.parents[2] / "backend" / "src" / "main" / "resources" / resource).read_bytes())
