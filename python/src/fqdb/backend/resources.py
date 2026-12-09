"""Read Spring's packaged declarations without starting a JVM during a Python import."""

from functools import lru_cache
import json
from pathlib import Path
from zipfile import ZipFile


@lru_cache(maxsize=4)
def declaration(name):
    resource = "org/freequantdb/core/" + name
    package = Path(__file__).resolve().parents[1]
    jar = package / "_jvm/fqdb-core.jar"
    if jar.is_file():
        with ZipFile(jar) as archive:
            return json.loads(archive.read("BOOT-INF/classes/" + resource))
    return json.loads((package.parents[2] / "backend/src/main/resources" / resource).read_bytes())
