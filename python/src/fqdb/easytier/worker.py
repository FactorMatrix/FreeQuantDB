"""Initialize an isolated data directory through the Java runtime."""
from pathlib import Path

from fqdb.backend.spring import manage


def initialize(instance):
    return Path(manage("easytier.instance_init", {"directory": str(Path(instance).absolute())}))
