"""Create an authored catalog package from standardized local Parquet."""

from pathlib import Path

from .. import __version__
from ..backend.spring import wait_native_job


def describe_public_package(store, catalog_path, input_path):
    return wait_native_job("publication.describe", {
        "root": str(store.root), "path": catalog_path, "source": str(Path(input_path).expanduser().resolve()),
        "creator": f"FreeQuantDB/{__version__}",
    })["value"]
