"""FQDB: one package for data, BitTorrent and the local workbench."""

__version__ = "0.2.0rc2"
from fqdb.api import (
    add_source,
    check,
    datasets,
    get_price,
    init,
    register_dataset,
    repair,
    subscribe,
    sync,
    tasks,
    update,
)
from . import catalog, jobs, peers, provider, query, sources, web
from .query import download, load
from .startup import start_on_import as _start_on_import


__all__ = [
    "__version__",
    "init",
    "download",
    "sync",
    "update",
    "load",
    "query",
    "get_price",
    "check",
    "repair",
    "catalog",
    "sources",
    "jobs",
    "peers",
    "provider",
    "web",
    "subscribe",
    "register_dataset",
    "add_source",
    "datasets",
    "tasks",
]

_start_on_import()
del _start_on_import
