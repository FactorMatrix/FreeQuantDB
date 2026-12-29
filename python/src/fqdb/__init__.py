"""FQDB: one package for data, BitTorrent and the local workbench."""

__version__ = "0.2.9"
PROTOCOL_VERSION = 2
from fqdb.api import (
    add_source,
    check,
    datasets,
    get_price,
    get_schema,
    init,
    register_dataset,
    repair,
    settings,
    subscribe,
    sync,
    tasks,
    update,
)
from . import catalog, jobs, peers, provider, query, sources, web
from .query import download, load, register_alias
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
    "get_schema",
    "register_alias",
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
    "settings",
    "add_source",
    "datasets",
    "tasks",
]

_start_on_import()
del _start_on_import
