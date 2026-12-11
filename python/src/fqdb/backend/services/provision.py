"""Bridge rich publication contracts and extension callbacks to local Java seed admission."""

from functools import lru_cache
from pathlib import Path

from fqdb import __version__
from fqdb.backend.spring import core, manage, wait_native_job
from fqdb.catalog.magnet import default_catalog_source
from fqdb.catalog.models import Entry
from fqdb.catalog.remote import source_root
from fqdb.schema.digest import readable_contract_hashes
from fqdb.validation.files import validate_parquet


def selected(entry, settings):
    return manage("seeding.select", {
        "scopes": settings["provider_scopes"], "start": settings["provider_start"], "end": settings["provider_end"],
        "entries": [{"id": entry.info_hash, "scope": f"{entry.dataset}/{entry.frequency}",
                     "first": entry.start, "last": entry.end}],
    }) == [entry.info_hash]


def prepare(service, settings, *, cancelled):
    schema = lru_cache(maxsize=None)(service.store.dataset)

    def extension(request):
        entry = Entry(**request["entry"])
        action = request["action"]
        if action == "verify":
            service.verify(entry)
            return True
        descriptor = schema(entry.dataset)
        if action == "quality":
            validate_parquet(Path(request["file"]), entry, descriptor, root=service.store.root)
            return True
        if action == "contract":
            return {"units": descriptor.units_confirmed, "timezone": descriptor.timezone, "source": descriptor.source,
                    "license": descriptor.license, "synthetic": descriptor.synthetic,
                    "hashes": list(readable_contract_hashes(descriptor, entry.frequency))}
        raise ValueError("Unknown provider extension")

    callback = core.register_job_callback(extension)
    try:
        with service.lock:
            if cancelled():
                return {}
            manage("provider.open_preparation", {"callback": callback})
            service.preparation = callback
        return wait_native_job("provider.prepare_inventory", {
            "root": str(service.store.root), "settings": settings, "callback": callback,
            "primary": source_root(default_catalog_source()), "creator": f"FreeQuantDB/{__version__}",
        })
    finally:
        with service.lock:
            if service.preparation == callback:
                service.cancel_preparation()
        core.unregister_job_callback(callback)
