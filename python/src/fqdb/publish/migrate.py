"""Copy one explicitly selected legacy publication into a magnet catalog."""

from pathlib import Path

from ..backend.spring import manage
from ..catalog.magnet_manifest import json_object
from ..catalog.models import Entry
from ..schema.base import Dataset
from ..util import FQDBError, safe_path
from .publisher import import_native_publication


def migrate_package(store, source, *, dataset, frequency, period):
    source = Path(source).expanduser().resolve()
    if source == store.root or source in store.root.parents or store.root in source.parents:
        raise FQDBError("Use separate source and destination roots for migration")
    manifest = json_object((source / "torrents/index.json").read_bytes())
    entries = manifest.get("entries")
    chosen = manage("publication.migrate", {
        "schema_version": manifest.get("schema_version"), "dataset": dataset, "frequency": frequency, "period": period,
        "entries": [{k: item.get(k) for k in ("dataset", "frequency", "period", "version")} for item in entries]
        if isinstance(entries, list) else None,
    })
    entry = Entry(**entries[chosen]).validate(store.root)
    schemas = [Dataset(**record) for record in manifest["datasets"] if record.get("id") == dataset]
    metadata_path = Path(entry.file).relative_to("data").with_suffix(".torrent")
    metadata = safe_path(source / "torrents", metadata_path.as_posix()).read_bytes()
    data = safe_path(source, entry.file)
    previous = store.dataset(dataset, required=False)
    action = manage("publication.migration_schema", {
        "available": len(schemas) == 1 and frequency in schemas[0].frequencies, "registered": previous is not None,
        "confirmed": bool(previous and previous.units_confirmed),
        "same": bool(previous and schemas and previous.to_dict() == schemas[0].to_dict()),
    })
    if action == "register":
        store.register(schemas[0])
    return import_native_publication(store, entry, data, metadata)
