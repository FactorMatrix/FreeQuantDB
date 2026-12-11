"""Prepare explicitly requested local sharing using private native metadata."""

from dataclasses import replace
from functools import lru_cache
from itertools import chain

from fqdb.backend.spring import manage
from fqdb.bt.torrents import create_metadata, torrent_cache_path, check_metadata, verify_pieces
from fqdb.catalog.magnet import MagnetCatalog
from fqdb.catalog.models import Entry
from fqdb.publish.paths import current_hash, resolve_file
from fqdb.schema.digest import readable_contract_hashes
from fqdb.util import FQDBError, atomic_bytes, safe_path, sha256
from fqdb.validation.files import validate_parquet


@lru_cache(maxsize=32)
def permits_seed_verification(status):
    return manage("provider.task", {"status": status})


def selected_ids(entries, settings):
    choices = []
    for entry in entries:
        days = (entry.start, entry.end) if entry.sparse else entry.days
        choices.append({"id": entry.info_hash, "scope": f"{entry.dataset}/{entry.frequency}",
                        "first": min(days, default=None), "last": max(days, default=None)})
    if not choices:
        return set()
    return set(manage("seeding.select", {"entries": choices, "scopes": settings["provider_scopes"],
                                         "start": settings["provider_start"], "end": settings["provider_end"]}))


def selected(entry, settings):
    return entry.info_hash in selected_ids([entry], settings)


def _metadata(root, entry, path):
    """Rebuild absent metadata only if the file has the original swarm identity."""
    cached = torrent_cache_path(root, entry)
    if cached.exists():
        try:
            payload = cached.read_bytes()
            return check_metadata(payload, entry, root)["size"], False, payload
        except Exception as exc:
            raise FQDBError(f"invalid_torrent_metadata: {exc}") from exc
    identity, payload = create_metadata(path)
    manage("provider.metadata", {"expected": entry.info_hash, "actual": identity})
    size = check_metadata(payload, entry, root)["size"]
    try:
        atomic_bytes(cached, payload, immutable=True)
    except FileExistsError:
        payload = cached.read_bytes()
        size = check_metadata(payload, entry, root)["size"]
    return size, True, payload


def _fresh(path, snapshot, entry, evidence):
    if not evidence or not snapshot.is_file():
        return False
    before = path.stat()
    original = snapshot.stat()
    return manage("provider.fresh", {
        "visible": [before.st_size, before.st_mtime_ns], "snapshot": [original.st_size, original.st_mtime_ns],
        "recorded": [evidence["size"], evidence["mtime_ns"]], "size_matches": before.st_size == entry.size,
    })


def _prepare_rich(store, entry, path, fresh, verify_seed):
    schema = store.dataset(entry.dataset)
    manage("provider.provenance", {
        "units": schema.units_confirmed, "timezone": entry.timezone == schema.timezone,
        "source": entry.source == schema.source, "license": entry.license == schema.license,
        "synthetic": entry.synthetic == schema.synthetic,
        "schema": not entry.schema_hash or entry.schema_hash in readable_contract_hashes(schema, entry.frequency),
    })
    before = path.stat()
    if not fresh:
        if before.st_size != entry.size or sha256(path) != entry.sha256:
            raise FQDBError("data_invalid: local bytes differ from the trusted publication")
        validate_parquet(path, entry, schema)
    _, rebuilt, payload = _metadata(store.root, entry, path)
    if (not fresh or rebuilt) and not verify_pieces(payload, path):
        raise FQDBError("data_invalid: local BT piece hashes differ")
    after = path.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise FQDBError("file_changed_during_check")
    if not fresh or current_hash(store.root, entry) != entry.info_hash:
        store.stage_entry(entry, path)
        if not fresh:
            verify_seed(entry)
        store.activate(entry)
    return rebuilt


def prepare(store, verify_seed, settings, *, cancelled):
    root = store.root
    issues, prepared, checked = [], 0, 0
    cached = store.verified_versions()

    def issue(reason, *, entry=None, file=None, detail=""):
        item = {"reason": reason}
        if entry is not None:
            item["entry"] = entry.to_dict()
        if file is not None:
            item["file"] = file
        if detail:
            item["detail"] = detail
        issues.append(item)

    catalog = MagnetCatalog(root).scan()
    candidates = {e.info_hash: e for e in store.entries(latest=settings["seed_old_versions"] is False)}
    if not settings["seed_old_versions"]:
        candidates.update({e.info_hash: e for e, _ in store.active()})
    incoming = []
    discover = manage("provider.discover", {
        "known": list(candidates), "scopes": settings["provider_scopes"],
        "packages": [{"id": p["info_hash"], "scope": p["scope"]} for p in catalog["packages"]],
    })
    for position in discover:
        if cancelled():
            break
        package = catalog["packages"][position]
        if not safe_path(root, package["file"]).is_file():
            continue
        try:
            entry = Entry.from_magnet(
                package["dataset"], package["frequency"], package["period"], package["magnet"]
            )
            incoming.append((replace(entry, size=package["size_bytes"]), package["file"]))
        except FQDBError as exc:
            issue("catalog_invalid", file=package["file"], detail=str(exc))

    included = selected_ids(chain(candidates.values(), (entry for entry, _ in incoming)), settings)
    for entry, file in incoming:
        if cancelled():
            break
        if entry.info_hash not in included or entry.info_hash in candidates:
            continue
        try:
            candidates[entry.info_hash] = store.add_magnet(entry)
        except FQDBError as exc:
            issue("catalog_invalid", file=file, detail=str(exc))
    ready = set()
    for entry in candidates.values():
        if cancelled():
            break
        if entry.info_hash not in included:
            continue
        checked += 1
        task = store.task(entry.info_hash)
        if task and not permits_seed_verification(task["status"]):
            issue("active_download", entry=entry)
            continue
        path = resolve_file(root, entry)
        if not path.is_file() and not current_hash(root, entry):
            path = safe_path(root, entry.file)
        if not path.is_file():
            issue("published_but_local_missing", entry=entry)
            continue
        try:
            evidence = cached.get(entry.info_hash)
            fresh = _fresh(path, resolve_file(root, entry, immutable=True), entry, evidence)
            if entry.sparse:
                size, rebuilt, payload = _metadata(root, entry, path)
                if not fresh:
                    if not verify_pieces(payload, path):
                        raise FQDBError("data_invalid: local BT piece hashes differ")
                    store.activate_bt(entry, path, size)
            else:
                rebuilt = _prepare_rich(
                    store, entry, path, fresh and evidence["verification"] == "full", verify_seed
                )
            ready.add(entry.info_hash)
            prepared += int(rebuilt)
        except Exception as exc:
            reason = str(exc).split(":", 1)[0]
            reason = manage("provider.issue", {"code": reason})
            issue(reason, entry=entry, detail=str(exc))
    local = {e.info_hash for e, _ in store.active()}
    outcome = manage("seeding.prepared", {
        "ready": sorted(ready), "active": sorted(local), "keepOld": settings["seed_old_versions"],
        "reasons": sorted({item["reason"] for item in issues}),
    })
    return outcome | {"checked": checked, "prepared": prepared, "issues": issues}
