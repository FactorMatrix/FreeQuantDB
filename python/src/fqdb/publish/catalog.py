"""Write local package descriptions and export a magnet-only catalog mirror."""

from pathlib import Path

import pyarrow.parquet as pq

from ..backend.spring import manage
from ..bt.torrents import make_magnet, torrent_cache_path, validate_daily
from ..catalog.magnet import SCHEMA_VERSION, MagnetCatalog, dataset_path, package_path, parse_dataset, parse_package
from ..catalog.magnet_manifest import json_object, validate_rollup
from ..catalog.models import period_bounds
from ..layout import runtime_path
from ..util import FQDBError, atomic_json, safe_path, sha256
from .coverage import calendar_evidence, check_published_dates, declared_coverage
from .paths import resolve_file


def _dataset_document(store, entry):
    schema = store.dataset(entry.dataset).for_frequency(entry.frequency)
    instrument, time = schema.primary_key
    return {
        "schema_version": SCHEMA_VERSION,
        "fields": list(schema.fields),
        "instrument_column": instrument,
        "time_column": time,
    }


def _package_document(entry):
    return {
        "start_date": entry.start,
        "end_date": entry.end,
        "rows": entry.rows,
        "instruments": len(entry.symbols),
        "trading_days": len(entry.days),
        "size_bytes": entry.size,
        "magnet": entry.magnet or make_magnet(entry),
        "sha256": entry.sha256,
    }


def _publication_receipt(store, entry, name):
    return torrent_cache_path(store.root, entry).with_name(name + ".json")


def _receipt(store, entry, name):
    path = _publication_receipt(store, entry, name)
    return json_object(path.read_bytes()) if path.is_file() else {}


def _rollup_receipt(store, entry):
    path = _publication_receipt(store, entry, "rollup")
    if not path.is_file():
        return {}
    receipt = json_object(path.read_bytes())
    validate_rollup(entry.period, receipt["rollup"])
    return receipt


def daily_rows(counts, first, last, index, calendar=(), *, through=None, approved_empty=()):
    """Attach confirmed empty dates without filling gaps in the observed rows."""
    return manage("publication.counts", {
        "counts": counts, "first": first, "last": last, "index": index, "calendar": list(calendar),
        "through": through, "approved_empty": list(approved_empty),
    })


def _published_counts(store, entry, counts, sealed, previously_sealed):
    schema = store.dataset(entry.dataset)
    index = declared_coverage(store.root, schema, entry.frequency)
    check_published_dates(entry.days, index)
    if entry.period_kind == "day":
        return {entry.start: entry.rows}
    path = _publication_receipt(store, entry, "daily_rows")
    previous = json_object(path.read_bytes()) if path.is_file() else {}
    previous_counts = previous.get("daily_rows", {})
    approved_empty = _confirmed_zeros(previous_counts)
    if counts is None:
        counts = previous_counts
        if not counts:
            footer = pq.read_metadata(resolve_file(store.root, entry, immutable=True))
            counts = {
                d: sum(footer.row_group(i).num_rows for i in groups) for d, groups in entry.day_groups.items()
            }
    first, last = period_bounds(entry.period_kind, entry.period)
    record = manage("publication.receipt", calendar_evidence(schema, entry.frequency, index) | {
        "requested": sealed, "previous": bool(entry.complete or previously_sealed or previous.get("sealed")),
        "days": entry.days, "counts": counts, "first": first, "last": last, "end": entry.end,
        "approved_empty": list(approved_empty),
    })
    if previous != record:
        atomic_json(path, record)
    return record["daily_rows"]


def _confirmed_zeros(counts):
    return {day for day, count in counts.items() if count == 0}


def write_publication(store, entry, *, rollup=None, sealed=False, day_counts=None):
    """Describe an already verified local publication without exposing native metadata."""
    receipt = _rollup_receipt(store, entry)
    if rollup is not None:
        validate_rollup(entry.period, rollup)
        receipt = {"rollup": rollup, "sealed": bool(sealed or receipt.get("sealed"))}
        atomic_json(_publication_receipt(store, entry, "rollup"), receipt)
    counts = _published_counts(store, entry, day_counts, sealed, receipt.get("sealed", False))
    return MagnetCatalog(store.root).write_publication(
        f"{entry.dataset}/{entry.frequency}",
        _dataset_document(store, entry),
        entry.period,
        _package_document(entry) | {"daily_rows": counts} | ({"rollup": receipt["rollup"]} if receipt else {}),
    )


def _scope_dates(year, month, start_date, end_date):
    bounds = manage("publication.bounds", {
        "year": year, "month": month, "start_date": start_date, "end_date": end_date,
    })
    return bounds["first"], bounds["last"]


def _without_archived_children(entries, recipes):
    selected = manage("publication.visible", {
        "entries": [{"id": e.info_hash, "period": e.period} for e in entries], "recipes": recipes,
    })
    by_hash = {e.info_hash: e for e in entries}
    return (by_hash[identity] for identity in selected)


def export_public_catalog(
    store,
    output,
    *,
    dataset=None,
    frequency=None,
    period=None,
    year=None,
    month=None,
    start_date=None,
    end_date=None,
    dry_run=False,
):
    """Export verified, visible local publications to one v5 catalog root."""
    if type(dry_run) is not bool:
        raise FQDBError("dry_run must be boolean")
    output = Path(output).expanduser().resolve()
    root = runtime_path(store.root, "catalog")
    if output == root.resolve():
        raise FQDBError("Export to a separate directory")
    first, last = _scope_dates(year, month, start_date, end_date)
    indexes, raw_indexes = [], {}
    for descriptor in root.rglob("index.json"):
        relative = descriptor.relative_to(root).as_posix()
        if relative != "index.json":
            raw = json_object(safe_path(root, relative).read_bytes())
            index = parse_dataset(relative, raw)
            indexes.append({k: index[k] for k in ("path", "dataset", "frequency")})
            raw_indexes[relative] = raw
    included = manage("publication.export_scope", {
        "dataset": dataset or None, "frequency": frequency or None, "indexes": indexes,
    })
    datasets = {p: raw_indexes[p] for p in included}
    active = store.active(dataset, frequency, first, last)
    filters = {"period": period or None, "month": month, "first": first, "last": last}
    selectors = [{
        "period": e.period, "sparse": e.sparse, "months": sorted({int(d[5:7]) for d in e.days}) if month else [],
        "verified": evidence["verification"] == "full",
    } for e, evidence in active]
    selected = manage("publication.export_candidates", filters | {"entries": selectors})
    active_identities = {(e.dataset, e.frequency, e.period): e.info_hash for e, _ in active}
    candidates, visible = [], []
    for position in selected:
        entry, evidence = active[position]
        scope = f"{entry.dataset}/{entry.frequency}"
        package_relative, dataset_relative = package_path(scope, entry.period), dataset_path(scope)
        package = safe_path(root, package_relative)
        if dataset_relative not in datasets or not package.is_file():
            continue
        raw = json_object(package.read_bytes())
        parsed = parse_package(package_relative, raw)
        candidates.append((entry, evidence, package_relative, dataset_relative, raw))
        visible.append(selectors[position] | {
            "stale": store.aggregate_stale(entry), "start": parsed["start_date"], "end": parsed["end_date"],
            "identity_matches": parsed["info_hash"] == entry.info_hash,
        })
    selected = manage("publication.export_candidates", filters | {"entries": visible})
    entries, documents, recipes = [], {}, {}
    for window in range(0, len(selected), 128):
        items = [candidates[i] for i in selected[window:window + 128]]
        facts = []
        for entry, evidence, _, dataset_relative, raw in items:
            fact = {
                "sparse": entry.sparse, "days": entry.days, "period": entry.period, "end": entry.end,
                "sha256": entry.sha256, "raw": raw, "index": datasets[dataset_relative],
            }
            if entry.sparse:
                authored = _receipt(store, entry, "authored")
                fact.update(expected=authored.get("package"), calendar=[])
            else:
                counts = _receipt(store, entry, "daily_rows") if entry.period_kind != "day" else {}
                expected = _package_document(entry)
                if entry.period_kind == "day":
                    expected["daily_rows"] = {entry.start: entry.rows}
                elif counts:
                    expected["daily_rows"] = counts["daily_rows"]
                receipt = _rollup_receipt(store, entry)
                schema = store.dataset(entry.dataset)
                fact.update(
                    expected=expected, recipe=receipt, counts_sealed=counts.get("sealed"),
                    timezone=schema.timezone, calendar=list(schema.calendars.get(entry.frequency, ())),
                    heads={part["period"]: active_identities.get((entry.dataset, entry.frequency, part["period"]), part["info_hash"])
                           for part in receipt.get("rollup", {}).get("inputs", [])},
                )
            facts.append(fact)
        decisions = manage("publication.export_proof", {"entries": facts})
        for (entry, evidence, package_relative, dataset_relative, _), decision in zip(items, decisions, strict=True):
            if recipe := decision.get("recipe"):
                recipes[entry.info_hash] = recipe
            expected = decision.get("package")
            if expected is None:
                continue
            path = resolve_file(store.root, entry, immutable=True)
            stat = path.stat()
            if stat.st_size != evidence["size"] or stat.st_mtime_ns != evidence["mtime_ns"]:
                raise FQDBError(f"Published package needs verification: {entry.file}")
            if entry.sparse and sha256(path) != expected["sha256"]:
                raise FQDBError(f"Published package hash changed: {entry.file}")
            validate_daily(torrent_cache_path(store.root, entry).read_bytes(), entry, store.root)
            entries.append(entry)
            documents[entry.info_hash] = (package_relative, dataset_relative, expected)

    packages, referenced = {}, set()
    for entry in _without_archived_children(entries, recipes):
        package_relative, dataset_relative, expected = documents[entry.info_hash]
        referenced.add(dataset_relative)
        packages[package_relative] = expected
    selected = manage("publication.documents", {"indexes": datasets, "referenced": sorted(referenced)})
    indexes = {path: datasets[path] for path in selected}
    body = {"schema_version": SCHEMA_VERSION, "datasets": sorted(indexes), "packages": sorted(packages)}
    files = dict(sorted((indexes | packages).items())) | {"index.json": body}
    if not dry_run:
        targets = {relative: safe_path(output, relative) for relative in files}
        for relative, payload in files.items():
            atomic_json(targets[relative], payload)
    return {
        "output_dir": str(output),
        "schema_version": SCHEMA_VERSION,
        "magnet_only": True,
        "dry_run": dry_run,
        "entries": len(packages),
        "datasets": body["datasets"],
        "files": [{"path": relative} for relative in files],
        "external_publication": False,
    }
