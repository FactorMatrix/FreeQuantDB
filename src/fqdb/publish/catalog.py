"""Write local package descriptions and export a magnet-only catalog mirror."""

from datetime import date, timedelta
from pathlib import Path
import calendar

import pyarrow.parquet as pq

from ..bt.torrents import make_magnet, torrent_cache_path, validate_daily
from ..catalog.magnet import SCHEMA_VERSION, MagnetCatalog, dataset_path, package_path, parse_dataset, parse_package
from ..catalog.magnet_manifest import json_object, validate_rollup
from ..catalog.models import period_bounds
from ..layout import runtime_path
from ..util import FQDBError, atomic_json, day, safe_path, sha256
from .coverage import check_period_dates, check_published_dates, declared_coverage
from .paths import resolve_file


def _dataset_document(store, entry):
    schema = store.dataset(entry.dataset).for_frequency(entry.frequency)
    instrument, time = schema.primary_key
    return {
        "schema_version": SCHEMA_VERSION,
        "name": schema.id,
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


def _rollup_receipt(store, entry):
    path = _publication_receipt(store, entry, "rollup")
    if not path.is_file():
        return {}
    receipt = json_object(path.read_bytes())
    validate_rollup(entry.period, receipt["rollup"])
    return receipt


def _offered_rows(counts, first, last, states):
    result = {}
    for d, n in counts.items():
        if first <= d <= last and states.get(d) not in ("unpublished", "not_provided"):
            result[d] = n
        elif n:
            raise FQDBError("Published rows conflict with the declared date coverage")
    return result


def daily_rows(counts, first=None, last=None, *, period_states=None, sealed=False, previous=None):
    """Emit row counts backed by rows, an explicit absence, a prior receipt or a verified seal."""
    if previous:
        counts = {d: 0 for d, n in previous.items() if n == 0} | counts
    states = period_states or {}
    start = date.fromisoformat(first or min(counts))
    end = date.fromisoformat(last or max(counts))
    if (end - start).days > 365:
        raise FQDBError("Package daily_rows cannot exceed one calendar year")
    result = {}
    for offset in range((end - start).days + 1):
        label = (start + timedelta(days=offset)).isoformat()
        if label in counts or sealed or states.get(label) in ("empty", "non_session"):
            result[label] = counts.get(label, 0)
    return _offered_rows(result, start.isoformat(), end.isoformat(), states)


def _published_counts(store, entry, counts, sealed, previously_sealed):
    schema = store.dataset(entry.dataset)
    index = declared_coverage(store.root, schema, entry.frequency)
    check_published_dates(entry.days, index)
    if entry.period_kind == "day":
        return {entry.start: entry.rows}
    path = _publication_receipt(store, entry, "daily_rows")
    previous = json_object(path.read_bytes()) if path.is_file() else {}
    previous_counts = previous.get("daily_rows", {})
    if counts is None:
        counts = previous.get("daily_rows")
        if counts is None:
            footer = pq.read_metadata(resolve_file(store.root, entry, immutable=True))
            counts = {
                d: sum(footer.row_group(i).num_rows for i in groups) for d, groups in entry.day_groups.items()
            }
    bounds = index.get("provided_range", {})
    first = max(min(previous_counts, default=entry.start), bounds.get("start_date", ""))
    last = min(max(previous_counts, default=entry.end), bounds.get("end_date", "9999-12-31"))
    if sealed or entry.complete or previously_sealed or previous.get("sealed"):
        low, high = period_bounds(entry.period_kind, entry.period)
        try:
            check_period_dates(schema, entry.frequency, entry.days, low, high, index)
        except FQDBError:
            if sealed:
                raise
        else:
            first, last = max(low, bounds.get("start_date", low)), min(high, bounds.get("end_date", high))
            sealed = True
    result = daily_rows(counts, first, last, period_states=index.get("period_states"),
                        sealed=sealed, previous=previous_counts)
    record = {"daily_rows": result, "sealed": sealed}
    if previous != record:
        atomic_json(path, record)
    return result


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
    first = day(start_date) if start_date else None
    last = day(end_date) if end_date else None
    if month is not None and not 1 <= int(month) <= 12:
        raise FQDBError("month must be between 1 and 12")
    if year is not None:
        year = int(year)
        first_month, last_month = int(month or 1), int(month or 12)
        year_start = date(year, first_month, 1).isoformat()
        year_end = date(year, last_month, calendar.monthrange(year, last_month)[1]).isoformat()
        first = max(first or year_start, year_start)
        last = min(last or year_end, year_end)
    if first and last and first > last:
        raise FQDBError("start_date must not exceed end_date")
    return first, last


def _without_archived_children(entries, recipes):
    hidden = set()
    for entry in sorted(entries, key=lambda item: len(item.period)):
        recipe = recipes.get(entry.info_hash, {})
        if entry.info_hash in hidden or not recipe.get("sealed"):
            continue
        pending = [item["info_hash"] for item in recipe["rollup"]["inputs"]]
        while pending:
            identity = pending.pop()
            if identity in hidden:
                continue
            hidden.add(identity)
            child = recipes.get(identity, {})
            if child:
                pending.extend(item["info_hash"] for item in child["rollup"]["inputs"])
    return (entry for entry in entries if entry.info_hash not in hidden)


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
    datasets = {}
    for descriptor in root.rglob("index.json"):
        relative = descriptor.relative_to(root).as_posix()
        if relative == "index.json":
            continue
        raw = json_object(safe_path(root, relative).read_bytes())
        index = parse_dataset(relative, raw)
        if (not dataset or dataset == index["dataset"]) and (not frequency or frequency == index["frequency"]):
            datasets[relative] = raw

    active = store.active(dataset, frequency, first, last)
    active_identities = {(entry.dataset, entry.frequency, entry.period): entry.info_hash for entry, _ in active}
    entries, documents, recipes = [], {}, {}
    for entry, evidence in active:
        if period and entry.period != period:
            continue
        if not entry.sparse and month is not None and not any(
            int(trading_day[5:7]) == int(month) for trading_day in entry.days
        ):
            continue
        if store.aggregate_stale(entry):
            continue
        scope = f"{entry.dataset}/{entry.frequency}"
        package_relative = package_path(scope, entry.period)
        dataset_relative = dataset_path(scope)
        package = safe_path(root, package_relative)
        if not package.is_file() or dataset_relative not in datasets:
            continue
        # Hand-edited discovery metadata is local. An official mirror should
        # advertise only the verified publication this descriptor refers to.
        raw = json_object(package.read_bytes())
        parsed = parse_package(package_relative, raw)
        if parsed["info_hash"] != entry.info_hash:
            continue
        if (first and parsed["end_date"] < first) or (last and parsed["start_date"] > last):
            continue
        index = datasets[dataset_relative]
        if entry.sparse:
            if month is not None and not int(parsed["start_date"][5:7]) <= int(month) <= int(parsed["end_date"][5:7]):
                continue
            authored = _publication_receipt(store, entry, "authored")
            if not authored.is_file():
                continue
            proof = json_object(authored.read_bytes())
            if raw != proof["package"]:
                continue
            expected = raw
            dates = proof["dates"]
        else:
            if evidence["verification"] != "full":
                continue
            expected = _package_document(entry)
            if "daily_rows" in raw:
                if entry.period_kind == "day":
                    expected["daily_rows"] = {entry.start: entry.rows}
                else:
                    counts_path = _publication_receipt(store, entry, "daily_rows")
                    if not counts_path.is_file():
                        continue
                    expected["daily_rows"] = json_object(counts_path.read_bytes())["daily_rows"]
            recipe = _rollup_receipt(store, entry)
            if recipe:
                if any(active_identities.get((entry.dataset, entry.frequency, item["period"]), item["info_hash"])
                       != item["info_hash"] for item in recipe["rollup"]["inputs"]):
                    continue
                if recipe.get("sealed"):
                    try:
                        check_period_dates(
                            store.dataset(entry.dataset), entry.frequency, entry.days,
                            *period_bounds(entry.period_kind, entry.period), index,
                        )
                    except FQDBError:
                        continue
                recipes[entry.info_hash] = recipe
                expected["rollup"] = recipe["rollup"]
            raw.setdefault("sha256", entry.sha256)
            if raw != expected:
                continue
            dates = entry.days
        try:
            check_published_dates(dates, index)
        except FQDBError:
            continue
        if "daily_rows" in expected:
            counts = expected["daily_rows"]
            bounds = index.get("provided_range", {})
            expected = expected | {"daily_rows": _offered_rows(
                counts, bounds.get("start_date", min(counts)), bounds.get("end_date", max(counts)),
                index.get("period_states", {}),
            )}
        path = resolve_file(store.root, entry, immutable=True)
        stat = path.stat()
        if stat.st_size != evidence["size"] or stat.st_mtime_ns != evidence["mtime_ns"]:
            raise FQDBError(f"Published package needs verification: {entry.file}")
        if entry.sparse and sha256(path) != expected["sha256"]:
            raise FQDBError(f"Published package hash changed: {entry.file}")
        validate_daily(torrent_cache_path(store.root, entry).read_bytes(), entry, store.root)
        entries.append(entry)
        documents[entry.info_hash] = (package_relative, dataset_relative, expected)

    indexes = {path: index for path, index in datasets.items() if index.get("period_states") or index.get("provided_range")}
    packages = {}
    for entry in _without_archived_children(entries, recipes):
        package_relative, dataset_relative, expected = documents[entry.info_hash]
        indexes[dataset_relative] = datasets[dataset_relative]
        packages[package_relative] = expected
    if not indexes:
        raise FQDBError("No verified local publications match the requested catalog scope")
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
