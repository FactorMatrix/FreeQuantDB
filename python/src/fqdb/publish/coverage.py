"""Require evidence before recording that a package covers a complete period."""

from ..backend.spring import manage

from ..catalog.magnet_manifest import dataset_path, json_object, parse_dataset
from ..layout import runtime_path
from ..util import day, safe_path


def declared_coverage(root, schema, frequency):
    if root is None:
        return {}
    relative = dataset_path(f"{schema.id}/{frequency}")
    path = safe_path(runtime_path(root, "catalog"), relative)
    if not path.is_file():
        return {}
    return parse_dataset(relative, json_object(path.read_bytes()))


def calendar_evidence(schema, frequency, descriptor):
    return {
        "index": {name: descriptor[name] for name in ("period_states", "provided_range") if name in descriptor},
        "calendar": list(schema.calendars.get(frequency, ())),
        "timezone": schema.timezone,
    }


def check_published_dates(days, descriptor):
    manage("publication.check", {"days": list(days), "index": descriptor})


def check_period_dates(schema, frequency, days, first, last, descriptor, *, approved_empty=()):
    manage("publication.complete", calendar_evidence(schema, frequency, descriptor) | {
        "days": list(days), "first": first, "last": last, "approved_empty": list(approved_empty),
    })


def confirm_coverage(schema, frequency, days, kind, period, complete, as_of, counts=None, *, root=None):
    descriptor = declared_coverage(root, schema, frequency)
    return manage("publication.confirm", calendar_evidence(schema, frequency, descriptor) | {
        "days": list(days), "kind": kind, "period": period, "complete": complete,
        "as_of": day(as_of) if as_of else None, "counts": counts if complete else {},
        "instruments": {d: schema.instruments[d] for d in days if d in schema.instruments} if complete else {},
    })
