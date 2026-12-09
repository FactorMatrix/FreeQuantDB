"""Coverage derived from catalog declarations and current package availability."""

from datetime import date
import re

from fqdb.util import FQDBError
from .coverage_index import CoverageSnapshot
from ..spring import core


def service_date():
    return date.today()


def _number(value, minimum, maximum, field):
    if value is None:
        return None
    text = str(value)
    if not re.fullmatch(r"[0-9]{1,4}", text) or not minimum <= int(text) <= maximum:
        raise FQDBError(f"无效的{field}。")
    return int(text)


def event_dataset(index):
    return index.get("kind") == "event"


def coverage_download_status(package):
    if package["local_status"] == "available":
        return "ready"
    if package["magnet_status"] != "available":
        return None
    task = package.get("task")
    if task and task["status"] == "downloading":
        return "downloading"
    return "revision" if package["local_status"] == "new_version" else "missing"


def coverage_timeline(index, packages, *, today):
    snapshot = CoverageSnapshot.build("", index, packages)
    return core.coverage(snapshot, today, {"operation": "timeline"})


def coverage_window(snapshot, first_year=None, last_year=None, year=None, month=None, *, receiving=None):
    window = {
        "firstYear": _number(first_year, 1, 9999, "起始年份"),
        "lastYear": _number(last_year, 1, 9999, "结束年份"),
        "year": _number(year, 1, 9999, "选中年份"),
        "month": _number(month, 1, 12, "选中月份"),
    }
    return core.coverage(snapshot, service_date(), window, receiving)


def dataset_coverage(store, index, packages, first_year=None, last_year=None, year=None, month=None):
    snapshot = CoverageSnapshot.build(store.root, index, packages)
    return coverage_window(snapshot, first_year, last_year, year, month)
