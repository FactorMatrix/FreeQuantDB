"""Refresh the marked latest-date cells in the public catalog README."""

import argparse
from datetime import date
import json
from pathlib import Path, PurePosixPath
import re


LATEST_CELL = re.compile(
    r"(?P<opening><td><!-- latest:(?P<scope>[a-z0-9_-]+(?:/[a-z0-9_-]+){3}) -->)"
    r"(?:[0-9]{4}-[0-9]{2}-[0-9]{2}|—)</td>"
)


def latest_dates(catalog: Path, scopes: set[str]) -> dict[str, date]:
    root = json.loads((catalog / "index.json").read_bytes())
    registered = {str(PurePosixPath(name).parent) for name in root["datasets"]}
    latest = {}
    for name in root["packages"]:
        relative = PurePosixPath(name)
        scope = "/".join(relative.parts[:4])
        if scope not in scopes:
            continue
        path = catalog / relative
        if scope not in registered or path.resolve() != path or not name.endswith(".parquet.json"):
            raise ValueError(f"Invalid catalog package path: {name}")
        package = json.loads(path.read_bytes())
        last = max((day for day, rows in package["daily_rows"].items() if rows > 0), default=None)
        if last is not None:
            observed = date.fromisoformat(last)
            latest[scope] = max(latest.get(scope, observed), observed)
    return latest


def render_readme(catalog: Path, original: str) -> str:
    scopes = {match["scope"] for match in LATEST_CELL.finditer(original)}
    if not scopes or len(scopes) != original.count("<!-- latest:"):
        raise ValueError("Malformed or duplicate latest-date cells in catalog README")
    latest = latest_dates(catalog, scopes)

    def update_cell(match: re.Match) -> str:
        observed = latest.get(match["scope"])
        value = observed.isoformat() if observed is not None else "—"
        return f"{match['opening']}{value}</td>"

    return LATEST_CELL.sub(update_cell, original)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", type=Path, default=Path(__file__).resolve().parents[1] / "catalog")
    parser.add_argument("--check", action="store_true", help="Exit with an error if the latest dates are stale")
    args = parser.parse_args()
    catalog = args.catalog.resolve()
    readme = catalog / "README.md"
    try:
        if readme.is_symlink():
            raise ValueError("Catalog README must be a regular file")
        original = readme.read_bytes().decode("utf-8")
        updated = render_readme(catalog, original)
        if original != updated:
            if args.check:
                parser.exit(1, "Latest dates in catalog/README.md are stale\n")
            readme.write_bytes(updated.encode("utf-8"))
    except (KeyError, OSError, TypeError, ValueError) as error:
        parser.exit(1, f"Cannot update catalog README: {error}\n")


if __name__ == "__main__":
    main()
