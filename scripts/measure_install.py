"""Measure the complete wheel payload of a fresh native pip installation."""

import argparse
import hashlib
import json
from pathlib import Path
import platform
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("requirement", help="FQDB wheel path or pinned fqdb==version")
    parser.add_argument("--dest", required=True, type=Path, help="New or empty download directory")
    parser.add_argument("--report", required=True, type=Path, help="Write the download manifest as JSON")
    parser.add_argument("--wheelhouse", type=Path, help="Only resolve from this verified wheel mirror")
    args = parser.parse_args()
    args.dest.mkdir(parents=True, exist_ok=True)
    if any(args.dest.iterdir()):
        parser.error("--dest must be empty")
    options = ["--no-index", "--find-links", str(args.wheelhouse)] if args.wheelhouse else []
    subprocess.run([
        sys.executable, "-m", "pip", "download", "--disable-pip-version-check", "--no-cache-dir",
        "--only-binary=:all:", "--dest", str(args.dest), *options, args.requirement,
    ], check=True)
    files = []
    for path in sorted(args.dest.iterdir()):
        with path.open("rb") as source:
            files.append({"name": path.name, "bytes": path.stat().st_size,
                          "sha256": hashlib.file_digest(source, "sha256").hexdigest()})
    core, = [item for item in files if item["name"].startswith("fqdb-")]
    total = sum(item["bytes"] for item in files)
    report = {
        "python": platform.python_version(), "os": platform.system(), "arch": platform.machine(),
        "wheel_bytes": core["bytes"], "dependency_bytes": total - core["bytes"],
        "total_bytes": total, "files": files,
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"Complete download: {total:,} bytes across {len(files)} wheels")


if __name__ == "__main__":
    main()
