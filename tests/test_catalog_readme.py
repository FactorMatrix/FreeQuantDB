"""Exercise the maintainer command with a synthetic catalog."""

import json
from pathlib import Path
import subprocess
import sys


SCRIPT = Path(__file__).resolve().parents[1] / "scripts/update_catalog_readme.py"


def test_refresh_updates_only_marked_latest_dates(tmp_path):
    readme = tmp_path / "README.md"
    first = "example/stock/base/1d"
    second = "example/stock/base/1m"
    heading = "# Data as of 2025-02-03\r\n"
    daily = f"<tr><td>2025-02-03</td><td><!-- latest:{first} -->2025-02-03</td><td>close</td></tr>\r\n"
    minute = f"<tr><td>—</td><td><!-- latest:{second} -->—</td><td>volume</td></tr>\r\n"
    original = (heading + daily + minute).encode("utf-8")
    readme.write_bytes(original)

    def write_json(relative, body):
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(body), encoding="utf-8")

    package = f"{first}/2025/02/202502.parquet.json"
    write_json("index.json", {"datasets": [f"{first}/index.json", f"{second}/index.json"], "packages": [package]})
    write_json(f"{first}/index.json", {"period_states": {"2025-02-07": "empty"}})
    write_json(f"{second}/index.json", {})
    write_json(package, {"daily_rows": {"2025-02-03": 4, "2025-02-05": 3, "2025-02-06": 0}})
    write_json(f"{second}/2025/02/20250207.parquet.json", {"daily_rows": {"2025-02-07": 1}})

    command = [sys.executable, "-B", str(SCRIPT), "--catalog", str(tmp_path)]
    check = subprocess.run([*command, "--check"], capture_output=True)
    assert check.returncode == 1
    assert readme.read_bytes() == original
    subprocess.run(command, check=True)
    expected = (heading + daily.replace(" -->2025-02-03", " -->2025-02-05") + minute).encode("utf-8")
    assert readme.read_bytes() == expected

    updated_mtime = readme.stat().st_mtime_ns
    subprocess.run(command, check=True)
    subprocess.run([*command, "--check"], check=True)
    assert readme.stat().st_mtime_ns == updated_mtime
