"""Fetch only BEP-9 metadata for both public swarms from the same runner and session."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

from fqdb.bt.engine import Engine
from fqdb.bt import torrents
from fqdb.config import Config

ROOT = Path(os.environ["RUNNER_TEMP"]) / "probe-control"
SWARMS = {
    "target": ("f6c8c49099808f37918889405583586cc82473a1", "2025.parquet", 42673148),
    "control": ("a3b4136a174e30b121a6bb6ab75b577ea7eda5f3", "ubuntu-24.04.5-live-server-amd64.iso", 4080486400),
}


def main():
    torrents.PUBLIC_TRACKERS = ()
    torrents.WEBTORRENT_TRACKERS = ()
    original = json.loads(Path('catalog/cn/stock/base/1d/2025/2025.parquet.json').read_text())['magnet']
    config = Config(ROOT).ensure()
    engine = Engine(config.root, config.read())
    handles = {}
    metrics = {}
    for label, (identity, _, _) in SWARMS.items():
        handles[label] = engine.add_magnet(identity, original if label == "target" else f"magnet:?xt=urn:btih:{identity}", ROOT / label)
        metrics[label] = dict(metadata=0, peers=0, candidates=0, payload=0, seconds=0)
    start = time.monotonic()
    try:
        while time.monotonic() - start < 120 and not all(s["metadata"] for s in metrics.values()):
            engine.connect(())
            for label, (identity, filename, size) in SWARMS.items():
                if metrics[label]["metadata"]:
                    continue
                handle = handles[label]
                status = handle.status()
                measurement = metrics[label]
                measurement["peers"] = max(measurement["peers"], status.num_peers)
                measurement["candidates"] = max(measurement["candidates"], status.list_peers)
                measurement["payload"] = max(measurement["payload"], status.total_payload_download, status.all_time_download)
                assert not measurement["payload"]
                if status.has_metadata:
                    info = handle.torrent_file()
                    assert hashlib.sha1(bytes(info.info_section())).hexdigest() == identity
                    assert info.name() == filename and info.total_size() == size
                    measurement["metadata"] = 1
                    measurement["seconds"] = int(time.monotonic() - start)
                    engine.remove(identity)
            time.sleep(0.2)
    finally:
        engine.session.pause()
        ipv6 = bool(subprocess.check_output(["ip", "-6", "route", "show", "default"]).strip())
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            print(f"ipv6={int(ipv6)}", file=output)
            for label, measurement in metrics.items():
                for key, value in measurement.items():
                    print(f"{label}_{key}={value}", file=output)
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as out:
            print(json.dumps(metrics), file=out)

    if not metrics["control"]["metadata"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
