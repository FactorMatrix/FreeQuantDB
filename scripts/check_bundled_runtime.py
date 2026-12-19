"""Verify an installed wheel's offline core and browser assets without a host JRE."""

import json
from base64 import b64decode
from contextlib import closing
from importlib.util import find_spec
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import tempfile
import time
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

os.environ["FQDB_AUTOSTART"] = "0"

from fqdb.backend.spring import _command
from fqdb.frontend import STATIC_DIR


# v2-only, 16 KiB pieces, generated from the synthetic test payload below.
V2_SAMPLE = b64decode(
    "ZDQ6aW5mb2Q5OmZpbGUgdHJlZWQxNzpzeW50aGV0aWMucGFycXVldGQwOmQ2Omxlbmd0aGkyNDU3NmUxMTpwaWVjZXMgcm9vdDMy"
    "OplPMjTVa9ZaSADfLQTxwH+fRIbtIeoDmU1qwgahkCfdZWVlMTI6bWV0YSB2ZXJzaW9uaTJlNDpuYW1lMTc6c3ludGhldGljLnBh"
    "cnF1ZXQxMjpwaWVjZSBsZW5ndGhpMTYzODRlZTEyOnBpZWNlIGxheWVyc2QzMjqZTzI01WvWWkgA3y0E8cB/n0SG7SHqA5lNasIGo"
    "ZAn3TY0OnaGpkeq9mm3Kbh9VpcTmpHEymeSk6KioZGnzg1vDIlCzqjV2iw/r6UYelmEycjK28jZzQ6iQhpxCjAGbYb5asJlZQ=="
)


def check_market_parquet(directory, run_job):
    import pyarrow as pa
    import pyarrow.parquet as pq

    timezone = "Asia/Shanghai"
    datetime_type = pa.timestamp("us", tz=timezone)
    fields = {"instrument": "string", "datetime": "timestamp", "close": "float64"}
    days = []
    for day, codec, tick, value in [
        ("2025-01-02", "zstd", 1735808400000000, 1.0),
        ("2025-01-03", "snappy", 1735894800000000, None),
    ]:
        sample = directory / f"行情-{day}.parquet"
        table = pa.table({
            "instrument": ["000001.SZ", "600000.SH"],
            "datetime": pa.array([tick, tick + 60_000_000], type=datetime_type),
            "close": pa.array([2.0, value], type=pa.float64()),
        })
        pq.write_table(table, sample, compression=codec)
        days.append({"date": day, "path": str(sample), "file": sample.name, "groups": [0],
                     "sparse": False, "declared": {}})
    output = directory / "result.arrow"
    result = run_job("market.parquet_read", {
        "days": days, "frequency": "1m", "fields": fields, "timezone": timezone,
        "selected": ["datetime", "close"], "symbols": ["600000.SH"], "all": False, "partial": True,
        "startTime": None, "endTime": None, "limit": None, "offset": 0, "output": str(output),
    })
    assert not result["hasMore"] and result["groupsRead"] == 2
    with pa.OSFile(str(output)) as source, pa.ipc.open_stream(source) as stream:
        result = stream.read_all()
    assert result.schema.field("datetime").type == datetime_type
    assert result["close"].to_pylist() == [1.0, None]


def main():
    os.environ.pop("JAVA_HOME", None)
    os.environ["PATH"] = ""
    command = _command()
    jar = Path(command[-1])
    runtime = jar.parent / "runtime" / "bin" / ("java.exe" if os.name == "nt" else "java")
    assert jar.is_file() and runtime.samefile(command[0])
    for name in ("brand.png", "favicon.png"):
        assert (STATIC_DIR / name).read_bytes().startswith(b"\x89PNG\r\n\x1a\n"), name
    for name in ("vue.runtime.esm-browser.prod.js", "VUE-LICENSE.txt"):
        assert (STATIC_DIR / "vendor" / name).stat().st_size > 0, name
    assets = re.findall(r'"/static/(assets/[^" ]+\.\w+)"', (STATIC_DIR / "index.html").read_text(encoding="utf-8"))
    assert assets and all((STATIC_DIR / name).stat().st_size > 0 for name in assets)
    from fqdb.bt.torrents import check_metadata, create_metadata, magnet_hash, make_magnet, verify_pieces
    from fqdb.backend.spring import manage, wait_native_job
    from fqdb.util import install_immutable

    assert manage("bt.session.capabilities", {}) == {"peer_classes": True}
    assert find_spec("libtorrent") is None
    assert find_spec("fqdb.bt.engine") is None and find_spec("fqdb.bt.priority") is None

    with tempfile.TemporaryDirectory(prefix="fqdb-java-torrent-") as directory:
        # Check the installed Java entry points without Python or system Java on the child PATH.
        root = Path(directory) / "standalone"
        env = dict(os.environ, PATH=str(runtime.parent), FQDB_USER_CONFIG=str(root.parent / "selection.json"))
        env.pop("JAVA_HOME", None)
        message = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "status", "arguments": {}}}
        reply = subprocess.run([*command, "mcp", "-d", str(root)], env=env, capture_output=True, timeout=60,
                               input=json.dumps(message) + "\n", text=True, encoding="utf-8", check=True)
        assert not json.loads(reply.stdout)["result"]["structuredContent"]["service_running"]
        plan = subprocess.run([*command, "plan", "xx/test/base/1d", "-d", str(root)], env=env,
                              capture_output=True, timeout=60, text=True, encoding="utf-8", check=True)
        assert json.loads(plan.stdout)["items"] == []
        assert not (root / ".state/state/service.json").exists()
        check_market_parquet(Path(directory), wait_native_job)
        sample = Path(directory) / "synthetic.parquet"
        sample.write_bytes(b"synthetic native runtime" * 1024)
        identity, metadata = create_metadata(sample)
        entry = SimpleNamespace(file=sample.name, size=sample.stat().st_size, info_hash=identity)
        magnet = make_magnet(entry, ["udp://127.0.0.1:9001/announce"] * 2)
        assert magnet_hash(magnet) == identity and parse_qs(urlsplit(magnet).query)["tr"] == ["udp://127.0.0.1:9001/announce"]
        assert check_metadata(metadata, entry, sample.parent)["size"] == entry.size
        assert verify_pieces(metadata, sample)
        assert verify_pieces(V2_SAMPLE, sample)
        sample.write_bytes(b"X" + sample.read_bytes()[1:])
        assert not verify_pieces(metadata, sample)
        assert not verify_pieces(V2_SAMPLE, sample)
        database = Path(directory) / "任务 test.sqlite3"
        with closing(sqlite3.connect(database)) as connection:
            connection.executescript("""
                CREATE TABLE tasks(id TEXT PRIMARY KEY, body TEXT DEFAULT '{}', status TEXT,
                    reason TEXT, progress REAL DEFAULT 0, attempts INTEGER DEFAULT 0,
                    updated_at TEXT, next_retry REAL DEFAULT 0, metrics TEXT DEFAULT '{}');
                CREATE TABLE hidden_task_history(id TEXT PRIMARY KEY);
                CREATE TABLE reports(id INTEGER PRIMARY KEY, created_at TEXT, body TEXT);
                CREATE TABLE entries(hash TEXT PRIMARY KEY, dataset TEXT, frequency TEXT, day TEXT,
                    version INTEGER, body TEXT NOT NULL, UNIQUE(dataset, frequency, day, version));
                CREATE TABLE datasets(id TEXT PRIMARY KEY, body TEXT NOT NULL);
                CREATE TABLE subscriptions(id TEXT PRIMARY KEY, body TEXT, next_run REAL DEFAULT 0);
                CREATE TABLE subscription_packages(id TEXT PRIMARY KEY, body TEXT NOT NULL);
                INSERT INTO tasks(id, status) VALUES ('active', 'downloading'), ('visible', 'failed'), ('hidden', 'failed');
                INSERT INTO hidden_task_history VALUES ('hidden');
            """)
        # Open an existing database through the same additive migration used by the SDK.
        assert manage("registry.initialize", {"path": str(database)})
        assert manage("storage.task_activity", {"path": str(database), "include_failed": True}) == {
            "ids": ["active"], "failed": 1,
        }
        assert manage("storage.remove_task_history", {"path": str(database), "id": "visible"}) == {"removed": 1}
        assert manage("storage.task_activity", {"path": str(database), "include_failed": True}) == {
            "ids": ["active"], "failed": 0,
        }
        assert manage("storage.task_enqueue", {
            "path": str(database), "id": "queued", "kind": "day", "entry": {"info_hash": "queued"},
            "force": False,
        }) == "queued"
        manage("storage.task_set", {"path": str(database), "id": "queued", "values": {"status": "downloading"}})
        assert manage("storage.task_get", {"path": str(database), "id": "queued"})["status"] == "downloading"
        scheduled = manage("storage.task_scheduled", {
            "path": str(database), "ids": ["queued"], "states": ["downloading"], "first_only": False,
        })
        assert len(scheduled) == 1 and scheduled[0]["id"] == "queued"
        report_id = manage("storage.report_create", {"path": str(database), "body": {"synthetic": True}})
        assert manage("storage.reports", {"path": str(database)})[0]["id"] == report_id
        entry = {"dataset": "xx/test/base", "frequency": "1d", "trading_date": "2025-01-02",
                 "period_kind": "day", "period": "20250102", "schema_version": 2, "version": 1,
                 "info_hash": "e" * 40, "file": "data/synthetic.parquet", "size": None,
                 "magnet": "magnet:?xt=urn:btih:" + "e" * 40}
        assert manage("storage.task_subscribe", {
            "path": str(database), "entries": [entry], "subscription_id": "synthetic",
        }) == [entry["info_hash"]]
        assert manage("storage.task_get", {"path": str(database), "id": entry["info_hash"]})["body"]["entry"] == entry
        schema = {"fields": {"instrument": "str", "date": "date"}, "primary_key": ["instrument", "date"],
                  "frequencies": ["1d"], "frequency_fields": {}}
        manage("registry.register", {"path": str(database), "id": "synthetic", "body": schema})
        assert manage("registry.dataset", {"path": str(database), "id": "synthetic"}) == schema
        manage("registry.subscription_put", {"path": str(database), "id": "synthetic", "body": {"enabled": True},
                                              "next_run": 1, "reset_selection": False})
        assert manage("registry.subscription", {"path": str(database), "id": "synthetic"})["body"] == {"enabled": True}
        initialized = Path(directory) / "新目录" / "state.sqlite3"
        assert manage("registry.initialize", {"path": str(initialized)}) is True
        assert manage("registry.datasets", {"path": str(initialized)}) == []
        # Use the resident job API. A synthetic, absent identity must fail verification.
        from fqdb.config import Config
        from fqdb.service.client import Client

        config = Config(root).ensure()
        config.update(listen="127.0.0.1:0", discovery=False, auto_seed=False)
        client = Client(config)
        try:
            job = client.call("job_submit", {
                "kind": "verify_publication", "args": {"identities": ["a" * 40]},
            })
            deadline = time.monotonic() + 15
            while True:
                row = client.call("job_status", {"id": job["job_id"]})
                if row["status"] not in ("queued", "running"):
                    break
                assert time.monotonic() < deadline, row
                time.sleep(0.1)
            assert row["status"] == "failed" and "Unknown publication identity" in row["error"], row
        finally:
            client.call("shutdown")
            deadline = time.monotonic() + 15
            while client.endpoint() is not None:
                assert time.monotonic() < deadline, "Resident service did not stop"
                time.sleep(0.1)

        # Exercise the installed native file layer without joining a network.
        state = Path(directory) / ".state"
        state.mkdir()
        profile_paths = {"directory": str(state), "connections": str(state / "easytier-connections")}
        profile = wait_native_job("easytier.profile_save", profile_paths | {"profile": {
            "name": "Synthetic isolated profile",
            "auth_toml": 'network_name = "synthetic"\nnetwork_secret = "synthetic-secret"\n',
            "bootstrap": ["tcp://bootstrap.example.invalid:11010"], "ipv4_subnet": "10.254.0.0/24",
        }})["value"]
        credential = Path(profile["credentials"])
        assert credential.is_file() and "auth_toml" not in profile
        assert "synthetic-secret" not in (state / "easytier-windows-profiles.json").read_text(encoding="utf-8")
        runtime_profile = wait_native_job("easytier.profile_load", profile_paths | {"id": profile["id"]})["value"]
        assert runtime_profile["network_name"] == "synthetic" and runtime_profile["network_secret"] == "synthetic-secret"
        wait_native_job("easytier.profile_remove", profile_paths | {"id": profile["id"]})
        assert not credential.exists()
        removal = Path(directory) / "本地删除"
        manage("registry.initialize", {"path": str(removal / ".state/state/index.sqlite3")})
        payload = removal / "data/synthetic.parquet"
        payload.parent.mkdir()
        payload.write_bytes(b"synthetic removal")
        version = removal / ".state/history/synthetic.parquet"
        install_immutable(payload, version)
        names = [path.relative_to(removal).as_posix() for path in (payload, version)]
        observed, = wait_native_job("removal.observe", {"root": str(removal), "groups": [names]})["groups"]
        assert observed[names[0]][:2] == observed[names[1]][:2]
        assert wait_native_job("removal.execute", {"root": str(removal), "files": list(observed.items()),
                                                  "keys": [], "identities": []})["cleaned"]
        assert not payload.exists() and not version.exists()

    # The independent privileged reaper must reject a missing invocation before
    # Spring starts. This check needs no root access or network namespace.
    reaper = subprocess.run([*command, "--fqdb-easytier-reaper"], input="", text=True, capture_output=True, timeout=15)
    assert reaper.returncode == 1 and not reaper.stdout

    requests = {
        "-1": {"generation": "SYNTHETIC-install", "today": "2025-01-02"},
        "2": {"kind": "management", "operation": "seeding.history",
              "args": {"active": [], "verified": [], "uploading": [], "keepOld": False}},
    }
    messages = "".join(f"{key}\t{json.dumps(value)}\n" for key, value in requests.items())
    response = subprocess.run(command, input=messages, text=True, capture_output=True, timeout=30, check=True)
    replies = dict(line.split("\t", 1) for line in response.stdout.splitlines())
    assert {key: json.loads(value) for key, value in replies.items()} == {
        "-1": {"result": {"needs_snapshot": True}}, "2": {"result": []}
    }, response
    print(f"Bundled runtime and workbench verified from {jar.parent.parent}.")


if __name__ == "__main__":
    main()
