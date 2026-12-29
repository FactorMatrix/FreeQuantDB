"""Offline synthetic service integration, including persistent background work."""

from contextlib import ExitStack
import json
import time


import fqdb
from fqdb.service.client import Client
from magnet_helpers import mirror
from test_contracts import setup_store
from gateway_helpers import gateway_session, loopback_config


def wait_job(client, identity):
    end = time.monotonic() + 20
    while time.monotonic() < end:
        row = client.call("job_status", {"id": identity})
        if row["status"] in ("complete", "failed", "cancelled"):
            return row
        time.sleep(0.1)
    raise AssertionError("Synthetic service job timed out")


def shutdown(client):
    if client.endpoint():
        client.call("shutdown")
    end = time.monotonic() + 15
    while client.endpoint() and time.monotonic() < end:
        time.sleep(0.1)


def test_public_management_facades_and_cli_use_one_owner(data_root):
    import subprocess
    import sys

    publisher = data_root / "SYNTHETIC-publisher"
    store, schema, _ = setup_store(publisher)
    root = data_root / "SYNTHETIC-manager"
    loopback_config(root)
    fqdb.init(root)
    client = Client(root)
    session = ExitStack()

    def cli(*arguments):
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "fqdb",
                *arguments,
                "--data-dir",
                str(root),
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    try:
        session.enter_context(gateway_session(client))
        fqdb.catalog.add(mirror(publisher))
        owner_pid = client.endpoint()["pid"]
        fqdb.peers.add("127.0.0.2", 23456, enabled=False, note="SYNTHETIC disabled node")
        assert cli("peers", "list")["nodes"][0]["enabled"] is False
        fqdb.peers.enable("127.0.0.2", 23456)
        assert cli("peers", "disable", "127.0.0.2", "23456")["nodes"][0]["enabled"] is False
        fqdb.peers.remove("127.0.0.2", 23456)
        assert fqdb.peers.list()["nodes"] == []
        cli("provider", "priority", "set", "127.0.0.2", "--level", "high")
        assert fqdb.provider.priorities()["rules"][0]["level"] == "high"
        assert cli("provider", "priority", "list")["rules"][0]["ip"] == "127.0.0.2"
        fqdb.provider.enable_priority("127.0.0.2", False)
        assert not fqdb.provider.priorities()["rules"][0]["enabled"]
        fqdb.provider.remove_priority("127.0.0.2")
        scanned = fqdb.catalog.scan()
        assert len(scanned["packages"]) == 2 and all(
            p["local_status"] == "missing" for p in scanned["packages"]
        )
        fqdb.register_dataset(schema)
        fqdb.sources.configure(
            "SYNTHETIC-input", "synthetic", {"days": ["2026-11-12"], "symbols": ["000100.SZ", "600000.SH"]}
        )
        assert fqdb.sources.list()["sources"][0]["availability"]["status"] == "synthetic"
        assert cli("sources", "list")["sources"][0]["id"] == "SYNTHETIC-input"
        preview = fqdb.sources.fetch(
            "SYNTHETIC-input", f"{schema.id}/1d", start_date="2026-11-12", end_date="2026-11-12"
        )
        assert preview["dry_run"] and not preview["network_performed"]
        assert list((root / "data").rglob("*.parquet")) == []
        job = fqdb.sources.fetch(
            "SYNTHETIC-input",
            f"{schema.id}/1d",
            start_date="2026-11-12",
            end_date="2026-11-12",
            version=2,
            dry_run=False,
            background=True,
        )
        result = fqdb.jobs.wait(job["job_id"], timeout=20)
        assert result["status"] == "complete" and len(result["result"]["published"]) == 1
        assert cli("jobs", "status", job["job_id"])["status"] == "complete"
        assert any(j["id"] == job["job_id"] for j in fqdb.jobs.list()["jobs"])
        assert cli("jobs", "list")["jobs"]
        assert cli("catalog", "remove", str(mirror(publisher)))["sources"] == []
        assert fqdb.catalog.list_sources() == []
        assert client.endpoint()["pid"] == owner_pid
    finally:
        session.close()
        shutdown(client)
