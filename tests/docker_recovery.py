"""Explicit Linux Docker integration check. Use a local image and an isolated loopback network."""

import json
import os
import socket
import subprocess
from contextlib import closing

import sqlite3

from fqdb.util import sha256
from gateway_helpers import loopback_config, wait_for
from magnet_helpers import mirror
from test_contracts import DAYS, setup_store


def docker(*args):
    return subprocess.run(
        ["docker", *args], check=True, text=True, capture_output=True, timeout=90
    ).stdout.strip()


def test_container_recovers_subscription_then_seeds_without_original_provider(data_root):
    image = os.environ["FQDB_TEST_IMAGE"]
    source, schema, _ = setup_store(data_root / "source")
    catalog = "/lab/" + mirror(source.root).name
    receiver, relay = data_root / "receiver", data_root / "relay"
    for directory in (receiver, relay):
        loopback_config(directory)
    scope = schema.id + "/1d"
    bounds = ["--start-date", DAYS[0], "--end-date", DAYS[0]]
    entry, = source.entries(schema.id, "1d", DAYS[0], DAYS[0])
    expected = sha256(source.root / entry.file)
    opts = [
        "--network", "none", "--pull", "never", "--user", f"{os.getuid()}:{os.getgid()}",
        "-v", f"{data_root}:/lab", "-v", f"{receiver}:/data",
        "-e", "FQDB_USER_CONFIG=/lab/home.json", "-e", "JAVA_TOOL_OPTIONS=-Duser.home=/tmp",
    ]

    def state():
        database = receiver / ".state/state/index.sqlite3"
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as connection:
            row = connection.execute("SELECT status FROM tasks WHERE id=?", (entry.info_hash,)).fetchone()
            return row[0] if row else None

    def peer(directory, port):
        loopback_config(directory).change_peers(
            "nodes", "set", {"ip": "127.0.0.1", "port": port, "enabled": True, "note": ""}
        )

    def standalone(*args):
        return json.loads(docker("run", "--rm", *opts, image, *args))

    standalone("update", "--source", catalog)
    saved = standalone("subscribe", scope, "--source", catalog, "--download", *bounds)
    assert saved["id"] == scope and saved["download"]
    container = docker("run", "--detach", *opts, image)
    try:
        wait_for(state, timeout=45)
        assert state() not in ("complete", "failed")
        docker("stop", "-t", "20", container)
        # The provider runs in the same network namespace, with a separate locked root.
        with socket.socket() as reserve:
            reserve.bind(("127.0.0.1", 0))
            port = reserve.getsockname()[1]
        loopback_config(source.root).update(listen=f"127.0.0.1:{port}")
        peer(receiver, port)
        docker("start", container)
        registration = receiver / ".state/state/service.json"
        wait_for(registration.is_file, timeout=35)
        docker("exec", "-d", "-e", "FQDB_CONTAINER=0", container, "fqdb", "provider", "run", "-d", "/lab/source")
        wait_for(lambda: state() == "complete", timeout=55)
        assert sha256(receiver / entry.file) == expected

        # Restart also terminates the exec'd provider. Only the receiver starts up again.
        docker("restart", "-t", "25", container)
        wait_for(registration.is_file, timeout=35)
        owner = json.loads(docker("exec", container, "fqdb", "status"))
        assert owner["provider"] and owner["listening"] and owner["listen_port"] > 0
        assert any(item["id"] == scope and item["body"]["download"] and item["body"]["enabled"] for item in owner["subscriptions"])
        peer(relay, owner["listen_port"])

        def consumer(*args):
            return json.loads(docker("exec", "-e", "FQDB_CONTAINER=0", container,
                                     "fqdb", *args, "-d", "/lab/relay"))

        consumer("update", "--source", catalog)
        result = consumer("download", scope, *bounds)
        assert result["status"] == "complete"
        assert sha256(relay / entry.file) == expected
    finally:
        docker("rm", "-f", "-v", container)
