"""Exercise scheduled catalog updates with real detached workers and loopback BT peers."""

from pathlib import Path
import json
import subprocess
import sys
import time


from fqdb.bt.torrents import torrent_cache_path
from fqdb.publish.catalog import export_public_catalog
from fqdb.publish.paths import immutable_file
from fqdb.service.client import Client
from fqdb.backend.repositories.metadata import Store
from gateway_helpers import gateway_session, loopback_config
from magnet_helpers import mirror
from test_contracts import DAYS, sample_frame, setup_store
from test_gateway_autoseed import download_magnet
from test_gateway_lifecycle import shutdown, stopped, wait_for


def cli(client, *args):
    command = [sys.executable, "-m", "fqdb", "-d", str(client.config.root), *args]
    result = subprocess.run(command, capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def subscription(client):
    return client.get("/api/status")["subscriptions"][0]


def share_ready(client, *identities):
    status = client.get("/api/status")
    unfinished = {task["id"] for task in status["tasks"] if task["status"] != "complete"}
    seeding = {item["id"] for item in status["transfers"] if item["seeding"]}
    return set(identities) <= seeding - unfinished


def test_resident_autosync_updates_without_browser_and_seeds_original_and_revised_packages(data_root):
    publisher, schema, source = setup_store(data_root / "SYNTHETIC-publisher")
    origin = Client(publisher.root)
    receiver = Client(loopback_config(data_root / "SYNTHETIC-receiver").root)
    receiver.config.update(seed_old_versions=True)
    requested = publisher.entries(f"{schema.id}/1d", DAYS[1], DAYS[1])[0]
    unrelated = publisher.entries(f"{schema.id}/1d", DAYS[0], DAYS[0])[0]
    catalog = data_root / "SYNTHETIC-mirror"
    export_public_catalog(publisher, catalog, period=unrelated.period)
    receiver.call("source", {"source": str(catalog)})
    try:
        published = origin.call("provider_start")
        receiver.call("peers_add", {"ip": "127.0.0.1", "port": published["listen_port"]})
        setting = cli(
            receiver,
            "subscribe",
            f"{schema.id}/1d",
            "--interval",
            "10",
            "--download",
            "--start-date",
            DAYS[1],
            "--end-date",
            DAYS[1],
        )
        assert setting["download"] is True
        endpoint = receiver.ensure()
        first = wait_for(lambda: subscription(receiver)["body"].get("last_check"))
        assert subscription(receiver)["body"]["last_result"]["task_ids"] == []
        assert not receiver.get("/api/status")["transfers"]

        export_public_catalog(publisher, catalog)
        wait_for(lambda: share_ready(receiver, requested.info_hash), timeout=28)
        assert receiver.endpoint()["pid"] == endpoint["pid"]
        wait_for(lambda: subscription(receiver)["body"]["last_check"] > first)
        installed = Store(receiver.config.root)
        assert [task["id"] for task in installed.tasks()] == [requested.info_hash]
        assert installed._storage("storage.task_get", id=requested.info_hash)["body"]["entry"]["magnet"] == requested.magnet
        assert installed._storage("storage.task_get", id=requested.info_hash)["body"]["origin"] == "subscription"
        old_file = immutable_file(receiver.config.root, requested)
        old_meta = torrent_cache_path(receiver.config.root, requested)
        old_content, old_metadata = old_file.read_bytes(), old_meta.read_bytes()

        sample_frame(days=[DAYS[1]], correction=2).to_csv(source, index=False)
        from fqdb.publish.publisher import Publisher
        revised = Publisher(publisher).publish(f"{schema.id}/1d", source, version=2)
        origin.call("provider_start")
        revised_hash = revised["entries"][0]["info_hash"]
        assert revised_hash != requested.info_hash
        export_public_catalog(publisher, catalog)
        wait_for(lambda: share_ready(receiver, requested.info_hash, revised_hash), timeout=28)
        assert old_file.read_bytes() == old_content and old_meta.read_bytes() == old_metadata

        unavailable = catalog.with_name("SYNTHETIC-unavailable-mirror")
        catalog.rename(unavailable)
        wait_for(lambda: subscription(receiver)["body"].get("last_error"), timeout=22)
        assert share_ready(receiver, requested.info_hash, revised_hash)
        shutdown(origin)
        assert (
            download_magnet(
                data_root / "SYNTHETIC-third-peer",
                requested.magnet,
                receiver.get("/api/status")["listen_port"],
                Path(requested.file).name,
            )
            == old_content
        )

        last_check = subscription(receiver)["body"]["last_check"]
        attempts = {task["id"]: task["attempts"] for task in installed.tasks()}
        unavailable.rename(catalog)
        wait_for(lambda: subscription(receiver)["body"]["last_check"] > last_check, timeout=22)
        saved = subscription(receiver)
        assert saved["body"]["last_error"] is None and saved["body"]["last_result"]["task_ids"] == []
        assert {task["id"]: task["attempts"] for task in installed.tasks()} == attempts

        cli(receiver, "service", "stop")
        wait_for(lambda: stopped(receiver))
        assert installed._storage("registry.subscription", id=saved["id"])["body"]["last_check"] == saved["body"]["last_check"]
        assert receiver.endpoint() is None
        with gateway_session(receiver):
            wait_for(
                lambda: subscription(receiver)["body"]["last_check"] > saved["body"]["last_check"], timeout=22
            )
            wait_for(lambda: share_ready(receiver, revised_hash))
            assert receiver.endpoint()["pid"] != endpoint["pid"]
            assert subscription(receiver)["body"]["download"] is True
            assert {task["id"]: task["attempts"] for task in installed.tasks()} == attempts
    finally:
        for client in (receiver, origin):
            if client.endpoint():
                shutdown(client)


def test_catalog_only_subscription_uses_default_interval_and_never_downloads_without_scope(data_root):
    publisher, _, _ = setup_store(data_root / "SYNTHETIC-publisher")
    receiver = Client(loopback_config(data_root / "SYNTHETIC-receiver").root)
    receiver.call("source", {"source": str(mirror(publisher.root))})
    try:
        assert cli(receiver, "subscribe", "--download")["download"] is False
        assert receiver.endpoint() is not None
        with gateway_session(receiver):
            wait_for(lambda: subscription(receiver)["body"].get("last_check"))
        saved = subscription(receiver)
        assert saved["body"]["interval"] == 10800 and saved["body"]["download"] is False
        assert 10790 <= saved["next_run"] - time.time() <= 10800
        assert saved["body"]["last_result"]["package_count"] == 2
        assert receiver.get("/api/status")["tasks"] == []
    finally:
        if receiver.endpoint():
            shutdown(receiver)
