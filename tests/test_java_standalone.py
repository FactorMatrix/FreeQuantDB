"""Exercise the executable JAR with no Python or separate worker on the receiving side."""
import json
import os
from pathlib import Path
import subprocess

import pytest

from fqdb.backend.spring import _command
from fqdb.service.client import Client
from fqdb.util import sha256
from gateway_helpers import loopback_config
from magnet_helpers import mirror
from test_contracts import DAYS, STOCK, setup_store


def java_env(root):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("PYTHON", "FQDB_"))}
    env.update(FQDB_USER_CONFIG=str(root.parent / "java-only.json"), PATH=str(Path(_command()[0]).parent))
    return env


def standalone(root, requests):
    result = subprocess.run(
        [*_command(), "mcp", "--data-dir", str(root)], check=True, capture_output=True, timeout=80,
        text=True, encoding="utf-8", env=java_env(root),
        input="".join(json.dumps({"jsonrpc": "2.0", "id": index, "method": "tools/call",
                                  "params": {"name": name, "arguments": args}}) + "\n"
                      for index, (name, args) in enumerate(requests)),
    )
    replies = [json.loads(line) for line in result.stdout.splitlines()]
    assert [reply["id"] for reply in replies] == list(range(len(requests))), result.stderr
    return [reply["result"] for reply in replies]


def test_standalone_reads_order_and_limits_without_a_worker(data_root):
    setup_store(data_root)
    query = {"scope": "cn/stock/base/1d", "start_date": DAYS[0], "end_date": DAYS[1]}
    status, page, invalid, missing = standalone(data_root, [
        ("status", {}), ("load_market_data", query | {"limit": 3}),
        ("load_market_data", query | {"limit": 0}),
        ("load_market_data", query | {"start_date": "1999-01-01", "end_date": "1999-01-02"}),
    ])
    assert not status["structuredContent"]["service_running"]
    data = page["structuredContent"]
    assert (data["total_rows"], data["returned_rows"], data["truncated"]) == (4, 3, True)
    assert [(row["instrument"], row["trading_date"]) for row in data["rows"]] == [
        (STOCK[0], DAYS[0]), (STOCK[0], DAYS[1]), (STOCK[1], DAYS[0]),
    ]
    assert invalid["isError"] and missing["isError"]
    assert Client(data_root).endpoint() is None


def test_standalone_foreground_download(data_root):
    source = data_root / "source"
    setup_store(source)
    receiver = Client(loopback_config(data_root / "receiver"))
    provider = subprocess.Popen([*_command(), "provider", "run", "-d", str(source)],
                                env=java_env(source), text=True, encoding="utf-8", stdout=subprocess.PIPE)
    try:
        import concurrent.futures
        with concurrent.futures.ThreadPoolExecutor(1) as reader:
            try:
                state = json.loads(reader.submit(provider.stdout.readline).result(timeout=30))
            except Exception:
                provider.kill()
                raise
        assert state["eligible"] > 0
        port = state["listen_port"]
        receiver.config.change_peers("nodes", "set", {"ip": "127.0.0.1", "port": port, "enabled": True, "note": ""})
        assert receiver.endpoint() is None
        first = {"scope": "cn/stock/base/1d", "start_date": DAYS[0], "end_date": DAYS[0]}
        output = standalone(receiver.config.root, [
            ("refresh_catalog", {"source": str(mirror(source))}),
            ("download_market_data", first | {"timeout": 35}),
            ("load_market_data", first),
        ])
        refreshed, download, loaded = output
        assert not refreshed["isError"], refreshed
        assert not download["isError"], download
        transfer = download["structuredContent"]
        assert transfer["status"] == "complete", transfer
        assert transfer["tasks"][0]["metrics"]["bt_pieces_verified"]
        assert transfer["tasks"][0]["metrics"]["downloaded"] > 0
        relative = transfer["tasks"][0]["body"]["entry"]["file"]
        assert sha256(receiver.config.root / relative) == sha256(source / relative)
        assert loaded["structuredContent"]["total_rows"] == 2

        def cli(command):
            result = subprocess.run(
                [*_command(), command, first["scope"], "--start-date", DAYS[1], "--end-date", DAYS[1],
                 "-d", str(receiver.config.root)], capture_output=True, text=True, timeout=55, env=java_env(source),
            )
            assert result.returncode == 0, result.stderr
            return json.loads(result.stdout)

        preview = cli("plan")
        assert len(preview["items"]) == 1 and preview["items"][0]["action"] == "verify_or_download"
        received = cli("download")
        assert received["status"] == "complete"
        task = received["tasks"][0]
        assert task["metrics"]["bt_pieces_verified"] and task["metrics"]["downloaded"] > 0
        relative = task["body"]["entry"]["file"]
        assert sha256(receiver.config.root / relative) == sha256(source / relative)
        assert cli("sync")["task_ids"] == []
        assert receiver.endpoint() is None
    finally:
        provider.terminate()
        try:
            provider.wait(timeout=20)
        except subprocess.TimeoutExpired:
            provider.kill()
            provider.wait()
            raise
        if receiver.endpoint():
            receiver.call("shutdown")


def test_conflicting_batch_rolls_back_inventory_and_queue(data_root):
    from fqdb.backend.repositories.metadata import Store
    from fqdb.util import FQDBError
    store = Store(loopback_config(data_root).root)
    items = [{"action": "verify_or_download", "package": {
        "scope": "cn/stock/base/1d", "period": day.replace("-", ""),
        "magnet": "magnet:?xt=urn:btih:" + "a" * 40, "size_bytes": 100,
    }} for day in DAYS[:2]]
    with pytest.raises(FQDBError):
        store._storage("storage.task_packages", root=str(store.root), items=items, resume=False)
    assert not store._storage("storage.task_list")
    assert not store.entries()


def test_java_service_downloads_saved_subscription_without_python(data_root):
    import concurrent.futures
    from contextlib import contextmanager

    from gateway_helpers import wait_for

    @contextmanager
    def owner(root, mode):
        child = subprocess.Popen([*_command(), mode, "run", "-d", str(root)], env=java_env(root),
                                 text=True, encoding="utf-8", stdout=subprocess.PIPE)
        try:
            with concurrent.futures.ThreadPoolExecutor(1) as reader:
                try:
                    status = json.loads(reader.submit(child.stdout.readline).result(timeout=40))
                except BaseException:
                    child.kill()
                    raise
            yield child, status
        finally:
            child.terminate()
            try:
                child.wait(timeout=25)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
                raise

    def cli(*args):
        response = subprocess.run([*_command(), *args, "-d", str(root)], env=java_env(root), capture_output=True,
                                  text=True, encoding="utf-8", timeout=45)
        assert response.returncode == 0, response.stderr
        return json.loads(response.stdout)

    source = data_root / "SYNTHETIC-source"
    store, schema, _ = setup_store(source)
    root = data_root / "SYNTHETIC-service"
    receiver = Client(loopback_config(root))
    scope = schema.id + "/1d"
    catalog = str(mirror(source))
    with owner(source, "provider") as (_, provider):
        receiver.config.change_peers("nodes", "set", {"ip": "127.0.0.1", "port": provider["listen_port"], "enabled": True, "note": ""})
        cli("catalog", "refresh", "--source", catalog)
        selection = cli("subscribe", scope, "--source", catalog, "--download",
                        "--start-date", DAYS[0], "--end-date", DAYS[0])
        assert selection["id"] == scope and selection["download"]
        first = store.entries(f"{schema.id}/1d", DAYS[0], DAYS[0])[0]
        idle = cli("status")
        assert not idle["service_running"] and not idle["data_root_in_use"]
        assert cli("tasks")["tasks"] == []
        with owner(root, "service") as (child, status):
            assert status["listen_port"] > 0
            assert receiver.endpoint()["pid"] == child.pid
            assert cli("status")["data_root_in_use"]

            def delivered():
                assert child.poll() is None
                path = root / first.file
                return path.is_file() and sha256(path) == sha256(source / first.file)

            wait_for(delivered, timeout=45)
        assert any(task["status"] == "complete" for task in cli("tasks")["tasks"])
        assert not cli("status")["data_root_in_use"]
        assert not (root / store.entries(f"{schema.id}/1d", DAYS[1], DAYS[1])[0].file).exists()
        assert cli("plan", scope, "--start-date", DAYS[0], "--end-date", DAYS[0])["items"][0]["action"] == "ready"


def test_java_catalog_describe_preserves_external_file(data_root):
    from fqdb.catalog.magnet import MagnetCatalog, package_path
    from event_fixture import SCOPE, event_file, event_index

    root = loopback_config(data_root / "SYNTHETIC-external").root
    MagnetCatalog(root).write_dataset(SCOPE, event_index())
    source = data_root / "unaltered input.parquet"
    event_file(source, "2025-03-03")
    before = source.read_bytes()
    relative = package_path(SCOPE, "20250303")
    result = subprocess.run(
        [*_command(), "catalog", "describe", relative, "--input-file", str(source), "-d", str(root)],
        env=java_env(root), check=True, capture_output=True, text=True, timeout=40,
    )
    described = json.loads(result.stdout)
    assert described["package"]["sha256"] == sha256(source)
    assert described["info_hash"] in described["package"]["magnet"]
    assert (root / "data" / relative.removesuffix(".json")).read_bytes() == before == source.read_bytes()
    assert not (root / ".state/state/service.json").exists()


def test_catalog_command_uses_existing_gateway_for_external_file(data_root):
    from fqdb.catalog.magnet import MagnetCatalog, package_path
    from fqdb.cli.catalogs import _catalog
    from event_fixture import SCOPE, event_file, event_index

    client = Client(loopback_config(data_root / "SYNTHETIC-active").root)
    MagnetCatalog(client.config.root).write_dataset(SCOPE, event_index())
    source = data_root / "external.parquet"
    event_file(source, "2025-03-03")
    endpoint, _ = client.open_gateway()
    try:
        relative = package_path(SCOPE, "20250303")
        result = _catalog(client, {"operation": "describe", "source": relative, "input_file": str(source)})
        assert result["package"]["sha256"] == sha256(source)
        assert client.endpoint()["pid"] == endpoint["pid"]
    finally:
        client.call("shutdown")
