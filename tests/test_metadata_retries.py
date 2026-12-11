"""Native discovery can finish while an authorized magnet is waiting to retry."""
from database_helpers import database_connection
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import socket
import struct
from threading import Event, Thread
from types import SimpleNamespace
from uuid import uuid4

import libtorrent as lt
import pytest

from fqdb.bt.engine import Engine
from fqdb.bt.torrents import torrent_cache_path
from fqdb.catalog.models import Entry
from fqdb.backend.services import transfers as transfer_service
from fqdb.backend.services.core import Owner
from fqdb.util import sha256
from gateway_helpers import loopback_config
from test_magnet_metadata import _native_fixture, _until


def tick_until(owner, predicate, timeout=15):
    def tick():
        owner.tick()
        return predicate()

    _until(tick, timeout=timeout)


def test_explicit_resume_and_seed_exclusion_use_one_database_batch(data_root, monkeypatch):
    owner = Owner(loopback_config(data_root))
    try:
        store = owner.store
        ids = [f"{i:040x}" for i in range(10_000)]
        paused, finished, separate = "paused", "finished", "other-owner"
        with database_connection(store) as db:
            db.executemany(
                "INSERT INTO tasks(id,status,body) VALUES(?,'checking','{}')",
                ((identity,) for identity in [*ids, separate]),
            )
            db.executemany("INSERT INTO tasks(id,status,body) VALUES(?,?,'{}')",
                           [(paused, "paused"), (finished, "complete")])
            db.executemany("INSERT INTO hidden_task_history VALUES(?)", [(ids[0],), (finished,)])
        original = lambda: database_connection(store)
        operations = []
        task_storage = store._task_storage

        with monkeypatch.context() as patch:
            def counted_storage(operation, **args):
                operations.append(operation)
                return task_storage(operation, **args)
            patch.setattr(store, "_task_storage", counted_storage)
            owner.transfers.activate([*ids, paused, finished])
            assert operations == ["task_resume"]
            assert owner.transfers.active_ids([*ids, paused, finished, separate]) == set(ids)
            assert operations == ["task_resume", "task_scheduled"]
            owner.transfers.activate(ids)
            assert operations == ["task_resume", "task_scheduled"]
        with original() as db:
            queued = db.execute(
                "SELECT count(*) FROM tasks WHERE status='queued' AND reason='explicit_restart_resume'"
            ).fetchone()[0]
            assert queued == len(ids)
            assert [r["id"] for r in db.execute("SELECT id FROM hidden_task_history")] == [finished]
            assert db.execute("SELECT status FROM tasks WHERE id=?", (separate,)).fetchone()[0] == "checking"
    finally:
        owner.close()


def test_scheduler_reads_only_authorized_candidates_and_opens_bodies_in_start_order(data_root, monkeypatch):
    owner = Owner(loopback_config(data_root))
    try:
        store, transfers = owner.store, owner.transfers
        old, due, fresh, blocked, preparing, active, delayed, other = [
            store.enqueue({"info_hash": f"{i:040x}"}) for i in range(8)
        ]
        with database_connection(store) as db:
            db.executemany(
                "INSERT INTO tasks(id,status,body) VALUES(?,'complete','{}')",
                [(f"{i:040x}",) for i in range(100, 10_100)],
            )
            db.executemany("UPDATE tasks SET status=?,updated_at=?,next_retry=? WHERE id=?", [
                ("queued", "01", 0, old), ("retry_wait", "02", 0, due), ("queued", "02", 0, fresh),
                ("retry_wait", "03", 0, blocked), ("preparing", "04", 0, preparing),
                ("checking", "05", 0, active), ("retry_wait", "00", 10**12, delayed),
                ("queued", "00", 0, other),
            ])
        transfers.activate([old, due, fresh, blocked, preparing, active, delayed], queued=True)
        queries, decoded, started, failed, removed = [], [], [], [], []
        db_context, read_task, task_storage = lambda: database_connection(store), store.task, store._task_storage

        def traced_storage(operation, **args):
            if operation in ("task_scheduled", "task_queue", "task_queue_page"):
                queries.append((operation, args))
            return task_storage(operation, **args)

        def track_decode(identity):
            decoded.append(identity)
            return read_task(identity)

        def begin(task):
            identity = task["body"]["entry"]["info_hash"]
            started.append(identity)
            if identity == old:
                raise ValueError("synthetic preparation error")
            if task["status"] == "queued":
                store.set_task(identity, status="checking")

        def fail(identity, reason, retry):
            assert not retry
            failed.append(identity)
            store.set_task(identity, status="failed", reason=reason)

        monkeypatch.setattr(store, "_task_storage", traced_storage)
        monkeypatch.setattr(store, "task", track_decode)
        monkeypatch.setattr(transfers, "begin", begin)
        monkeypatch.setattr(transfers, "fail", fail)
        with monkeypatch.context() as native:
            native.setattr(owner, "_engine", SimpleNamespace(metadata_pending={delayed}, remove=removed.append))
            assert transfers.has_work() and not decoded
            assert len(queries) == 1 and queries[0][0] == "task_scheduled" and queries[0][1]["first_only"]
            transfers._start_ready({"max_active": 3})
            assert decoded == started == [old, due, preparing]
            assert failed == [old] and removed == [delayed]
            assert [operation for operation, _ in queries] == ["task_scheduled", "task_queue"]
            schedule = ("SELECT t.id,t.status,t.next_retry FROM json_each(?) AS a "
                        "CROSS JOIN tasks AS t ON t.id=a.value "
                        "WHERE t.status IN (SELECT value FROM json_each(?)) ORDER BY t.updated_at,t.id")
            with db_context() as db:
                assert db.execute("SELECT status FROM tasks WHERE id=?", (blocked,)).fetchone()[0] == "queued"
                plan = [r["detail"] for r in db.execute("EXPLAIN QUERY PLAN " + schedule,
                                                        (json.dumps([old, due]), json.dumps(["queued"])))]
            assert any("SEARCH t " in row and "id=?" in row for row in plan)
            decoded.clear()
            transfers._start_ready({"max_active": 3})
            assert decoded == [preparing]
        transfers._authorized.clear()
        queries.clear()
        assert not transfers.has_work()
        transfers._start_ready({"max_active": 3})
        assert queries == []
    finally:
        owner.close()


def test_full_native_queue_uses_bounded_pages_and_authorizes_only_changes(data_root, monkeypatch):
    owner = Owner(loopback_config(data_root))
    try:
        store, transfers = owner.store, owner.transfers
        active, waiting = "active", "due"
        queued = [f"{i:040x}" for i in range(9_998)]
        timestamp = 1
        observed = []
        with database_connection(store) as db:
            db.executemany("INSERT INTO tasks(id,status,body,updated_at,next_retry) VALUES(?,?,'{}',?,?)", [
                (active, "checking", "01", 0),
                (waiting, "retry_wait", "02", 5),
                *((identity, "queued", "03", 0) for identity in queued),
                ("other-owner", "queued", "00", 0),
            ])
            db.execute("INSERT INTO hidden_task_history VALUES(?)", (waiting,))
        original = store._task_storage

        def trace(operation, **args):
            result = original(operation, **args)
            if operation.startswith("task_queue"):
                observed.append((operation, args, result))
            return result

        monkeypatch.setattr(transfer_service, "time", SimpleNamespace(time=lambda: timestamp))
        monkeypatch.setattr(store, "_task_storage", trace)
        transfers.activate([active, waiting, *queued], queued=True)
        with monkeypatch.context() as native:
            native.setattr(owner, "_engine", SimpleNamespace(metadata_pending=set()))
            for timestamp in (1, 2, 3, 4):
                transfers._start_ready({"max_active": 1})
            assert all(result["actions"] == [] for _, _, result in observed)
            assert len(observed[0][1]["ids"]) == 10_000
            assert all("ids" not in request for _, request, _ in observed[1:])
            assert store.task(waiting)["status"] == "retry_wait"
            timestamp = 5
            transfers._start_ready({"max_active": 1})
            assert store.task(waiting)["status"] == "queued"
            with database_connection(store) as db:
                assert not db.execute("SELECT 1 FROM hidden_task_history WHERE id=?", (waiting,)).fetchone()
            assert observed[-1][2]["actions"] == []

            # Explicit owner changes send only the different IDs. A stale JVM
            # token must obtain a new complete authorization before doing work.
            transfers._authorized.remove(queued[0])
            transfers.activate(["other-owner"], queued=True)
            transfers._start_ready({"max_active": 1})
            assert observed[-1][1]["add_ids"] == ["other-owner"]
            assert observed[-1][1]["remove_ids"] == [queued[0]]
            transfers._queue_plan = str(uuid4()), frozenset(transfers._authorized)
            transfers._start_ready({"max_active": 1})
            assert observed[-2][2] == {"need_authorization": True}
            assert len(observed[-1][1]["ids"]) == 10_000

            # A free slot must expose only one bounded page even on a
            # 10,000-row queue. Filling it should not fetch the rest.
            store.set_task(active, status="complete")
            store.set_task("other-owner", status="queued")
            started = []
            def begin(task):
                started.append(task["id"])
                store.set_task(task["id"], status="checking")
            monkeypatch.setattr(transfers, "begin", begin)
            observed.clear()
            transfers._start_ready({"max_active": 1})
            assert started == [queued[1]]
            assert len(observed) == 1 and len(observed[0][2]["actions"]) == 32
    finally:
        owner.close()


def test_queue_page_continues_after_launch_failures_and_preserves_late_preparation(data_root, monkeypatch):
    owner = Owner(loopback_config(data_root))
    try:
        store, transfers = owner.store, owner.transfers
        candidates = [f"{i:040x}" for i in range(80)]
        prepared = "last-preparing"
        with database_connection(store) as db:
            db.executemany("INSERT INTO tasks(id,status,body,updated_at) VALUES(?,?,'{}',?)", [
                *((identity, "queued", "01") for identity in candidates),
                (prepared, "preparing", "02"),
                ("forbidden", "queued", "00"),
            ])
        transfers.activate([*candidates, prepared], queued=True)
        starts, pages = [], []
        original = store._task_storage

        def begin(task):
            starts.append(task["id"])
            if len(starts) <= 40:
                raise ValueError("synthetic launch failure")
            if task["status"] == "queued":
                store.set_task(task["id"], status="checking")

        def fail(identity, reason, retry):
            assert not retry and reason == "synthetic launch failure"
            store.set_task(identity, status="failed", reason=reason)

        def count(operation, **args):
            result = original(operation, **args)
            if operation.startswith("task_queue"):
                pages.append((operation, len(result["actions"])))
            return result

        monkeypatch.setattr(transfers, "begin", begin)
        monkeypatch.setattr(transfers, "fail", fail)
        monkeypatch.setattr(store, "_task_storage", count)
        with monkeypatch.context() as native:
            native.setattr(owner, "_engine", SimpleNamespace(metadata_pending=set()))
            transfers._start_ready({"max_active": 2})
        assert starts == [*candidates[:41], prepared]
        assert pages == [("task_queue", 32), ("task_queue_page", 32), ("task_queue_page", 1)]
        assert store.task("forbidden")["status"] == "queued"
    finally:
        owner.close()


def test_late_tracker_reply_survives_metadata_retry(data_root, monkeypatch):
    config, entry, source, metadata = _native_fixture(data_root / "seed", "2005.parquet")
    receiver = loopback_config(data_root / "receiver")
    receiver.update(listen="127.0.0.3:0", discovery=True)
    cached = torrent_cache_path(receiver.root, entry)
    announced, release = Event(), Event()

    class Tracker(BaseHTTPRequestHandler):
        def do_GET(self):
            peers = b""
            if not announced.is_set():
                announced.set()
                if release.wait(10):
                    peers = endpoint
            elif cached.exists():
                # Older native bindings reopen a public torrent after validation.
                peers = endpoint
            reply = lt.bencode({b"interval": 60, b"peers": peers})
            self.send_response(200)
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        def log_message(self, *_):
            pass

    with HTTPServer(("127.0.0.1", 0), Tracker) as tracker:
        url = f"http://127.0.0.1:{tracker.server_port}/announce"
        monkeypatch.setattr("fqdb.bt.torrents.PUBLIC_TRACKERS", (url,))
        monkeypatch.setattr("fqdb.bt.torrents.WEBTORRENT_TRACKERS", ())
        monkeypatch.setattr("fqdb.bt.engine.DHT_BOOTSTRAP_NODES", "")
        native = lt.session
        local = {"enable_dht": False, "enable_lsd": False}
        monkeypatch.setattr(lt, "session", lambda settings: native(settings | local))
        server = Thread(target=tracker.serve_forever, daemon=True)
        server.start()
        sender = Engine(config.root, config.read() | {"listen": "127.0.0.2:0"})
        owner = Owner(receiver)
        try:
            endpoint = socket.inet_aton("127.0.0.2") + struct.pack("!H", sender.session.listen_port())
            seed = sender.add(entry.info_hash, metadata, source.parent, recheck=True, upload_only=True)
            _until(lambda: seed.status().is_seeding, sender)
            identity = owner.store.enqueue(entry)
            owner.transfers.activate([identity])
            tick_until(owner, announced.is_set)
            # Expire the configured first window while its actual native announce is in flight.
            owner.transfers.started[identity] -= receiver.read()["peer_timeout"] + 1
            owner.tick()
            assert owner.store.task(identity)["status"] == "retry_wait"
            release.set()

            def metadata_arrived():
                handle = owner.engine.handles.get(identity)
                return handle is not None and handle.status().has_metadata

            tick_until(owner, metadata_arrived, timeout=6)
            assert owner.store.task(identity)["status"] == "retry_wait"
            assert not cached.exists()
            assert owner.engine.handles[identity].status().total_payload_download == 0
            owner.store.set_task(identity, next_retry=0)

            tick_until(owner, lambda: owner.store.task(identity)["status"] == "complete")
            task = owner.store.task(identity)
            assert task["attempts"] == 2 and task["metrics"]["bt_pieces_verified"]
            assert task["metrics"]["payload_before_validation"] == 0
            assert task["body"]["entry"]["magnet"] == entry.magnet
            assert sha256(receiver.root / entry.file) == sha256(source)
        finally:
            release.set()
            owner.close()
            sender.close()
            tracker.shutdown()
            server.join()


def enqueue_offline(owner, mark):
    identity = mark * 40
    entry = Entry.from_magnet("cn/stock/base", "1d", "2005", "magnet:?xt=urn:btih:" + identity)
    owner.store.enqueue(entry)
    owner.transfers.activate([identity])
    return identity


def expire_window(owner, identity):
    owner.transfers.started[identity] -= owner.config.read()["peer_timeout"] + 1
    owner.tick()


def enter_backoff(owner):
    identity = enqueue_offline(owner, "a")
    tick_until(owner, lambda: identity in owner.engine.metadata_pending)
    expire_window(owner, identity)
    assert owner.store.task(identity)["status"] == "retry_wait"
    assert identity in owner.engine.metadata_pending
    return identity


@pytest.mark.parametrize(("action", "state"), [("pause", "paused"), ("cancel", "cancelled")])
def test_stopping_metadata_retry_releases_lookup(data_root, action, state):
    owner = Owner(loopback_config(data_root))
    try:
        identity = enter_backoff(owner)
        owner.transfers.control(identity, action)
        assert owner.store.task(identity)["status"] == state
        assert identity not in owner.engine.handles and identity not in owner.engine.metadata_pending
        assert not owner.transfers.has_work()
    finally:
        owner.close()


def test_pending_retry_yields_slot_and_exhausts_original_budget(data_root):
    config = loopback_config(data_root)
    config.update(max_active=1, max_retries=1)
    owner = Owner(config)
    try:
        first = enter_backoff(owner)
        second = enqueue_offline(owner, "b")
        tick_until(owner, lambda: second in owner.engine.metadata_pending)
        assert first not in owner.engine.handles
        owner.store.set_task(first, next_retry=0)
        owner.tick()
        assert owner.store.task(first)["status"] == "queued"
        assert owner.store.task(first)["attempts"] == 1
        owner.transfers.control(second, "cancel")
        tick_until(owner, lambda: first in owner.engine.metadata_pending)
        assert owner.store.task(first)["attempts"] == 2
        expire_window(owner, first)
        assert owner.store.task(first)["status"] == "failed"
        assert first not in owner.engine.handles and not owner.transfers.has_work()
    finally:
        owner.close()


def test_restart_during_metadata_retry_requires_authorization(data_root):
    config = loopback_config(data_root)
    owner = Owner(config)
    try:
        identity = enter_backoff(owner)
    finally:
        owner.close()
    restarted = Owner(config)
    try:
        assert restarted.transfers.task_state(restarted.store.task(identity))["status"] == "paused"
        restarted.store.set_task(identity, next_retry=0)
        restarted.tick()
        assert restarted._engine is None
        restarted.transfers.activate([identity])
        tick_until(restarted, lambda: identity in restarted.engine.metadata_pending)
        assert restarted.store.task(identity)["attempts"] == 2
    finally:
        restarted.close()
