"""Observe native evidence work for a whole range, including revisions outside the requested days."""
from collections import Counter
from contextlib import contextmanager
from hashlib import sha256
import os
import json
from types import SimpleNamespace

from fqdb.backend.repositories.metadata import Store
from fqdb.backend.services import sdk_download as sdk
from fqdb.backend.spring import manage
from fqdb.catalog.models import MAGNET_ENTRY_VERSION, RICH_ENTRY_VERSION
from fqdb.publish.paths import immutable_file


def test_archive_evidence_uses_one_range_query_and_checks_outside_request(data_root, monkeypatch):
    store = Store(data_root)
    scope = ("cn/stock/base", "1m")
    jan, feb = "2025-01-02", "2025-02-03"

    with store.db() as connection:
        for day, slot, kind, digest in [
            (jan, 1, RICH_ENTRY_VERSION, "jan"),
            (feb, 1, RICH_ENTRY_VERSION, "old"),
            (feb, 2, RICH_ENTRY_VERSION, "revised"),
            (feb, -2, MAGNET_ENTRY_VERSION, None),
        ]:
            body = json.dumps({"schema_version": kind, "daily_sources": {day: digest}})
            connection.execute("INSERT INTO entries VALUES(?,?,?,?,?,?)",
                               (day + str(slot), *scope, day, slot, body))
    archive = {"hash": "year", "period": "2025", "kind": "year", "sparse": False, "latest": "year", "published": "year"}
    month = dict(archive, hash="month", period="202501", kind="month", latest=None, published=None)
    stale = dict(archive, hash="retired", period="202402", latest="new")
    superseded = dict(archive, hash="superseded", period="202403", latest=None, published="new")
    plan = manage("query.probes", {"start": jan, "end": jan, "index": True, "upper": feb,
                                   "candidates": [archive, month, stale, superseded]})
    assert not plan["source"] and plan["spans"] == [["2025-01-01", "2025-12-31"]]
    assert plan["archives"] == ["year", "month"] and not plan["stat"]
    connection = store.db
    statements = []
    @contextmanager
    def traced_db():
        with connection() as db:
            db.set_trace_callback(statements.append)
            yield db
    monkeypatch.setattr(store, "db", traced_db)
    facts = store.day_revision_facts(*scope, plan["spans"])
    assert len(facts) == 4
    queries = [s for s in statements if "FROM json_each" in s]
    assert len(queries) == 1
    with connection() as conn:
        assert any("SEARCH e USING INDEX" in row["detail"] and "day>?" in row["detail"]
                   for row in conn.execute("EXPLAIN QUERY PLAN " + queries[0]))
    candidates = [{"hash": "year", "period": "2025", "sources": {jan: "jan", feb: "old"}},
                  {"hash": "month", "period": "202501", "sources": {jan: "jan"}}]
    # At the same numerical version a published sparse day wins over the local rich day.
    assert manage("query.currentArchives", {"children": facts, "archives": candidates}) == ["year", "month"]
    rich_only = [c for c in facts if not c["sparse"]]
    assert manage("query.currentArchives", {"children": rich_only, "archives": candidates}) == ["month"]


def test_lazy_sha_and_parquet_probes_are_batched_and_keep_package_identity(data_root, monkeypatch):
    local = {}
    public = {}
    expected_footer = []
    matched = {}
    known = {}
    raw = b"synthetic range proof"
    digest = sha256(raw).hexdigest()
    for i in range(1, 26):
        h, period = f"{i:040x}", f"202501{i:02}"
        entry = SimpleNamespace(info_hash=h, period=period, sparse=True, size=None,
                                sha256=None, file=f"data/{period}.parquet")
        path = immutable_file(data_root, entry)
        path.parent.mkdir(parents=True)
        path.write_bytes(raw)
        visible = data_root / entry.file
        visible.parent.mkdir(exist_ok=True)
        os.link(path, visible)
        local[h] = (entry, {"size": len(raw), "mtime_ns": path.stat().st_mtime_ns})
        if i <= 10:
            public[period] = {"info_hash": h, "sha256": digest}
            known[h] = "published"
        elif i <= 20:
            public[period] = {"info_hash": None, "sha256": digest}
            known[h] = "published"
            matched[period] = h
        else:
            public[period] = {"info_hash": None, "sha256": "0"*64}
            expected_footer.append(h)
    missing = next(iter(local))
    (data_root / local[missing][0].file).unlink()
    del known[missing]
    unstamped = next(iter(known))
    local[unstamped][1]["mtime_ns"] = None
    del known[unstamped]
    calls = Counter()
    def record(action, args):
        calls[action] += 1
        return manage(action, args)
    def read_footers(store, schema, frequency, files, start, end):
        calls["footer_batch"] += 1
        assert [e.info_hash for e, _ in files] == expected_footer
        return {e.info_hash: [start] for e, _ in files}
    def read_digest(path):
        calls["sha"] += 1
        return sha256(path.read_bytes()).hexdigest()
    monkeypatch.setattr(sdk, "manage", record)
    monkeypatch.setattr(sdk, "local_sparse_package_dates", read_footers)
    monkeypatch.setattr(sdk, "sha256", read_digest)
    observed, aliases, trusted = sdk._verified_dates(
        SimpleNamespace(root=data_root), local, {"stat": list(local), "archives": []},
        public, object(), "cn/stock/base", "1m", "2025-01-02", None)
    assert observed == dict.fromkeys(expected_footer, ["2025-01-02"])
    assert aliases == matched and trusted == known
    assert calls == {"query.probeDates": 2, "sha": 15, "footer_batch": 1}
