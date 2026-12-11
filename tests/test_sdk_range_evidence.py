"""Observe native evidence work for a whole range, including revisions outside the requested days."""
from database_helpers import database_connection
import json

from fqdb.backend.repositories.metadata import Store
from fqdb.backend.spring import manage
from fqdb.catalog.models import MAGNET_ENTRY_VERSION, RICH_ENTRY_VERSION


def test_archive_evidence_uses_one_range_query_and_checks_outside_request(data_root, monkeypatch):
    store = Store(data_root)
    scope = ("cn/stock/base", "1m")
    jan, feb = "2025-01-02", "2025-02-03"

    with database_connection(store) as connection:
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
    storage = store._storage
    calls = []
    def traced_storage(operation, **args):
        calls.append((operation, args))
        return storage(operation, **args)
    monkeypatch.setattr(store, "_storage", traced_storage)
    facts = store.day_revision_facts(*scope, plan["spans"])
    assert len(facts) == 4
    assert calls == [("inventory.day_facts", {"dataset": scope[0], "frequency": scope[1], "spans": plan["spans"]})]
    candidates = [{"hash": "year", "period": "2025", "sources": {jan: "jan", feb: "old"}},
                  {"hash": "month", "period": "202501", "sources": {jan: "jan"}}]
    # At the same numerical version a published sparse day wins over the local rich day.
    assert manage("query.currentArchives", {"children": facts, "archives": candidates}) == ["year", "month"]
    rich_only = [c for c in facts if not c["sparse"]]
    assert manage("query.currentArchives", {"children": rich_only, "archives": candidates}) == ["month"]
