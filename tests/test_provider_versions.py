"""Historical synthetic versions remain eligible only with fresh verification."""

import time
import pytest

from fqdb.publish.paths import immutable_file
from test_contracts import sample_frame
from test_contracts import setup_store
from fqdb.publish.publisher import Publisher
from fqdb.util import FQDBError
from fqdb.backend.spring import wait_native_job


def until(predicate):
    end = time.monotonic() + 10
    while time.monotonic() < end:
        value = predicate()
        if value:
            return value
        time.sleep(0.05)
    raise AssertionError("Synthetic provider state did not converge")


def test_publication_rollback_restores_previous_bytes_and_evidence(data_root):
    store, schema, source = setup_store(data_root)
    first = store.active()[0][0]
    sample_frame(days=[first.start], correction=10).to_csv(source, index=False)
    Publisher(store).publish(f"{schema.id}/1d", source, version=2)
    def current():
        return next(e for e, _ in store.active() if e.key == first.key)

    def rollback(entry, previous=None):
        return wait_native_job("snapshot.rollback", {
            "root": str(store.root), "entry": entry.to_dict(), "previous": previous.to_dict() if previous else None,
        })

    second = current()
    assert second.info_hash != first.info_hash
    with pytest.raises(FQDBError, match="advanced concurrently"):
        rollback(first)
    assert current().info_hash == second.info_hash
    rollback(second, first)
    assert current().info_hash == first.info_hash
    assert (data_root / first.file).read_bytes() == immutable_file(data_root, first).read_bytes()
    assert first.info_hash in store._storage("inventory.verified") and second.info_hash not in store._storage("inventory.verified")
    assert second.info_hash not in store._storage("inventory.by_hash", ids=[second.info_hash])
