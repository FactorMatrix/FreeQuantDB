"""A forked SDK client owns its private core and reads the same offline data root."""

import multiprocessing
import os

import pytest

import fqdb
from fqdb.backend.repositories.metadata import Store
from fqdb.backend.spring import core
from fqdb.config import Config
from fqdb.demo import market_frame, market_schema
from fqdb.publish.publisher import Publisher


def _read(root, instrument):
    frame = fqdb.load("cn/stock/base/1d", "2005-01-04", "2005-01-04", instruments=instrument,
                      factos="close", auto_download=False, data_dir=root)
    return frame.to_dict("records"), core.warm().process.pid


def _child(root, instrument, output):
    try:
        output.send(_read(root, instrument))
    finally:
        core.close()
        output.close()


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires process fork semantics")
def test_parent_and_child_continue_querying_after_fork(data_root):
    day, instrument = "2005-01-04", "000100.SZ"
    schema = market_schema(days=[day], symbols=[instrument])
    store = Store(Config(data_root).ensure().root)
    store.register(schema)
    Publisher(store).publish(f"{schema.id}/1d", market_frame(days=[day], symbols=[instrument]))
    rows, parent_pid = _read(data_root, instrument)
    ctx = multiprocessing.get_context("fork")
    reader, writer = ctx.Pipe(duplex=False)
    child = ctx.Process(target=_child, args=(data_root, instrument, writer))
    child.start()
    writer.close()
    try:
        assert reader.poll(30), "Forked query did not return"
        child_rows, child_pid = reader.recv()
        assert child_rows == rows and child_pid != parent_pid
        child.join(15)
        assert child.exitcode == 0
        assert _read(data_root, instrument) == (rows, parent_pid)
    finally:
        reader.close()
        if child.is_alive():
            child.terminate()
            child.join(5)
