import sys

import pytest

from fqdb.backend import spring


def test_slow_dispatched_operation_keeps_native_session_and_consumes_late_reply(monkeypatch):
    # The child counts dispatches and replies to the delayed request before the next one.
    program = """
import json,sys,time
counter=0
for line in sys.stdin.buffer:
    identity, payload=line.split(b'\\t',1)
    counter+=1
    if json.loads(payload).get('operation')=='slow':
        time.sleep(.4)
    sys.stdout.buffer.write(identity+b'\\t'+json.dumps({'result':counter}).encode()+b'\\n')
    sys.stdout.buffer.flush()
"""
    monkeypatch.setattr(spring, "_command", lambda: [sys.executable,"-u","-c",program])
    core = spring.CoreProcess()
    try:
        body = {"kind":"management","args":{}}
        assert core.call(body | {"operation":"get"}) == 1
        worker = core._channel.process
        monkeypatch.setattr(spring, "_RESPONSE_TIMEOUT", .04)
        with pytest.raises(spring.CoreUnavailable,match="超时"):
            core.call(body | {"operation":"slow"})
        assert not core._channel.pending and worker.poll() is None
        monkeypatch.setattr(spring, "_RESPONSE_TIMEOUT", 2)
        assert core.call(body | {"operation":"get"}) == 3
        assert core._channel.process is worker
    finally:
        core.close()


def test_disconnected_native_writes_are_not_submitted_twice(monkeypatch):
    calls = []

    class Interrupted:
        def request(self, body, **kwargs):
            calls.append(body["operation"])
            raise OSError("channel disconnected")

    process = spring.CoreProcess()
    monkeypatch.setattr(process, "warm", Interrupted)
    with pytest.raises(spring.CoreUnavailable):
        process.call({"operation": "storage.inventory_write"}, wait_for_native=True)
    assert calls == ["storage.inventory_write"]
    with pytest.raises(spring.CoreUnavailable):
        process.call({"operation": "worker.endpoint"})
    assert calls[1:] == ["worker.endpoint", "worker.endpoint"]


def test_native_timeout_respects_long_jobs_and_rejects_nonfinite_values(monkeypatch):
    monkeypatch.setenv("FQDB_NATIVE_TIMEOUT", "10")
    assert spring._native_timeout({}) == 10
    assert spring._native_timeout({"args": {"timeout": 300}}) == 330
    for value in ("nan", "inf", "0", "-1"):
        monkeypatch.setenv("FQDB_NATIVE_TIMEOUT", value)
        with pytest.raises(ValueError):
            spring._native_timeout({})
