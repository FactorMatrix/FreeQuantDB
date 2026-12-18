"""Exercise the real unprivileged JVM and libtorrent listener over a local supervisor pipe."""

import json
import os
import selectors
import subprocess
import sys
import time

import pytest

from fqdb.backend.spring import _command


@pytest.mark.skipif(sys.platform != "linux", reason="The isolated worker runs inside a Linux network namespace")
def test_worker_waits_for_authorization_and_applies_complete_peer_batches(empty_data_root):
    directory = empty_data_root / "instance"
    options = {"instance_dir": str(directory), "virtual_ip": "127.0.0.1", "public": True}
    with subprocess.Popen([*_command(), "overlay-worker", json.dumps(options)],
                          env=os.environ | {"FQDB_AUTOSTART": "0"}, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, text=True) as child:
        try:
            with selectors.DefaultSelector() as output:
                output.register(child.stdout, selectors.EVENT_READ)
                assert output.select(40), "no listener announcement"
                line = child.stdout.readline()
                assert line, child.stderr.read()
                ready = json.loads(line)
            assert ready["ip"] == "127.0.0.1" and 0 < ready["port"] < 65536 and ready["listener_pid"] == child.pid
            config = directory / "data-root/.state/config.json"
            assert json.loads(config.read_text())["peer_nodes"] == []
            for command, ip in [({"ip": "127.0.0.2", "port": 46201}, "127.0.0.2"),
                                ({"remove": [["127.0.0.2", 46201]], "add": [["127.0.0.3", 46202]]}, "127.0.0.3")]:
                print(json.dumps(command), file=child.stdin, flush=True)
                deadline = time.monotonic() + 25
                while time.monotonic() < deadline and child.poll() is None:
                    if [row["ip"] for row in json.loads(config.read_text())["peer_nodes"]] == [ip]:
                        break
                    time.sleep(.05)
                else:
                    pytest.fail(child.stderr.read() if child.poll() is not None else "worker did not apply peer authorization")
            child.stdin.close()
            assert child.wait(timeout=25) == 0, child.stderr.read()
        finally:
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=20)
