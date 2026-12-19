import subprocess
import sys
import time

from fqdb.service.client import Client
from fqdb.backend.spring import _command
from gateway_helpers import wait_for
from test_contracts import setup_store


def test_second_service_rejected_and_provider_restores_explicit_upload_preference(data_root):
    setup_store(data_root)
    c = Client(data_root)
    c.config.update(auto_seed=False)
    ep, session = c.open_gateway()
    assert session["active"]
    try:
        result = subprocess.run(
            [*_command(), "service", "run", "--data-dir", str(data_root)],
            capture_output=True,
            text=True,
            timeout=20,
        )
        assert result.returncode != 0 and "Timed out waiting for the data root lock" in result.stderr
        assert c.endpoint()["pid"] == ep["pid"]
        script = "import fqdb; import sys; fqdb.init(sys.argv[1]); fqdb.provider.start()"
        subprocess.run([sys.executable, "-c", script, str(data_root)], check=True, timeout=20)
        assert c.get("/api/status")["provider"] is True
        c.call("shutdown")
        end = time.monotonic() + 15
        while c.endpoint() and time.monotonic() < end:
            time.sleep(0.2)
        new = c.ensure()
        assert new["pid"] != ep["pid"]
        assert c.config.read()["auto_seed"] is True
        wait_for(lambda: c.get("/api/status")["provider"])
        assert c.get("/api/status")["provider"] is True
        c.call("provider_stop")
        assert c.get("/api/status")["provider"] is False
    finally:
        if c.endpoint():
            c.call("shutdown")


def test_registration_is_private_and_shutdown_preserves_replacement(data_root):
    import json
    import os
    from filelock import FileLock

    client = Client(data_root)
    record = data_root / ".state/state/service.json"
    endpoint = client.ensure()
    try:
        assert json.loads(record.read_bytes()) == endpoint
        if os.name != "nt":
            assert record.stat().st_mode & 0o777 == 0o600
        replacement = b'{"owner":"synthetic-replacement"}'
        record.write_bytes(replacement)
        Client._post(endpoint, "shutdown", {}, 10)
        wait_for(lambda: client.endpoint() is None)
        with FileLock(record.with_name("service.lock"), timeout=20):
            assert record.read_bytes() == replacement
    finally:
        if client.endpoint():
            client.call("shutdown")
