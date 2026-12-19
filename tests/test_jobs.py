"""Persist state transitions through the Java workbench, including late completion after cancel."""

from fqdb.service.client import Client
from gateway_helpers import loopback_config
from magnet_helpers import paused_mirror
from test_gateway_lifecycle import shutdown, wait_for


def test_cancelled_job_stays_cancelled_after_late_response_and_restart(data_root):
    client = Client(loopback_config(data_root))
    try:
        with paused_mirror(data_root) as (url, entered, release):
            job = client.call("job_submit", {"kind": "catalog_refresh", "args": {"source": url}})
            assert entered.wait(10)
            query = {"id": job["job_id"]}
            assert client.call("job_status", query)["status"] == "running"
            client.call("job_cancel", query)
            assert client.call("job_status", query)["status"] == "cancelled"
            release.set()
        first = client.endpoint()["pid"]
        shutdown(client)
        wait_for(lambda: client.endpoint() is None)
        assert client.ensure()["pid"] != first
        assert client.call("job_status", query)["status"] == "cancelled"
    finally:
        if client.endpoint():
            shutdown(client)
