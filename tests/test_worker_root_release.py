"""Protect independent work when a caller replaces its implicit data root."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread

from fqdb.service.client import Client
from test_contracts import setup_store
from test_gateway_autosync import share_ready
from test_gateway_lifecycle import shutdown, wait_for


def test_detached_worker_keeps_its_catalog_job_and_seeding_session(data_root):
    store, _, _ = setup_store(data_root)
    client = Client(data_root)
    received, complete = Event(), Event()

    class CatalogHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            received.set()
            complete.wait(15)
            self.send_error(503)

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), CatalogHandler) as server:
        server_thread = Thread(target=server.serve_forever, daemon=True)
        server_thread.start()
        try:
            endpoint = client.activate()
            identity = store.entries()[0].info_hash
            wait_for(lambda: share_ready(client, identity))
            mirror = f"http://127.0.0.1:{server.server_port}/index.json"
            job = client.call("job_submit", {"kind": "catalog_refresh", "args": {"source": mirror}})
            assert received.wait(5)
            assert client.release_implicit() == {"status": "kept"}
            assert client.call("job_status", {"id": job["job_id"]})["status"] == "running"
            assert client.endpoint()["pid"] == endpoint["pid"]
            assert share_ready(client, identity)

            complete.set()
            wait_for(lambda: client.call("job_status", {"id": job["job_id"]})["status"] == "failed")
            assert client.endpoint() == endpoint
            assert client.call("job_status", {"id": job["job_id"]})["status"] == "failed"
        finally:
            complete.set()
            if client.endpoint() is not None:
                shutdown(client)
            server.shutdown()
            server_thread.join()
