"""Export isolated synthetic publisher catalogs for consumer integration tests."""

from contextlib import contextmanager
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread

from fqdb.backend.spring import manage, wait_native_job
from fqdb.catalog.magnet import default_catalog_source
from fqdb.catalog.remote import source_root
from fqdb.publish.catalog import export_public_catalog
from fqdb.backend.repositories.metadata import Store


def mirror(root):
    root = Path(root)
    output = root.with_name(root.name + "-synthetic-catalog")
    export_public_catalog(Store(root), output)
    return output


@contextmanager
def paused_mirror(directory):
    """Hold a real index response so tests can retire or cancel an in-flight Java refresh."""
    started, release = Event(), Event()

    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, directory=str(directory), **kwargs)

        def do_GET(self):
            started.set()
            if release.wait(20):
                return super().do_GET()
            self.send_error(503)

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/index.json", started, release
        finally:
            release.set()
            server.shutdown()
            thread.join()

def range_plan(store, dataset, frequency, start=None, end=None):
    """Inspect Java's pre-enrollment plan without creating tasks."""
    plan = wait_native_job("query.range_local", {
        "root": str(store.root), "dataset": dataset, "frequency": frequency,
        "start_date": start, "end_date": end, "primary": source_root(default_catalog_source()),
    })
    plan.pop("ready")
    return plan


def plan_status(plan):
    return manage("sdk.plan_policy", {"plan": plan, "partial": False, "auto": True})["status"]
