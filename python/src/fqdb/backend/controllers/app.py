"""Wire a worker, its HTTP controllers and the packaged frontend into one app."""

import re
import threading

from fastapi import FastAPI
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.staticfiles import StaticFiles
from starlette.datastructures import Headers

from ...frontend import STATIC_DIR
from ..dashboard import Dashboard
from ..services.lifetime import Lifetime
from . import actions, console, gateway
from .access import GatewayAccess
from .native import WorkerPorts


class WorkbenchCompression(GZipMiddleware):
    """Compress the first-page text assets and summaries, leaving event streams untouched."""

    async def __call__(self, scope, receive, send):
        path = scope.get("path", "")
        if path in ("/", "/api/console/summary", "/api/console/overview_status") or (
            path.startswith("/static/") and path.endswith((".css", ".js", ".svg"))
        ):
            headers = Headers(scope=scope)
            # Older supported middleware compresses ranges and treats gzip;q=0 as acceptance.
            refused = re.search(
                r"(?:^|,)\s*gzip\s*;\s*q\s*=\s*0(?:\.0*)?\s*(?:,|$)",
                headers.get("accept-encoding", ""), re.IGNORECASE,
            )
            if "range" not in headers and not refused:
                return await super().__call__(scope, receive, send)
        await self.app(scope, receive, send)


def create_app(owner, token, *, require_gateway_session=False, background_overview=False):
    app = FastAPI(title="FreeQuantDB", docs_url=None, redoc_url=None, openapi_url=None)
    if not hasattr(owner, "lifetime"):
        owner.lifetime = Lifetime(owner)
    if not hasattr(owner, "lifecycle_requests"):
        owner.lifecycle_requests = 0
    if not hasattr(owner, "lifecycle_lock"):
        owner.lifecycle_lock = threading.RLock()
        owner.lifecycle_stopping = False
    access = GatewayAccess(owner, token, require_gateway_session)
    dashboard = Dashboard(owner, background_overview=background_overview)
    app.state.overview = dashboard.overview
    if dashboard.overview is not None:
        owner.overview = dashboard.overview
    app.add_middleware(WorkbenchCompression, minimum_size=1024, compresslevel=3)
    app.middleware("http")(access.check_request)
    gateway.register(app, owner, access)
    ports = WorkerPorts(owner, dashboard, require_gateway_session)
    console.register(app, ports)
    actions.register(app, ports)
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
    return app
