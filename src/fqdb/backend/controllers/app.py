"""Wire a worker, its HTTP controllers and the packaged frontend into one app."""

import threading

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from ...frontend import STATIC_DIR
from ..dashboard import Dashboard
from ..services.lifetime import Lifetime
from . import actions, console, gateway
from .access import GatewayAccess


def create_app(owner, token, *, require_gateway_session=False):
    app = FastAPI(title="FreeQuantDB", docs_url=None, redoc_url=None, openapi_url=None)
    if not hasattr(owner, "lifetime"):
        owner.lifetime = Lifetime(owner)
    if not hasattr(owner, "lifecycle_requests"):
        owner.lifecycle_requests = 0
    if not hasattr(owner, "lifecycle_lock"):
        owner.lifecycle_lock = threading.RLock()
        owner.lifecycle_stopping = False
    access = GatewayAccess(owner, token, require_gateway_session)
    app.middleware("http")(access.check_request)
    gateway.register(app, owner, access)
    console.register(app, owner, Dashboard(owner), access)
    actions.register(app, owner, access)
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
    return app
