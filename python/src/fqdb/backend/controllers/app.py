"""Optional in-process ASGI transport for hosts embedding the management interface."""

import asyncio
import json
import re
import threading

from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import Headers
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.middleware.gzip import GZipMiddleware
from starlette.responses import FileResponse, JSONResponse, PlainTextResponse, RedirectResponse, Response, StreamingResponse
from starlette.routing import Mount, Route
from starlette.staticfiles import StaticFiles

from ...frontend import STATIC_DIR
from ..dashboard import Dashboard
from ..services.lifetime import Lifetime
from .access import GatewayAccess
from .native import WorkerPorts


class WorkbenchCompression(GZipMiddleware):
    async def __call__(self, scope, receive, send):
        path = scope.get("path", "")
        if path in ("/", "/api/console/summary", "/api/console/overview_status") or (
            path.startswith("/static/") and path.endswith((".css", ".js", ".svg"))
        ):
            headers = Headers(scope=scope)
            refused = re.search(r"(?:^|,)\s*gzip\s*;\s*q\s*=\s*0(?:\.0*)?\s*(?:,|$)",
                                headers.get("accept-encoding", ""), re.IGNORECASE)
            if "range" not in headers and not refused:
                return await super().__call__(scope, receive, send)
        await self.app(scope, receive, send)


def create_app(owner, token, *, require_gateway_session=False, background_overview=False):
    if not hasattr(owner, "lifetime"):
        owner.lifetime = Lifetime(owner)
    if not hasattr(owner, "lifecycle_lock"):
        owner.lifecycle_lock = threading.RLock()
        owner.lifecycle_requests = 0
        owner.lifecycle_stopping = False
    dashboard = Dashboard(owner, background_overview=background_overview)
    if dashboard.overview is not None:
        owner.overview = dashboard.overview
    ports = WorkerPorts(owner, dashboard, require_gateway_session)
    access = GatewayAccess(owner, token, require_gateway_session, ports)

    def index(request):
        session = request.query_params.get("session")
        if require_gateway_session and not access.authenticated(request) and not owner.lifetime.claim_browser_entry(session):
            return PlainTextResponse("请运行 docker compose exec fqdb fqdb gateway --url-only 获取管理链接。", 401)
        status, value = ports("entry", {"id": session, "supplied": session is not None})
        if status == 303:
            return RedirectResponse("/", 303)
        if status != 200:
            return JSONResponse(value, status)
        response = FileResponse(STATIC_DIR / "index.html")
        response.set_cookie(access.gateway_cookie(request), token, httponly=True, samesite="strict")
        return response

    async def gateway_stream(request):
        session = request.path_params["session"]
        link = await run_in_threadpool(owner.lifetime.attach, session)
        if link is None:
            return JSONResponse({"error": "Gateway session has ended"}, 410)

        async def events():
            try:
                while not getattr(owner, "lifecycle_exiting", lambda: False)():
                    state = await run_in_threadpool(owner.lifetime.heartbeat, session, browser=True)
                    yield "data: " + json.dumps(state) + "\n\n"
                    if not state["active"]:
                        break
                    await asyncio.sleep(2)
            finally:
                await run_in_threadpool(owner.lifetime.detach, session, link)

        return StreamingResponse(events(), media_type="text/event-stream")

    async def api(request):
        path = request.url.path
        if request.method == "POST":
            try:
                body = await request.json()
            except (ValueError, UnicodeDecodeError):
                body = None
            if not isinstance(body, dict):
                return JSONResponse({"detail": "Expected a JSON object"}, 422)
            if "action" in request.path_params:
                op, args = "action", {"name": request.path_params["action"], "body": body}
            else:
                op, args = path.rsplit("/", 1)[-1], body
        elif "view" in request.path_params:
            policy = request.state.gateway_access
            op, args = "view", {"name": request.path_params["view"], "params": dict(request.query_params),
                                "local": policy["local"], "seed": policy["seed"]}
        else:
            op, args = path.rsplit("/", 1)[-1], {}
        status, value = await run_in_threadpool(ports, op, args)
        if op == "query" and status == 200 and args.get("export"):
            return Response(value, media_type="text/csv",
                            headers={"Content-Disposition": 'attachment; filename="data.csv"'})
        return JSONResponse(value, status)

    routes = [
        Route("/", index), Route("/api/gateway/{session}", gateway_stream),
        Route("/api/console/{view}", api), Route("/api/action/{action}", api, methods=["POST"]),
        Route("/api/query", api, methods=["POST"]), Route("/api/console/plan", api, methods=["POST"]),
        *(Route("/api/" + name, api) for name in ("health", "status", "reports", "logs")),
        Mount("/static", app=StaticFiles(directory=STATIC_DIR), name="static"),
    ]
    app = Starlette(routes=routes)
    app.state.overview = dashboard.overview
    app.add_middleware(WorkbenchCompression, minimum_size=1024, compresslevel=3)
    app.add_middleware(BaseHTTPMiddleware, dispatch=access.check_request)
    return app
