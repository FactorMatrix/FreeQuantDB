from __future__ import annotations

import asyncio
import json
from pathlib import Path
import secrets
import sys
import threading

from fastapi import FastAPI, Request
from fastapi.responses import (
    FileResponse,
    JSONResponse,
    PlainTextResponse,
    RedirectResponse,
    Response,
    StreamingResponse,
)
from fastapi.staticfiles import StaticFiles
from starlette.concurrency import run_in_threadpool

from ..config import DataRootUnavailable, default_data_root
from ..layout import runtime_path
from ..service.actions import is_local_only
from ..service.lifetime import Lifetime
from ..util import FQDBError
from .dashboard import Dashboard, UnknownView
from .desktop import capabilities, choose_directory, open_directory
from .easytier_admin import SeedAdmin, SeedAdminUnavailable, is_seed_admin
from .storage import list_directory, switch_directory

STATIC = Path(__file__).parent / "static"


def create_app(owner, token, *, require_gateway_session=False):
    app = FastAPI(title="FreeQuantDB", docs_url=None, redoc_url=None, openapi_url=None)
    if not hasattr(owner, "lifetime"):
        owner.lifetime = Lifetime(owner)
    if not hasattr(owner, "lifecycle_requests"):
        owner.lifecycle_requests = 0
    if not hasattr(owner, "lifecycle_lock"):
        owner.lifecycle_lock = threading.RLock()
        owner.lifecycle_stopping = False
    dashboard = Dashboard(owner)
    seed_admin = SeedAdmin.configured() if require_gateway_session else None

    def gateway_cookie(request):
        # Cookies do not otherwise distinguish loopback ports of two owners.
        return f"fqdb_{request.url.port or 80}"

    def authenticated(request):
        supplied = request.headers.get("authorization", "").removeprefix("Bearer ") or request.cookies.get(
            gateway_cookie(request), ""
        )
        return secrets.compare_digest(supplied.encode(), token.encode())

    def direct_peer(request):
        if request.client is not None and not any(
            name in {"forwarded", "via", "x-real-ip"} or name.startswith("x-forwarded-")
            for name in request.headers
        ):
            return request.client.host
        return None

    def local_management(request):
        return (
            not require_gateway_session
            and direct_peer(request) in {"127.0.0.1", "::1"}
        )

    def seed_management(request):
        return seed_admin is not None and seed_admin.allows(direct_peer(request))

    @app.middleware("http")
    async def local_access(request: Request, call_next):
        path = request.scope["path"]
        root_path = request.scope.get("root_path", "").rstrip("/")
        if root_path and path.startswith(root_path + "/"):
            path = path[len(root_path):]
        if path.startswith("/api/action/"):
            action = path.removeprefix("/api/action/").rstrip("/")
            if (is_local_only(action) and not local_management(request)) or (
                is_seed_admin(action) and not seed_management(request)
            ):
                return JSONResponse({"detail": "Not Found"}, 404)
        host = request.url.hostname
        if host not in ("127.0.0.1", "localhost"):
            return JSONResponse({"error": "Local host required"}, 403)
        origin = request.headers.get("origin")
        if origin and origin != str(request.base_url).rstrip("/"):
            return JSONResponse({"error": "Cross-origin control is disabled"}, 403)
        if request.headers.get("sec-fetch-site") == "cross-site":
            return JSONResponse({"error": "Cross-site access is disabled"}, 403)
        if path.startswith("/api/") and not authenticated(request):
            return JSONResponse({"error": "Service token required"}, 401)
        try:
            owner.config.check_available()
        except DataRootUnavailable as exc:
            return JSONResponse({"error": str(exc), "type": type(exc).__name__}, 503)
        if path == "/" or path.startswith(
            ("/static/", "/api/console/", "/api/query")
        ):
            if not owner.lifetime.has_gateway():
                return JSONResponse({"error": "管理界面未开启，请运行 fqdb gateway"}, 403)
        with owner.lifecycle_lock:
            if owner.lifecycle_stopping:
                return JSONResponse({"error": "worker_stopping", "retryable": True}, 503)
            owner.lifecycle_requests += 1
        try:
            response = await call_next(request)
        finally:
            with owner.lifecycle_lock:
                owner.lifecycle_requests -= 1
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; style-src 'self'; script-src 'self'; frame-ancestors 'none'"
        )
        response.headers["Cache-Control"] = "no-store"
        response.headers["Referrer-Policy"] = "no-referrer"
        return response

    @app.get("/")
    def index(request: Request):
        session_id = request.query_params.get("session")
        if require_gateway_session and not authenticated(request):
            if not owner.lifetime.claim_browser_entry(session_id):
                return PlainTextResponse(
                    "请运行 docker compose exec fqdb fqdb gateway --url-only 获取管理链接。", 401
                )
        if (
            owner.lifetime.background
            and session_id is not None
            and not owner.lifetime.has_session(session_id)
        ):
            return RedirectResponse("/", status_code=303)
        response = FileResponse(STATIC / "index.html")
        response.set_cookie(gateway_cookie(request), token, httponly=True, samesite="strict")
        return response

    @app.get("/api/health")
    def health():
        return {
            "data_dir": str(owner.config.root),
            "status": "running",
            "container": require_gateway_session,
        }

    @app.get("/api/status")
    def status():
        return owner.status()

    @app.get("/api/gateway/{session_id}")
    async def gateway_connection(session_id: str):
        connection_id = owner.lifetime.attach(session_id)
        if connection_id is None:
            return JSONResponse({"error": "Gateway session has ended"}, 410)

        async def events():
            try:
                while not getattr(owner, "lifecycle_exiting", lambda: False)():
                    session = owner.lifetime.heartbeat(session_id, browser=True)
                    yield "data: " + json.dumps(session) + "\n\n"
                    if not session["active"]:
                        break
                    await asyncio.sleep(2)
            finally:
                owner.lifetime.detach(session_id, connection_id)

        return StreamingResponse(events(), media_type="text/event-stream")

    @app.get("/api/console/{view}")
    def console_view(view: str, request: Request):
        try:
            result = dashboard.view(view, dict(request.query_params))
            if view == "settings":
                result["easytier_can_manage"] = local_management(request)
                result["local_data_can_delete"] = result["easytier_can_manage"]
                result["easytier_can_manage_seed"] = seed_management(request)
                result["easytier_can_join_public"] = (
                    result["easytier_can_manage"] and owner.public_easytier.status()["supported"]
                )
                result["easytier_can_host"] = result["easytier_can_manage"] and owner.easytier_hosts.supported
                result["easytier_can_isolate"] = result["easytier_can_manage"] and sys.platform == "linux"
            if view == "layout":
                desktop = {} if require_gateway_session else capabilities()
                result.update(
                    default_data_dir=str(default_data_root()),
                    storage_can_switch=not require_gateway_session,
                    desktop_choose=desktop.get("choose", False),
                    desktop_open=desktop.get("open", False),
                )
            return result
        except UnknownView as exc:
            return JSONResponse({"error": str(exc)}, 404)
        except (ValueError, TypeError, OSError) as exc:
            return JSONResponse({"error": str(exc), "type": type(exc).__name__}, 400)

    @app.post("/api/console/plan")
    def console_plan(args: dict):
        try:
            return dashboard.operations.plan(**args)
        except (ValueError, TypeError, OSError) as exc:
            return JSONResponse({"error": str(exc), "type": type(exc).__name__}, 400)

    @app.get("/api/reports")
    def reports():
        return owner.store.reports()

    @app.get("/api/logs")
    def logs():
        path = runtime_path(owner.config.root, "logs") / "service.log"
        if not path.exists():
            return {"text": "Foreground service: logs are written to its terminal"}
        with path.open("rb") as f:
            f.seek(max(0, path.stat().st_size - 32000))
            return {"text": f.read().decode(errors="replace")}

    @app.post("/api/action/storage_{operation}")
    async def storage_action(operation: str, args: dict):
        if require_gateway_session or not owner.lifetime.has_gateway():
            return JSONResponse({"error": "文件夹操作需要本机工作台。"}, 403)
        root = owner.config.root
        try:
            if operation in ("choose", "open") and not args:
                if operation == "choose":
                    path = await choose_directory(root)
                    return {"path": str(path) if path else None}
                await open_directory(root)
                return {"opened": True}
            if operation == "list" and args.keys() == {"path"}:
                return await run_in_threadpool(list_directory, root, args["path"])
            if operation == "switch" and args.keys() == {"path"}:
                return await run_in_threadpool(switch_directory, owner, args["path"])
            raise FQDBError("文件夹操作或参数无效。")
        except (OSError, ValueError, RuntimeError) as exc:
            return JSONResponse({"error": str(exc)}, 400)

    @app.post("/api/action/{action}")
    def action(action: str, args: dict, request: Request):
        if action == "shutdown":
            owner.shutdown()
            return {"status": "stopping"}
        try:
            if is_seed_admin(action):
                if not seed_management(request):
                    return JSONResponse({"detail": "Not Found"}, 404)
                try:
                    return seed_admin.request(action, args)
                except SeedAdminUnavailable as exc:
                    return JSONResponse({"error": str(exc)}, 503)
            if action == "gateway_open":
                return owner.lifetime.open(persistent=args.get("persistent", False))
            if action == "gateway_background_start":
                if require_gateway_session:
                    raise ValueError("A container gateway uses its own startup and access settings")
                return owner.lifetime.set_background(True, persistent=args.get("persistent", False))
            if action == "gateway_background_stop":
                return owner.lifetime.set_background(False)
            if action == "background_release":
                return owner.release_implicit()
            if action == "gateway_heartbeat":
                return owner.lifetime.heartbeat(args["session_id"], bool(args.get("browser", False)))
            if action == "gateway_close":
                return owner.lifetime.close(args["session_id"], args.get("grace", 0))
            return owner.dispatch(action, args)
        except Exception as exc:
            return JSONResponse({"error": str(exc), "type": type(exc).__name__}, 400)

    @app.post("/api/query")
    def query(args: dict):
        try:
            export = args.pop("export", False)
            limit = min(max(int(args.pop("limit", 100)), 1), 1000)
            offset = max(int(args.pop("offset", 0)), 0)
            result = dashboard.datasets.query(args, limit=limit, offset=offset, export=export)
            if export:
                return Response(
                    result,
                    media_type="text/csv",
                    headers={"Content-Disposition": 'attachment; filename="data.csv"'},
                )
            return result
        except Exception as exc:
            return JSONResponse({"error": str(exc), "type": type(exc).__name__}, 400)

    app.mount("/static", StaticFiles(directory=STATIC), name="static")
    return app
