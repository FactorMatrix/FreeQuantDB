"""Browser entry, gateway session events and worker diagnostics."""

import asyncio
import json

from fastapi import Request
from fastapi.responses import (
    FileResponse,
    JSONResponse,
    PlainTextResponse,
    RedirectResponse,
    StreamingResponse,
)

from ...frontend import STATIC_DIR


def register(app, owner, access):
    @app.get("/")
    def index(request: Request):
        session_id = request.query_params.get("session")
        if access.require_gateway_session and not access.authenticated(request):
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
        if app.state.overview is not None:
            app.state.overview.status()
        response = FileResponse(STATIC_DIR / "index.html")
        response.set_cookie(access.gateway_cookie(request), access.token, httponly=True, samesite="strict")
        return response

    @app.get("/api/health")
    def health():
        return {
            "data_dir": str(owner.config.root),
            "status": "running",
            "container": access.require_gateway_session,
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
