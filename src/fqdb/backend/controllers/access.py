"""Gateway request authentication, locality checks and worker request accounting."""

import secrets

from fastapi import Request
from fastapi.responses import JSONResponse

from ...config import DataRootUnavailable
from ...easytier.seed_admin import SeedAdmin, is_seed_admin
from ..services.actions import is_local_only


class GatewayAccess:
    def __init__(self, owner, token, require_gateway_session):
        self.owner = owner
        self.token = token
        self.require_gateway_session = require_gateway_session
        self.seed_admin = SeedAdmin.configured() if require_gateway_session else None

    @staticmethod
    def gateway_cookie(request):
        # Cookies do not otherwise distinguish loopback ports of two owners.
        return f"fqdb_{request.url.port or 80}"

    def authenticated(self, request):
        supplied = request.headers.get("authorization", "").removeprefix("Bearer ") or request.cookies.get(
            self.gateway_cookie(request), ""
        )
        return secrets.compare_digest(supplied.encode(), self.token.encode())

    @staticmethod
    def direct_peer(request):
        if request.client is not None and not any(
            name in {"forwarded", "via", "x-real-ip"} or name.startswith("x-forwarded-")
            for name in request.headers
        ):
            return request.client.host
        return None

    def local_management(self, request):
        return (
            not self.require_gateway_session
            and self.direct_peer(request) in {"127.0.0.1", "::1"}
        )

    def seed_management(self, request):
        return self.seed_admin is not None and self.seed_admin.allows(self.direct_peer(request))

    async def check_request(self, request: Request, call_next):
        owner = self.owner
        path = request.scope["path"]
        root_path = request.scope.get("root_path", "").rstrip("/")
        if root_path and path.startswith(root_path + "/"):
            path = path[len(root_path):]
        if path.startswith("/api/action/"):
            action = path.removeprefix("/api/action/").rstrip("/")
            if (is_local_only(action) and not self.local_management(request)) or (
                is_seed_admin(action) and not self.seed_management(request)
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
        if path.startswith("/api/") and not self.authenticated(request):
            return JSONResponse({"error": "Service token required"}, 401)
        static_asset = path.startswith("/static/")
        if not static_asset:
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
        response.headers["Cache-Control"] = (
            "private, no-cache" if static_asset and response.status_code in (200, 206, 304) else "no-store"
        )
        if static_asset and path.endswith((".css", ".js", ".svg")):
            response.headers.setdefault("Vary", "Accept-Encoding")
        response.headers["Referrer-Policy"] = "no-referrer"
        return response
