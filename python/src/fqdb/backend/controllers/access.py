"""Gateway request authentication, locality checks and worker request accounting."""

import secrets

from fastapi import Request
from fastapi.responses import JSONResponse

from ...config import DataRootUnavailable
from ...easytier.seed_admin import SeedAdmin
from starlette.concurrency import run_in_threadpool
from ..spring import manage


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

    def local_management(self, request):
        return request.state.gateway_access["local"]

    def seed_management(self, request):
        return request.state.gateway_access["seed"]

    async def check_request(self, request: Request, call_next):
        owner = self.owner
        path = request.scope["path"]
        root_path = request.scope.get("root_path", "").rstrip("/")
        if root_path and path.startswith(root_path + "/"):
            path = path[len(root_path):]
        facts = {
            "path": path, "host": request.url.hostname, "origin": request.headers.get("origin"),
            "base": str(request.base_url).rstrip("/"), "fetchSite": request.headers.get("sec-fetch-site"),
            "peer": request.client.host if request.client else None,
            "forwarded": any(name in {"forwarded", "via", "x-real-ip"} or name.startswith("x-forwarded-")
                             for name in request.headers),
            "authenticated": self.authenticated(request), "container": self.require_gateway_session,
            "seedPeers": sorted(self.seed_admin.peers) if self.seed_admin else [],
        }
        policy = await run_in_threadpool(manage, "gateway.access", facts)
        if policy["status"] != 200:
            return JSONResponse(policy["body"], policy["status"])
        request.state.gateway_access = policy
        static_asset = not policy["checkRoot"]
        if policy["checkRoot"]:
            try:
                owner.config.check_available()
            except DataRootUnavailable as exc:
                return JSONResponse({"error": str(exc), "type": type(exc).__name__}, 503)
        if policy["needsGateway"]:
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
