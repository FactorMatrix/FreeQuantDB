"""Gateway request authentication, locality checks and worker request accounting."""

import secrets

from starlette.requests import Request
from starlette.responses import JSONResponse

from starlette.concurrency import run_in_threadpool
from ..spring import manage


class GatewayAccess:
    def __init__(self, owner, token, require_gateway_session, ports):
        self.ports = ports
        self.token = token
        self.require_gateway_session = require_gateway_session
        self.seed_admin = ports.seed_admin

    @staticmethod
    def gateway_cookie(request):
        # Cookies do not otherwise distinguish loopback ports of two owners.
        return f"fqdb_{request.url.port or 80}"

    def authenticated(self, request):
        supplied = request.headers.get("authorization", "").removeprefix("Bearer ") or request.cookies.get(
            self.gateway_cookie(request), ""
        )
        return secrets.compare_digest(supplied.encode(), self.token.encode())

    async def check_request(self, request: Request, call_next):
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
        status, value = await run_in_threadpool(self.ports, "enter", {
            "root": policy["checkRoot"], "gateway": policy["needsGateway"],
        })
        if status != 200:
            return JSONResponse(value, status)
        try:
            response = await call_next(request)
        finally:
            self.ports.leave()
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
