"""Translate workbench views, download plans and local queries to HTTP responses."""

import sys

from fastapi import Request
from fastapi.responses import JSONResponse, Response

from ...config import default_data_root
from ..dashboard import UnknownView
from ..desktop import capabilities


def register(app, owner, dashboard, access):
    @app.get("/api/console/{view}")
    def console_view(view: str, request: Request):
        try:
            result = dashboard.view(view, dict(request.query_params))
            if view == "settings":
                local = access.local_management(request)
                result.update(
                    easytier_can_manage=local,
                    local_data_can_delete=local,
                    easytier_can_manage_seed=access.seed_management(request),
                    easytier_can_join_public=local and owner.public_easytier.status()["supported"],
                    easytier_can_host=local and owner.easytier_hosts.supported,
                    easytier_can_isolate=local and sys.platform == "linux",
                )
            if view == "layout":
                desktop = {} if access.require_gateway_session else capabilities()
                result.update(
                    default_data_dir=str(default_data_root()),
                    storage_can_switch=not access.require_gateway_session,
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

    app.get("/api/reports")(dashboard.operations.reports)
    app.get("/api/logs")(dashboard.operations.logs)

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
