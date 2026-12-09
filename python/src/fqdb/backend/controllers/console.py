"""Adapt HTTP input and output to the native worker ports."""

from fastapi import Request
from fastapi.responses import JSONResponse, Response


def register(app, ports):
    @app.get("/api/console/{view}")
    def console_view(view: str, request: Request):
        access = request.state.gateway_access
        status, result = ports("view", {"name": view, "params": dict(request.query_params),
                                        "local": access["local"], "seed": access["seed"]})
        return JSONResponse(result, status) if status != 200 else result

    @app.post("/api/console/plan")
    def console_plan(args: dict):
        status, result = ports("plan", args)
        return JSONResponse(result, status) if status != 200 else result

    app.get("/api/reports")(ports.dashboard.operations.reports)
    app.get("/api/logs")(ports.dashboard.operations.logs)

    @app.post("/api/query")
    def query(args: dict):
        status, result = ports("query", args)
        if status != 200:
            return JSONResponse(result, status)
        if args.get("export"):
            return Response(result, media_type="text/csv",
                            headers={"Content-Disposition": 'attachment; filename="data.csv"'})
        return result
