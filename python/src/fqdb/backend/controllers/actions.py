"""ASGI adapter for callers embedding the workbench in an existing application."""

from fastapi.responses import JSONResponse


def register(app, ports):
    @app.post("/api/action/{name}")
    def action(name: str, args: dict):
        status, value = ports("action", {"name": name, "body": args})
        return JSONResponse(value, status) if status != 200 else value
