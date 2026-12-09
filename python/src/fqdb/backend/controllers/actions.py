"""HTTP commands for desktop storage, gateway lifecycle and worker actions."""

from fastapi import Request
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from ...easytier.seed_admin import SeedAdminUnavailable, is_seed_admin
from ...util import FQDBError
from ..desktop import choose_directory, open_directory
from ..services.storage import list_directory, switch_directory


def register(app, owner, access, dashboard):
    @app.post("/api/action/storage_{operation}")
    async def storage_action(operation: str, args: dict):
        if access.require_gateway_session or not owner.lifetime.has_gateway():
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
                if not access.seed_management(request):
                    return JSONResponse({"detail": "Not Found"}, 404)
                try:
                    return access.seed_admin.request(action, args)
                except SeedAdminUnavailable as exc:
                    return JSONResponse({"error": str(exc)}, 503)
            if action == "gateway_open":
                return owner.lifetime.open(persistent=args.get("persistent", False))
            if action == "gateway_background_start":
                if access.require_gateway_session:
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
            if action == "overview_refresh" and dashboard.overview is not None:
                if args:
                    raise FQDBError("校验本地数据无需额外参数。")
                return dashboard.overview.status(force=True)
            return owner.dispatch(action, args)
        except Exception as exc:
            return JSONResponse({"error": str(exc), "type": type(exc).__name__}, 400)
