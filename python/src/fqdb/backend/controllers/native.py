"""Native worker ports used by the Spring HTTP listener."""

import asyncio
import sys

from ...config import DataRootUnavailable, default_data_root
from ...easytier.seed_admin import SeedAdmin, SeedAdminUnavailable
from ..dashboard import UnknownView
from ..desktop import capabilities, choose_directory, open_directory
from ..query_rules import page_bounds
from ..services.storage import list_directory, switch_directory
from ..spring import manage


class WorkerPorts:
    def __init__(self, owner, dashboard, container):
        self.owner = owner
        self.dashboard = dashboard
        self.container = container
        self.seed_admin = SeedAdmin.configured() if container else None
        self._ports = {
            "enter": self.enter, "leave": self.leave, "entry": self.entry, "action": self.action,
            "view": self.view, "query": self.query, "plan": dashboard.operations.plan,
            "health": lambda: {"data_dir": str(owner.config.root), "status": "running", "container": container},
            "status": owner.status, "reports": dashboard.operations.reports, "logs": dashboard.operations.logs,
            "lease.attach": lambda id: owner.lifetime.attach(id),
            "lease.detach": lambda id, connection: owner.lifetime.detach(id, connection),
            "lease.claim": lambda id: owner.lifetime.claim_browser_entry(id),
            "lease.heartbeat": lambda id: owner.lifetime.heartbeat(id, browser=True),
        }

    def __call__(self, operation, args):
        try:
            value = self._ports[operation](**args)
            return 200, value
        except NativeResponse as response:
            return response.status, response.body
        except UnknownView as exc:
            return 404, {"error": str(exc)}
        except DataRootUnavailable as exc:
            return 503, {"error": str(exc), "type": type(exc).__name__}
        except SeedAdminUnavailable as exc:
            return 503, {"error": str(exc)}
        except Exception as exc:
            return 400, {"error": str(exc), "type": type(exc).__name__}

    def enter(self, root, gateway):
        owner = self.owner
        if root:
            owner.config.check_available()
        if gateway and not owner.lifetime.has_gateway():
            raise NativeResponse(403, {"error": "管理界面未开启，请运行 fqdb gateway"})
        with owner.lifecycle_lock:
            if owner.lifecycle_stopping:
                raise NativeResponse(503, {"error": "worker_stopping", "retryable": True})
            owner.lifecycle_requests += 1

    def leave(self):
        with self.owner.lifecycle_lock:
            self.owner.lifecycle_requests -= 1

    def entry(self, id, supplied):
        if self.owner.lifetime.browser_entry(id, supplied) == "redirect":
            raise NativeResponse(303, None)
        if self.dashboard.overview is not None:
            self.dashboard.overview.status()

    def view(self, name, params, local=False, seed=False):
        value = self.dashboard.view(name, params)
        if name == "settings":
            value.update(manage("gateway.capabilities", {
                "local": local, "seed": seed, "container": self.container, "platform": sys.platform,
                "public": self.owner.public_easytier.status()["supported"], "hosts": self.owner.easytier_hosts.supported,
            }))
        if name == "layout":
            desktop = {} if self.container else capabilities()
            value.update(default_data_dir=str(default_data_root()), storage_can_switch=not self.container,
                         desktop_choose=desktop.get("choose", False), desktop_open=desktop.get("open", False))
        return value

    def query(self, **args):
        export = args.pop("export", False)
        limit, offset = page_bounds(args.pop("limit", 100), args.pop("offset", 0))
        return self.dashboard.datasets.query(args, limit=limit, offset=offset, export=export)

    def action(self, name, body, bridge=None):
        owner = self.owner
        args = body
        if bridge is None:
            bridge = manage("gateway.action", {"name": name, "body": args, "container": self.container,
                                                "overview": self.dashboard.overview is not None})
        if bridge == "storage":
            operation = name.removeprefix("storage_")
            plan = manage("gateway.storage", {"operation": operation, "fields": sorted(args),
                                              "container": self.container, "gateway": owner.lifetime.has_gateway()})
            if plan == "forbidden":
                raise NativeResponse(403, {"error": "文件夹操作需要本机工作台。"})
            if operation == "choose":
                path = asyncio.run(choose_directory(owner.config.root))
                return {"path": str(path) if path else None}
            if operation == "open":
                asyncio.run(open_directory(owner.config.root))
                return {"opened": True}
            if operation == "list":
                return list_directory(owner.config.root, args["path"])
            return switch_directory(owner, args["path"])
        if bridge == "seed":
            if self.seed_admin is None:
                raise NativeResponse(404, {"detail": "Not Found"})
            return self.seed_admin.request(name, args)
        if bridge == "shutdown":
            owner.shutdown()
            return {"status": "stopping"}
        if bridge == "gateway_open":
            return owner.lifetime.open(persistent=args.get("persistent", False))
        if bridge == "gateway_background_start":
            return owner.lifetime.set_background(True, persistent=args.get("persistent", False))
        if bridge == "gateway_background_stop":
            return owner.lifetime.set_background(False)
        if bridge == "background_release":
            return owner.release_implicit()
        if bridge == "gateway_heartbeat":
            return owner.lifetime.heartbeat(args["session_id"], bool(args.get("browser", False)))
        if bridge == "gateway_close":
            return owner.lifetime.close(args["session_id"], args.get("grace", 0))
        if bridge == "overview_refresh":
            return self.dashboard.overview.status(force=True)
        return owner.dispatch(name, args)


class NativeResponse(Exception):
    def __init__(self, status, body):
        self.status = status
        self.body = body
