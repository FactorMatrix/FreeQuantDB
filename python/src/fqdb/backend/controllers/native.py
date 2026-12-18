"""Native worker ports used by the Spring HTTP listener."""

import asyncio
import sys

from ...config import DataRootUnavailable, default_data_root
from ...easytier.seed_admin import SeedAdmin, SeedAdminUnavailable
from ..dashboard import UnknownView
from ..desktop import capabilities, choose_directory, open_directory
from ..services.storage import list_directory, switch_directory
from ..spring import manage


class WorkerPorts:
    def __init__(self, owner, dashboard, container):
        from fqdb.catalog.magnet import default_catalog_source
        from fqdb.catalog.remote import source_root
        from fqdb.schema.assets import symbol_overrides

        self.query_options = {"primary": source_root(default_catalog_source())}
        self.owner = owner
        self.dashboard = dashboard
        self.container = container
        self.seed_admin = SeedAdmin.configured() if container else None
        self._ports = {
            "symbol_overrides": symbol_overrides, "action": self.action,
            "view": self.view, "transfer_context": self.transfer_context,
            "status": owner.status,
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

    def transfer_context(self):
        return self.dashboard.operations.transfer_context() | {"workspace": self.dashboard.datasets.workspace}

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

    def bind(self, listener, config):
        config.update(self.query_options)
        self.owner.lifetime.bind(listener, config)

    def action(self, name, body, bridge=None, exclusive=False):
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
            return owner.release_implicit(exclusive=exclusive)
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
