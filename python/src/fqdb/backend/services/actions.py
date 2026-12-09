"""Register each service operation with its lock and worker-start policy."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from fqdb.easytier import windows_profiles as client_profiles
from fqdb.easytier.profile import (
    gateway_network, gateway_networks, gateway_profile, load_native_host, save_gateway_network, save_gateway_profile,
)
from fqdb.easytier.public import refresh_public_config
from fqdb.util import FQDBError
from .sdk_download import sdk_download

if TYPE_CHECKING:
    from .core import Owner


@dataclass(frozen=True)
class Action:
    run: Callable[[Owner, dict], Any]
    locked: bool = False
    worker: bool | Callable[[dict], bool] = False
    local_only: bool = False


def _set_public_easytier(owner, args):
    if type(args.get("enabled")) is not bool or args.keys() - {"enabled", "profile_id"}:
        raise FQDBError("请选择是否加入 EasyTier 组网。")
    if "profile_id" in args:
        if not isinstance(args["profile_id"], str):
            raise FQDBError("请选择 EasyTier 组网配置。")
        return owner.public_easytier.set_enabled(args["enabled"], args["profile_id"])
    return owner.public_easytier.set_enabled(args["enabled"])


def _client_profile_config(owner):
    if not owner.public_easytier.supported:
        raise FQDBError("此组网配置用于 Windows 下载端。")
    return owner.config


def _client_profile_id(args):
    if args.keys() != {"id"} or not isinstance(args["id"], str):
        raise FQDBError("请选择组网配置。")
    return args["id"]


def _list_client_profiles(owner, args):
    if args:
        raise FQDBError("读取组网配置列表无需提交参数。")
    return {"profiles": client_profiles.list_profiles(_client_profile_config(owner))}


def _get_client_profile(owner, args):
    return {"profile": client_profiles.get_profile(_client_profile_config(owner), _client_profile_id(args))}


def _save_client_profile(owner, args):
    return {"profile": client_profiles.save_profile(_client_profile_config(owner), args)}


def _remove_client_profile(owner, args):
    config = _client_profile_config(owner)
    profile_id = _client_profile_id(args)
    client = owner.public_easytier
    state = client.status()
    if profile_id != "public" and state["profile_id"] == profile_id:
        if state["enabled"]:
            raise FQDBError("请切换或退出当前组网后再删除配置。")
        client_profiles.get_profile(config, profile_id)
        client.set_enabled(False, "public")
    client_profiles.remove_profile(config, profile_id)
    return {"profiles": client_profiles.list_profiles(config)}


def _host_status(owner, args):
    if not args:
        return {"hosts": owner.easytier_hosts.status()}
    return {"host": owner.easytier_hosts.status(_client_profile_id(args))}


def _save_host_profile(owner, args):
    if isinstance(args.get("id"), str):
        state = owner.easytier_hosts.status(args["id"])["state"]
        if state in {"starting", "online", "stopping"}:
            raise FQDBError("请先停止组网，再修改此网络的配置。")
    return save_gateway_network(owner.config, args)


def _start_host(owner, args):
    identity = _client_profile_id(args)
    result = owner.easytier_hosts.start(identity)
    owner.seeding.start_auto()
    return {"host": result}


def _host_invite(owner, args):
    identity = _client_profile_id(args)
    profile = load_native_host(owner.config, identity)
    status = owner.easytier_hosts.status(identity)
    return {
        "name": gateway_network(owner.config, args)["name"],
        **{key: profile[key] for key in ("network_name", "bootstrap", "ipv4_subnet", "auth_mode")},
        "node": {"ip": status["virtual_ip"], "port": status["port"]} if status.get("port") else None,
    }


def _host_shared_auth(owner, args):
    profile = load_native_host(owner.config, _client_profile_id(args))
    if profile["auth_mode"] != "shared_password":
        raise FQDBError("请为成员发放独立入网凭据。")
    return {"auth": {key: profile[key] for key in ("network_name", "network_secret")}}


def _issue_host_credential(owner, args):
    if args.keys() != {"id", "ttl", "reusable"}:
        raise FQDBError("请填写组网、凭据有效期和使用方式。")
    identity = _client_profile_id({"id": args["id"]})
    ttl = args["ttl"]
    if type(ttl) is not int or not 60 <= ttl <= 604800 or type(args["reusable"]) is not bool:
        raise FQDBError("凭据有效期应在 1 分钟至 7 天之间。")
    network_name = load_native_host(owner.config, identity)["network_name"]
    issued = owner.easytier_hosts.issue_credential(identity, ttl, args["reusable"])
    return {
        "credential": {key: issued[key] for key in ("id", "expires_at", "reusable") if key in issued},
        "auth": {"network_name": network_name, "credential": issued["credential"]},
    }


def _revoke_host_credential(owner, args):
    if args.keys() != {"id", "credential_id"}:
        raise FQDBError("请选择要撤销的凭据。")
    identity = _client_profile_id({"id": args["id"]})
    if not owner.easytier_hosts.revoke_credential(identity, args["credential_id"]):
        raise FQDBError("此入网凭据已撤销或不存在。")
    return {"revoked": True}


ACTIONS = {
    "background_activate": Action(lambda owner, args: owner.activate_background(**args), worker=True),
    "register": Action(lambda owner, args: owner.register(args), locked=True),
    "plan": Action(lambda owner, args: owner.catalogs.plan(args)),
    "sync": Action(lambda owner, args: owner.catalogs.plan(args, download=True), worker=True),
    "sdk_download": Action(sdk_download, worker=True),
    "update": Action(lambda owner, args: owner.catalogs.refresh(args)),
    "download_package": Action(lambda owner, args: owner.catalogs.download_package(**args), worker=True),
    "source": Action(lambda owner, args: owner.catalogs.add(args["source"])),
    "source_remove": Action(lambda owner, args: owner.catalogs.remove(args["source"]), locked=True),
    "catalog_source_save": Action(lambda owner, args: owner.catalogs.save_source(**args), locked=True),
    "catalog_source_test": Action(lambda owner, args: owner.catalogs.test_source(**args)),
    "source_list": Action(lambda owner, args: owner.upstream.source_list(), locked=True),
    "source_configure": Action(lambda owner, args: owner.upstream.configure(args), locked=True),
    "source_fetch": Action(
        lambda owner, args: owner.upstream.fetch_action(args),
        worker=lambda args: bool(args.get("background")) and not args.get("dry_run", True),
    ),
    "catalog_scan": Action(lambda owner, args: owner.catalogs.scan(**args)),
    "catalog_refresh": Action(lambda owner, args: owner.catalogs.refresh(args)),
    "catalog_check": Action(lambda owner, args: owner.catalogs.check_package(**args)),
    "catalog_verify_hash": Action(lambda owner, args: owner.catalogs.verify_hash(**args)),
    "catalog_import": Action(lambda owner, args: owner.catalogs.import_local(**args)),
    "catalog_describe": Action(lambda owner, args: owner.describe_package(args)),
    "catalog_migrate": Action(lambda owner, args: owner.catalogs.migrate(**args)),
    "catalog_export": Action(lambda owner, args: owner.catalogs.export(**args)),
    "check": Action(lambda owner, args: owner.checks.check(**args)),
    "repair": Action(
        lambda owner, args: owner.checks.repair(**args),
        locked=True,
        worker=lambda args: not args.get("dry_run", True),
    ),
    "publish": Action(lambda owner, args: owner.publish(args)),
    "aggregate": Action(lambda owner, args: owner.aggregate(args)),
    "provider_start": Action(lambda owner, args: owner.seeding.start(args), worker=True),
    "provider_stop": Action(lambda owner, args: owner.seeding.stop(args), locked=True),
    "task": Action(
        lambda owner, args: owner.transfers.control(args["id"], args["operation"]),
        locked=True,
        worker=lambda args: args.get("operation") in {"resume", "retry"},
    ),
    "task_history_remove": Action(lambda owner, args: owner.store.remove_task_history(**args), locked=True),
    "task_history_clear": Action(lambda owner, args: owner.store.clear_task_history(**args), locked=True),
    "local_delete_preview": Action(lambda owner, args: owner.local_data.preview(**args), local_only=True),
    "local_delete": Action(lambda owner, args: owner.local_data.delete(**args), local_only=True),
    "easytier_profile_get": Action(lambda owner, args: gateway_profile(owner.config, args), locked=True, local_only=True),
    "easytier_profile_save": Action(
        lambda owner, args: save_gateway_profile(owner.config, args), locked=True, local_only=True,
    ),
    "easytier_network_list": Action(
        lambda owner, args: gateway_networks(owner.config, args), locked=True, local_only=True,
    ),
    "easytier_network_get": Action(lambda owner, args: gateway_network(owner.config, args), locked=True, local_only=True),
    "easytier_network_save": Action(_save_host_profile, locked=True, local_only=True),
    "easytier_host_status": Action(_host_status, local_only=True),
    "easytier_host_start": Action(_start_host, locked=True, local_only=True),
    "easytier_host_stop": Action(
        lambda owner, args: {"host": owner.easytier_hosts.stop(_client_profile_id(args))}, locked=True, local_only=True,
    ),
    "easytier_host_invite": Action(_host_invite, locked=True, local_only=True),
    "easytier_host_shared_auth": Action(_host_shared_auth, locked=True, local_only=True),
    "easytier_host_credential_list": Action(
        lambda owner, args: {"credentials": owner.easytier_hosts.list_credentials(_client_profile_id(args))}, local_only=True,
    ),
    "easytier_host_credential_issue": Action(_issue_host_credential, local_only=True),
    "easytier_host_credential_revoke": Action(_revoke_host_credential, local_only=True),
    "easytier_public_refresh": Action(lambda owner, args: refresh_public_config(owner.config, args), local_only=True),
    "easytier_public_status": Action(lambda owner, args: owner.public_easytier.status(), local_only=True),
    "easytier_public_set": Action(_set_public_easytier, locked=True, local_only=True),
    "easytier_client_profiles": Action(_list_client_profiles, locked=True, local_only=True),
    "easytier_client_profile_get": Action(_get_client_profile, locked=True, local_only=True),
    "easytier_client_profile_save": Action(_save_client_profile, locked=True, local_only=True),
    "easytier_client_profile_remove": Action(_remove_client_profile, locked=True, local_only=True),
    "settings": Action(lambda owner, args: owner.peers.settings(args), locked=True),
    "subscribe": Action(lambda owner, args: owner.subscriptions.subscribe(args), locked=True),
    "unsubscribe": Action(lambda owner, args: owner.subscriptions.unsubscribe(args["id"]), locked=True),
    "job_submit": Action(lambda owner, args: owner.submit_job(**args), locked=True, worker=True),
    "transfer_states": Action(lambda owner, args: owner.transfers.states(args["ids"]), locked=True),
    "job_status": Action(lambda owner, args: owner.jobs.get(args["id"]), locked=True),
    "job_cancel": Action(lambda owner, args: owner.cancel_job(args["id"]), locked=True),
    "jobs": Action(lambda owner, args: {"jobs": owner.jobs.list()}, locked=True),
    "peers_add": Action(lambda owner, args: owner.peers.add(**args), locked=True),
    "peers_remove": Action(lambda owner, args: owner.peers.remove(**args), locked=True),
    "peers_enable": Action(lambda owner, args: owner.peers.enable(**args), locked=True),
    "peers_list": Action(lambda owner, args: {"nodes": owner.peers.nodes()}, locked=True),
    "priority_set": Action(lambda owner, args: owner.peers.set_priority(**args), locked=True),
    "priority_remove": Action(lambda owner, args: owner.peers.remove_priority(**args), locked=True),
    "priority_enable": Action(lambda owner, args: owner.peers.enable_priority(**args), locked=True),
    "priority_list": Action(lambda owner, args: owner.peers.priority_status(), locked=True),
}


def is_local_only(name):
    action = ACTIONS.get(name)
    return action is not None and action.local_only


def dispatch(owner, name, args):
    action = ACTIONS.get(name)
    if action is None:
        raise FQDBError(f"Unknown action: {name}")
    if action.locked:
        with owner.lock:
            return action.run(owner, args)
    return action.run(owner, args)


def starts_worker(name, args):
    if name == "gateway_open":
        return True
    action = ACTIONS.get(name)
    if action is None:
        return False
    return action.worker(args) if callable(action.worker) else action.worker
