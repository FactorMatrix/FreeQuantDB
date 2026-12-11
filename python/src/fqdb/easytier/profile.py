"""Bridge the CLI and workbench to the managed EasyTier profile service."""

from ipaddress import IPv4Interface, IPv4Network
from pathlib import Path
import sys

from fqdb.backend.spring import wait_native_job
from fqdb.layout import runtime_path
from .host_storage import host_directory_path, secure_host_directory


def load_profile(path):
    profile = wait_native_job("easytier.isolated_load", {"path": str(Path(path).absolute())})["value"]
    for key in ("credentials", "instance_dir", "peer_file", "catalog"):
        if key in profile:
            profile[key] = Path(profile[key])
    interface = (IPv4Network(profile["public_config"]["ipv4_subnet"]) if profile.get("public_network")
                 else IPv4Interface(profile["virtual_ip"]))
    return profile, interface


def _managed(config, action, args):
    with config.pin():
        request = {
            "directory": str(runtime_path(config.root, "config").parent), "input": args,
            "platform": sys.platform, "interpreter": sys.executable,
        }
        if sys.platform == "win32":
            request["hosts"] = str(host_directory_path(config, "legacy").parent)
        value = wait_native_job("easytier." + action, request)["value"]
        config.check_available()
        return value


def gateway_profile(config, args=None):
    return _managed(config, "managed_get", {} if args is None else args)


def save_gateway_profile(config, args):
    return _managed(config, "managed_save", args)


def gateway_networks(config, args):
    return _managed(config, "network_list", args)


def gateway_network(config, args):
    return _managed(config, "network_get", args)


def save_gateway_network(config, args):
    return _managed(config, "network_save", args)


def native_host_directory(config, network_id):
    return secure_host_directory(config, network_id)


def load_native_host(config, network_id):
    result = _managed(config, "host_load", {"id": network_id})
    result["instance_dir"] = Path(result["instance_dir"])
    return result
