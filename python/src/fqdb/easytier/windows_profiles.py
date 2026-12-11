"""Connection profile SDK bridges. The backend owns the registry and credentials."""

from fqdb.backend.spring import wait_native_job
from fqdb.layout import runtime_path
from .host_storage import host_directory_path


def _registry(config, operation, **arguments):
    with config.pin():
        result = wait_native_job("easytier.profile_" + operation, arguments | {
            "directory": str(runtime_path(config.root, "config").parent),
            "connections": str(host_directory_path(config, "legacy", kind="connections").parent),
        })
        config.check_available()
        return result["value"]


def list_profiles(config):
    return _registry(config, "list")


def get_profile(config, identity):
    if identity == "public":
        return wait_native_job("easytier.profile_get", {"id": identity})["value"]
    return _registry(config, "get", id=identity)


def save_profile(config, args):
    return _registry(config, "save", **{k: v for k, v in args.items() if k == "id"},
                     profile={k: v for k, v in args.items() if k != "id"})


def remove_profile(config, identity):
    return _registry(config, "remove", id=identity)


def load_profile(config, identity):
    runtime = _registry(config, "load", id=identity)
    if "peer_endpoint" in runtime:
        runtime["peer_endpoint"] = tuple(runtime["peer_endpoint"])
    return runtime
