"""Bridge public EasyTier configuration to the editable local catalog."""

import sys

from fqdb.catalog.magnet import EASYTIER_PATH, MagnetCatalog, default_catalog_source
from fqdb.catalog.magnet_manifest import json_object
from fqdb.catalog.remote import source_root
from fqdb.layout import runtime_path
from fqdb.backend.spring import manage, wait_native_job


def _public_config(payload):
    return manage("network.public_config", {"config": json_object(payload)})


def public_summary(config):
    return manage("network.public_summary", {"config": config})


def read_public_config(directory):
    return manage("network.read_public_config", {"directory": str(directory)})


def _fetch_public_config(source):
    return wait_native_job("network.fetch_public_config", MagnetCatalog._mirror_transport(source))["value"]


def refresh_public_config(config, args):
    with config.pin():
        catalog = MagnetCatalog(config.root)
        directory = runtime_path(config.root, "config").parent
        selected = manage("network.public_refresh_source", {
            "options": args, "platform": sys.platform, "default_source": default_catalog_source(),
            "record": catalog.component_record(EASYTIER_PATH), "directory": str(directory),
        })
        if selected is None:
            result = read_public_config(directory)
        else:
            source = source_root(selected)
            result = _fetch_public_config(source)
            config.check_available()
            installed = wait_native_job("network.store_public_config", {
                "root": str(config.root), "source": source, "config": result,
            })
            return {"public_config": installed["public_config"]}
    return {"public_config": public_summary(result)}
