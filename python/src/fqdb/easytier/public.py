"""Bridge public EasyTier configuration to the editable local catalog."""

import sys
import time

from fqdb.catalog.magnet import EASYTIER_PATH, MagnetCatalog, _encode, _request_failed, default_catalog_source
from fqdb.catalog.magnet_manifest import json_object
from fqdb.catalog.remote import source_root
from fqdb.layout import runtime_path
from fqdb.backend.spring import manage
from fqdb.util import FQDBError


def validate_bootstrap(endpoints, *, allow_empty=False):
    return manage("network.bootstrap", {"endpoints": endpoints, "allowEmpty": allow_empty})


def _public_config(payload):
    return manage("network.public_config", {"config": json_object(payload)})


def public_summary(config):
    return manage("network.public_summary", {"config": config})


def read_public_config(directory):
    return manage("network.read_public_config", {"directory": str(directory)})


def _fetch_public_config(source):
    for attempt in range(3):
        try:
            config, _ = MagnetCatalog._read_remote(source, lambda fetch: _public_config(fetch(EASYTIER_PATH)))
            return config
        except FQDBError as error:
            if attempt == 2 or not _request_failed(error):
                raise
            time.sleep(0.5)


def refresh_public_config(config, args):
    with config.pin():
        catalog = MagnetCatalog(config.root)
        directory = runtime_path(config.root, "config").parent
        selected = manage("network.public_refresh_source", {
            "options": args, "platform": sys.platform, "default_source": default_catalog_source(),
            "record": catalog._records().get(EASYTIER_PATH), "directory": str(directory),
        })
        if selected is None:
            result = read_public_config(directory)
        else:
            source = source_root(selected)
            result = _fetch_public_config(source)
            with catalog._locked():
                config.check_available()
                catalog._replace_root_component(EASYTIER_PATH, _encode(result), source=source)
    return {"public_config": public_summary(result)}
