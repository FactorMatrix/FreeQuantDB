"""Optional independent libtorrent peers and metadata checks for tests only."""

import base64

import libtorrent as lt

from fqdb.backend.spring import manage
from fqdb.bt.torrents import check_metadata


def info_hash(info):
    return str(info.info_hashes().v1)


def validate_daily(payload, entry, root):
    check_metadata(payload, entry, root)
    return lt.torrent_info(payload)


def metadata_torrent(info, trackers=()):
    result = manage("torrent.wrap_metadata", {
        "info": base64.b64encode(bytes(info.info_section())).decode("ascii"),
        "trackers": list(trackers),
    })
    return base64.b64decode(result["metadata"])


def parse_magnet(uri):
    return lt.parse_magnet_uri(manage("torrent.parse_magnet", {"uri": uri})["normalized"])


LOCAL_DHT_OPTIONS = {
    "enable_lsd": False, "enable_upnp": False, "enable_natpmp": False,
    "dht_restrict_routing_ips": False, "dht_restrict_search_ips": False, "dht_block_ratelimit": 1000,
}
LOCAL_TRACKER = "http://127.0.0.1:1/announce"


def isolated_dht_engine(config, router, listen, discovery=True, **settings):
    from fqdb.bt.java_engine import JavaEngine

    startup = LOCAL_DHT_OPTIONS | settings
    router_endpoint = f"127.0.0.1:{router.listen_port()}"
    dht_enabled = startup.get("enable_dht", discovery)
    engine = JavaEngine(
        config.root,
        config.read() | {"listen": listen, "discovery": discovery},
        bootstrap="" if dht_enabled else router_endpoint,
        native_settings=startup,
    )
    if dht_enabled:
        engine.session.add_dht_node(("127.0.0.1", router.listen_port()))
    return engine
