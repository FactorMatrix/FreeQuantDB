from __future__ import annotations

from ..layout import runtime_path

from ipaddress import ip_address
import logging
import os
from pathlib import Path
import time

import libtorrent as lt

from fqdb.backend.spring import manage
from .listen import native_listen_interfaces, overlay_listen
from .torrents import (
    MAX_METADATA,
    inspect,
    metadata_torrent,
    parse_magnet,
    torrent_cache_path,
    use_public_trackers_if_missing,
    validate_daily,
    validate_info,
)
from ..util import FQDBError, atomic_bytes

log = logging.getLogger(__name__)
PEX_ENCRYPTION = 1
DHT_BOOTSTRAP_NODES = "dht.libtorrent.org:25401,dht.transmissionbt.com:6881,dht.ftorrent.com:51420"
DHT_LOOKUP_RETRY_SECONDS = 15
DHT_IDLE_SEED_LOOKUP_SECONDS = 45
DHT_SEED_LOOKUP_SPACING = 1
DHT_DOWNLOAD_LOOKUP_SPACING = 2


def discovery_settings(enabled, listen):
    """Map the native listening ports only when this session accepts discoverable peers."""
    hosts = (endpoint.rsplit(":", 1)[0].strip("[]") for endpoint in listen.split(",") if endpoint)
    return manage("bt.discovery", {"enabled": enabled, "non_loopback": enabled and any(
        not ip_address(host).is_loopback for host in hosts
    )})


def _bound_tcp_endpoint(session, host):
    """listen_port() alone also reports a native UDP socket when TCP binding failed."""
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        session.wait_for_alert(250)
        for alert in session.pop_alerts():
            if not isinstance(alert, (lt.listen_succeeded_alert, lt.listen_failed_alert)):
                continue
            if alert.socket_type != lt.socket_type_t.tcp:
                continue
            address, port = alert.endpoint
            if isinstance(alert, lt.listen_failed_alert) or ip_address(address) != ip_address(host):
                raise FQDBError(f"Could not bind the overlay TCP listener to {host}: {alert.message()}")
            if 0 < port <= 65535:
                return address, port
    raise FQDBError(f"No confirmed overlay TCP listener on {host}")


class Engine:
    """One embedded native libtorrent session, owned exclusively by the data-root service."""

    def __init__(self, root, settings, *, overlay_ip=None):
        self.root = root
        self.discovery = settings["discovery"] if overlay_ip is None else False
        listen = (
            native_listen_interfaces(settings["listen"], self.discovery)
            if overlay_ip is None
            else overlay_listen(overlay_ip)
        )
        overlay_settings = {} if overlay_ip is None else {
            "outgoing_interfaces": overlay_ip,
            "dht_bootstrap_nodes": "",
            "enable_incoming_utp": False,
            "enable_outgoing_utp": False,
            "listen_system_port_fallback": False,
            "max_retry_port_bind": 0,
        }
        self.session = lt.session(
            {
                "listen_interfaces": listen,
                **discovery_settings(self.discovery, listen),
                "dht_bootstrap_nodes": DHT_BOOTSTRAP_NODES,
                # libtorrent's built-in BEP 55 extension uses uTP for the direct connection.
                "enable_incoming_utp": True,
                "enable_outgoing_utp": True,
                "allow_multiple_connections_per_ip": True,
                "ignore_limits_on_local_network": False,
                # A peer can disconnect after serving metadata. Keep native
                # reconnects within the explicit peer loop's timeout window.
                "min_reconnect_time": 1,
                "connections_limit": settings["connections_limit"],
                "announce_to_all_tiers": True,
                "upload_rate_limit": settings["upload_limit"],
                "download_rate_limit": settings["download_limit"],
                "max_metadata_size": MAX_METADATA,
                "alert_mask": int(
                    lt.alert.category_t.error_notification
                    | lt.alert.category_t.storage_notification
                    | lt.alert.category_t.status_notification
                    | lt.alert.category_t.dht_notification
                ),
                **overlay_settings,
            }
        )
        # No torrents have been added yet. Consume the startup alerts before any
        # polling thread can take the TCP bind confirmation.
        self.loopback_tcp_port = None
        self._overlay_endpoint = None
        if overlay_ip is not None:
            try:
                self._overlay_endpoint = _bound_tcp_endpoint(self.session, overlay_ip)
            except BaseException:
                self.session = None
                raise
        self.handles = {}
        self.uploads = set()
        self.moves = {}
        self.resume_seeds = set()
        self.saved_at = 0
        self.errors = {}
        self.flush_pending = {}
        self.flush_ready = set()
        self.metadata_pending = set()
        self.metadata_audit = {}
        self.guarded_magnets = set()
        self.restore_redundant_connections = False
        self.dht_seed_last_lookup = {}
        self.dht_seed_demand = set()
        self.dht_next_seed_lookup = 0
        self.dht_seed_check_at = 0
        self.dht_retry_at = {}
        self.dht_next_download_lookup = 0

    @property
    def listener_pid(self):
        return os.getpid()

    @property
    def overlay_endpoint(self):
        if self._overlay_endpoint is None:
            return None
        if (
            self.session is None
            or not self.session.is_listening()
            or self.session.listen_port() != self._overlay_endpoint[1]
        ):
            raise FQDBError("The confirmed overlay TCP listener has changed")
        return self._overlay_endpoint

    def prepare(self, params):
        params.flags &= ~(
            lt.torrent_flags.auto_managed | lt.torrent_flags.paused | lt.torrent_flags.seed_mode
        )
        # A trusted catalog authorizes BT, never an arbitrary HTTP web seed or a
        # peer supplied in a magnet. Explicit configured peers are connected later.
        params.url_seeds = []
        params.http_seeds = []
        params.peers = []
        params.flags |= lt.torrent_flags.override_web_seeds
        discovery_flags = (
            lt.torrent_flags.override_trackers
            | lt.torrent_flags.disable_dht
            | lt.torrent_flags.disable_lsd
            | lt.torrent_flags.disable_pex
        )
        if self.discovery:
            params.flags &= ~discovery_flags
            use_public_trackers_if_missing(params)
        else:
            params.trackers = []
            params.tracker_tiers = []
            params.flags |= discovery_flags
        return params

    def add(self, identity, torrent_path, save_path, recheck=False, upload_only=False, magnet=None):
        if identity in self.handles:
            return self.handles[identity]
        info = inspect(Path(torrent_path).read_bytes(), self.root)
        if str(info.info_hashes().v1) != identity:
            raise FQDBError("Cached metadata does not match the original info-hash")
        resume = runtime_path(self.root, "state") / f"{identity}.fastresume"
        params = lt.add_torrent_params()
        if not recheck and resume.exists():
            try:
                saved = lt.read_resume_data(resume.read_bytes())
                if str(saved.info_hashes.v1) == identity and Path(saved.save_path) == Path(save_path):
                    params = saved
            except Exception:
                log.exception("Ignoring invalid resume metadata: %s", identity)
        params.ti = info
        params.save_path = str(save_path)
        advertised = parse_magnet(magnet) if magnet else None
        if advertised is not None and str(advertised.info_hashes.v1) != identity:
            raise FQDBError("Magnet does not match the verified metadata")
        # Keep private swarms on their declared trackers even when restoring a resume.
        if info.priv() or (advertised is not None and advertised.trackers):
            trackers = {tracker.url: tracker.tier for tracker in info.trackers()}
            if advertised is not None:
                for url, tier in zip(advertised.trackers, advertised.tracker_tiers, strict=True):
                    trackers.setdefault(url, tier)
            params.trackers = list(trackers)
            params.tracker_tiers = list(trackers.values())
        # The trusted metadata names the only file we are allowed to install.
        if hasattr(params, "renamed_files"):
            params.renamed_files = {}
        self.prepare(params)
        params.flags &= ~(lt.torrent_flags.upload_mode | lt.torrent_flags.default_dont_download)
        if upload_only:
            params.flags |= lt.torrent_flags.upload_mode
        params.file_priorities = [4] * info.num_files()
        handle = self.session.add_torrent(params)
        self.handles[identity] = handle
        if upload_only:
            self.uploads.add(identity)
            if self.discovery and not info.priv():
                self.dht_seed_last_lookup[identity] = time.monotonic()
                self.dht_seed_check_at = 0
            if not recheck:
                self.resume_seeds.add(identity)
        if recheck:
            handle.force_recheck()
        return handle

    def add_magnet(self, identity, magnet, save_path):
        params = parse_magnet(magnet)
        if str(params.info_hashes.v1) != identity:
            raise FQDBError("Magnet info-hash does not match trusted manifest")
        if identity in self.handles:
            return self.handles[identity]
        self.prepare(params)
        params.save_path = str(save_path)
        # In libtorrent 2.0 upload_mode permits BEP-9 metadata exchange while
        # blocking piece requests. default_dont_download adds a second gate when
        # metadata is installed. Auto-management is disabled so it cannot lift it.
        params.flags |= lt.torrent_flags.upload_mode | lt.torrent_flags.default_dont_download
        # The incoming peer may be the only usable path through NAT. While no
        # files are selected, libtorrent can classify that connection as redundant.
        if not self.guarded_magnets:
            self.restore_redundant_connections = self.session.get_settings()["close_redundant_connections"]
            if self.restore_redundant_connections:
                self.session.apply_settings({"close_redundant_connections": False})
        self.guarded_magnets.add(identity)
        try:
            handle = self.session.add_torrent(params)
        except Exception:
            self._release_metadata_peer(identity)
            raise
        self.handles[identity] = handle
        self.metadata_pending.add(identity)
        self.metadata_audit[identity] = {"metadata_validated": False, "payload_before_validation": 0}
        return handle

    def accept_metadata(self, identity, entry):
        handle = self.handles[identity]
        status = handle.status()
        if not status.has_metadata:
            return False
        try:
            self._enable_validated_payload(identity, entry, handle, status)
        except Exception:
            self._release_metadata_peer(identity)
            raise
        return True

    def _enable_validated_payload(self, identity, entry, handle, status):
        downloaded = max(status.total_payload_download, status.all_time_download)
        self.metadata_audit[identity]["payload_before_validation"] = downloaded
        torrent_file = handle.torrent_file()
        decision = manage("bt.metadata_guard", {
            "downloaded": downloaded, "private": torrent_file.priv(), "guarded": identity in self.guarded_magnets,
        })
        info = validate_info(torrent_file, entry, self.root)
        # Cache only validated metadata. Raw info bytes keep the original swarm.
        target = torrent_cache_path(self.root, entry)
        trackers = handle.trackers()
        if decision["restrict_trackers"]:
            # BEP 9 first reveals the private bit here. Retire discovery
            # fallbacks and retain just the trusted magnet's own trackers.
            declared = set(parse_magnet(entry.magnet).trackers)
            trackers = [tracker for tracker in trackers if tracker["url"] in declared]
        try:
            atomic_bytes(target, metadata_torrent(info, trackers), immutable=True)
        except FileExistsError:
            # Another local operation may have cached the same info section
            # with different optional outer metadata.
            validate_daily(target.read_bytes(), entry, self.root)
        if decision["keep_connection"]:
            # Keep the established connection. File priorities are asynchronous;
            # keep the redundancy guard until the payload becomes wanted.
            handle.prioritize_files([4] * info.num_files())
            handle.unset_flags(lt.torrent_flags.default_dont_download | lt.torrent_flags.upload_mode)
            self.metadata_pending.discard(identity)
        else:
            # Reopening also removes public lookup fallbacks from private torrents.
            self.remove(identity)
            self.add(identity, target, status.save_path, magnet=entry.magnet)
        self.metadata_audit[identity].update(
            metadata_validated=True,
            metadata_bytes=len(info.info_section()),
            native_size=info.files().file_size(0),
        )

    def _release_metadata_peer(self, identity):
        if identity in self.guarded_magnets:
            self.guarded_magnets.remove(identity)
            if not self.guarded_magnets and self.restore_redundant_connections:
                self.session.apply_settings({"close_redundant_connections": True})
                self.restore_redundant_connections = False

    def remove(self, identity, *, forget_resume=False):
        if forget_resume:
            self.resume_seeds.discard(identity)
        h = self.handles.pop(identity, None)
        if h and h.is_valid():
            if identity in self.resume_seeds and identity not in self.moves:
                h.save_resume_data(lt.torrent_handle.only_if_modified)
            self.session.remove_torrent(h)  # Never request delete_files.
        self.uploads.discard(identity)
        self.resume_seeds.discard(identity)
        self.metadata_pending.discard(identity)
        self.flush_pending.pop(identity, None)
        self.flush_ready.discard(identity)
        self._release_metadata_peer(identity)
        self.dht_seed_last_lookup.pop(identity, None)
        self.dht_seed_check_at = 0
        self.dht_seed_demand.discard(identity)
        self.dht_retry_at.pop(identity, None)
        self._release_staging(identity)

    def statuses(self, identities=None):
        selected = self.handles.keys() if identities is None else identities
        return {
            identity: handle.status()
            for identity in selected
            if (handle := self.handles.get(identity)) is not None and handle.is_valid()
        }

    def completed_size(self, identity, entry, *, handle=None):
        info = validate_info((handle or self.handles[identity]).torrent_file(), entry, self.root)
        return info.files().file_size(0)

    def flushed_for_read(self, identity, handle):
        """Wait for native storage to finish writing before publishing a download."""
        if identity in self.flush_ready:
            return True
        started = self.flush_pending.get(identity)
        if started is None:
            self.flush_pending[identity] = time.monotonic()
            try:
                handle.flush_cache()
            except Exception:
                self.flush_pending.pop(identity, None)
                raise
        elif time.monotonic() - started > 60:
            raise FQDBError("Timed out waiting for completed torrent data to flush")
        return False

    def promote(self, identity, source, final):
        """Keep the live torrent and point it at the installed local snapshot."""
        handle = self.handles[identity]
        # Normal activation installs a hard link to the already verified inode.
        # Other filesystems or an existing snapshot need native piece checking.
        flags = (
            lt.move_flags_t.reset_save_path_unchecked
            if source.samefile(final)
            else lt.move_flags_t.reset_save_path
        )
        stat = source.stat()
        handle.set_flags(lt.torrent_flags.upload_mode)
        handle.move_storage(str(final.parent), flags)
        self.moves[identity] = (source, stat.st_dev, stat.st_ino)
        self.uploads.add(identity)
        self.resume_seeds.add(identity)
        self.flush_ready.discard(identity)
        if self.discovery and not handle.torrent_file().priv():
            self.dht_seed_last_lookup[identity] = time.monotonic() - DHT_IDLE_SEED_LOOKUP_SECONDS
            self.dht_seed_check_at = 0
        self.dht_retry_at.pop(identity, None)

    def _release_staging(self, identity):
        move = self.moves.pop(identity, None)
        if move is None:
            return
        source, device, inode = move
        try:
            stat = source.stat()
            if (stat.st_dev, stat.st_ino) == (device, inode):
                source.unlink()
        except FileNotFoundError:
            pass
        except OSError:
            log.warning("Could not remove completed staging file for %s", identity, exc_info=True)

    def _refresh_seed_lookup(self, now):
        # A seed behind NAT may need to discover and dial a newly online
        # downloader. libtorrent's normal per-torrent DHT interval is 15 minutes.
        if not self.dht_seed_last_lookup or now < max(self.dht_next_seed_lookup, getattr(self, "dht_seed_check_at", 0)):
            return
        decision = manage("bt.seed_lookup", {
            "rows": [{"id": item, "last": stamp, "demand": item in self.dht_seed_demand}
                     for item, stamp in self.dht_seed_last_lookup.items()],
            "now": now, "retry": DHT_LOOKUP_RETRY_SECONDS, "idle": DHT_IDLE_SEED_LOOKUP_SECONDS,
        })
        identity = decision["selected"]
        if identity is None:
            self.dht_seed_check_at = decision["check_at"] or 0
            return
        # Budget across the entire session and select the oldest deadline so a
        # busy catalog or repeated get_peers requests cannot crowd out older seeds.
        self.dht_next_seed_lookup = now + DHT_SEED_LOOKUP_SPACING
        self.dht_seed_check_at = 0
        self.dht_seed_last_lookup[identity] = now
        demanded = identity in self.dht_seed_demand
        self.dht_seed_demand.discard(identity)
        handle = self.handles[identity]
        status = handle.status()
        if status.is_seeding and (demanded or not status.num_peers):
            handle.force_dht_announce()

    def connect(self, peers):
        if not self.discovery and not peers:
            return
        now = time.monotonic()
        if self.discovery:
            self._refresh_seed_lookup(now)
        observations = []
        for identity, handle in self.handles.items():
            if identity in self.uploads or not handle.is_valid():
                continue
            status = handle.status()
            observations.append({
                "id": identity, "seeding": status.is_seeding, "metadata_pending": identity in self.metadata_pending,
                "has_metadata": status.has_metadata, "peers": status.num_peers, "retry_at": self.dht_retry_at.get(identity),
            })
        if not observations:
            return
        decision = manage("bt.download_lookup", {
            "now": now, "retry": DHT_LOOKUP_RETRY_SECONDS, "next": self.dht_next_download_lookup,
            "discovery": self.discovery, "rows": observations,
        })
        self.dht_retry_at.update(decision["retries"])
        for identity in decision["connect"]:
            handle = self.handles[identity]
            for host, port in peers:
                # A configured endpoint supplies no uTP capability hint.
                handle.connect_peer((host, int(port)), 0, PEX_ENCRYPTION)

        # Stagger DHT traversals across downloads, serving the oldest deadline first.
        if identity := decision["announce"]:
            self.handles[identity].force_dht_announce()
            self.dht_retry_at[identity] = now + DHT_LOOKUP_RETRY_SECONDS
            self.dht_next_download_lookup = now + DHT_DOWNLOAD_LOOKUP_SPACING

    def poll(self):
        for alert in self.session.pop_alerts():
            if isinstance(alert, (lt.listen_succeeded_alert, lt.listen_failed_alert)):
                if alert.socket_type == lt.socket_type_t.tcp and alert.endpoint[0] in ("127.0.0.1", "0.0.0.0"):
                    if isinstance(alert, lt.listen_succeeded_alert):
                        self.loopback_tcp_port = alert.endpoint[1]
                    elif alert.endpoint[1] == self.loopback_tcp_port:
                        self.loopback_tcp_port = None
            elif isinstance(alert, lt.dht_bootstrap_alert):
                # Seeds restored before the DHT started can miss the first announcement.
                due = time.monotonic() - DHT_IDLE_SEED_LOOKUP_SECONDS
                self.dht_seed_last_lookup = dict.fromkeys(self.dht_seed_last_lookup, due)
                self.dht_seed_check_at = 0
            elif isinstance(alert, (lt.dht_get_peers_alert, lt.dht_announce_alert)):
                identity = str(alert.info_hash)
                if identity in self.dht_seed_last_lookup:
                    self.dht_seed_demand.add(identity)
                    self.dht_seed_check_at = 0
            elif isinstance(alert, lt.save_resume_data_alert):
                identity = str(alert.params.info_hashes.v1)
                atomic_bytes(
                    runtime_path(self.root, "state") / f"{identity}.fastresume",
                    bytes(lt.write_resume_data_buf(alert.params)),
                )
            elif isinstance(alert, lt.cache_flushed_alert):
                identity = str(alert.handle.info_hashes().v1)
                if identity in self.flush_pending and alert.handle == self.handles.get(identity):
                    self.flush_pending.pop(identity, None)
                    self.flush_ready.add(identity)
            elif isinstance(alert, lt.storage_moved_alert):
                identity = str(alert.handle.info_hashes().v1)
                if identity in self.moves and alert.handle == self.handles.get(identity):
                    self._release_staging(identity)
                    alert.handle.save_resume_data()
            elif isinstance(alert, (lt.torrent_error_alert, lt.file_error_alert, lt.storage_moved_failed_alert)):
                identity = str(alert.handle.info_hashes().v1)
                if alert.handle == self.handles.get(identity):
                    self.errors[identity] = alert.message()
                    log.error("%s", alert.message())
        for identity in self.guarded_magnets - self.metadata_pending:
            status = self.handles[identity].status()
            if status.total_wanted and (status.state == lt.torrent_status.downloading or status.is_seeding):
                self._release_metadata_peer(identity)
        if time.monotonic() - self.saved_at > 5:
            self.save_resume(lt.torrent_handle.only_if_modified)
            self.saved_at = time.monotonic()

    def save_resume(self, flags=0):
        for identity, h in list(self.handles.items()):
            if (identity not in self.uploads or identity in self.resume_seeds) and (
                identity not in self.metadata_pending and identity not in self.moves and h.is_valid()
            ):
                h.save_resume_data(flags)

    def close(self):
        self.save_resume()
        deadline = time.monotonic() + 1
        while time.monotonic() < deadline:
            self.poll()
            time.sleep(0.05)
        self.session.pause()
        for identity in tuple(self.guarded_magnets):
            self._release_metadata_peer(identity)
        self.handles.clear()
        self.session = None
