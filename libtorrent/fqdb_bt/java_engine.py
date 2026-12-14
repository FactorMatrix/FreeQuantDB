"""Transport adapter for the Spring-owned native BT session."""

from pathlib import Path
from types import SimpleNamespace

from fqdb.backend.spring import manage


def _status(row):
    return SimpleNamespace(**row)


def _peer(endpoint):
    return {"host": endpoint[0], "port": int(endpoint[1])}


class _Handle:
    def __init__(self, engine, identity):
        self.engine = engine
        self.identity = identity

    def is_valid(self):
        return self.engine.handles.get(self.identity) is self

    def status(self):
        cached = self.engine._downloads.get(self.identity)
        return cached if cached is not None else _status(self.engine._call("status", identity=self.identity))

    def connect_peer(self, endpoint):
        self.engine._call("connect_peer", identity=self.identity, peer=_peer(endpoint))


class _Session:
    def __init__(self, engine):
        self.engine = engine

    def listen_port(self):
        listener = self.engine._listener
        return listener["listen_port"] or self.engine._refresh_listener()["listen_port"]

    def is_listening(self):
        return self.engine._listener["listening"] or self.engine._refresh_listener()["listening"]

    def get_settings(self):
        return self.engine._call("settings")

    def apply_settings(self, values):
        self.engine._call("apply", settings=values, discovery=self.engine.discovery)
        if "listen_interfaces" in values:
            self.engine._refresh_listener()

    def add_dht_node(self, endpoint):
        self.engine._call("add_dht_node", peer=_peer(endpoint))


class _Priority:
    def __init__(self, engine):
        self.engine = engine

    def status(self):
        return self.engine._call("priority_view")

    def apply(self, rules):
        return self.engine._call("priority_set", priority_rules=list(rules))


class JavaEngine:
    def __init__(self, root, settings, *, overlay_ip=None, bootstrap=None, native_settings=None):
        options = {
            "root": str(Path(root).absolute()), "listen": settings["listen"],
            "overlay": overlay_ip, "discovery": settings["discovery"],
            "upload_limit": settings["upload_limit"], "download_limit": settings["download_limit"],
            "connections_limit": settings["connections_limit"],
            "priority_rules": settings.get("priority_rules", []),
        }
        if bootstrap is not None:
            options["bootstrap"] = bootstrap
        if "network_profile" in settings:
            options["network_profile"] = settings["network_profile"]
        if "hot_set_size" in settings:
            options["hot_set_size"] = settings["hot_set_size"]
        if "legacy_rotation" in settings:
            options["legacy_rotation"] = bool(settings["legacy_rotation"])
        if native_settings is not None:
            options["settings"] = dict(native_settings)
        self._id = manage("bt.session.open", options)
        self.discovery = settings["discovery"] if overlay_ip is None else False
        self.session = _Session(self)
        self.priority = _Priority(self)
        self.handles = {}
        self.uploads = set()
        self.moves = set()
        self.metadata_pending = set()
        self.metadata_audit = {}
        self.errors = {}
        self._downloads = {}
        self._listener = self._call("listener")

    def _call(self, operation, **arguments):
        return manage("bt.session." + operation, {"session": self._id, **arguments})

    def _refresh_listener(self):
        self._listener = self._call("listener")
        return self._listener

    @property
    def listener_pid(self):
        return self._listener["pid"]

    @property
    def loopback_tcp_port(self):
        return self._listener["loopback_tcp_port"]

    @loopback_tcp_port.setter
    def loopback_tcp_port(self, port):
        self._listener["loopback_tcp_port"] = port

    @property
    def overlay_endpoint(self):
        value = self._refresh_listener().get("overlay_endpoint")
        return tuple(value) if value else None

    def poll(self, *, include_downloads=True, collected=False):
        state = self._call("poll", include_downloads=include_downloads, collected=collected)
        self._downloads = {identity: _status(row) for identity, row in state.pop("downloads").items()}
        self.errors.update(state.pop("errors"))
        self.moves.difference_update(state.pop("moved"))
        self._listener = state

    def statuses(self, identities=None):
        ids = list(identities) if identities is not None else None
        return {identity: _status(row) for identity, row in self._call("statuses", identities=ids).items()}

    def _handle(self, identity):
        handle = self.handles.get(identity)
        if handle is None:
            handle = self.handles[identity] = _Handle(self, identity)
        return handle

    def add(self, identity, torrent_path, save_path, recheck=False, upload_only=False, magnet=None):
        self._call("add", identity=identity, torrent=str(Path(torrent_path).absolute()),
                   save=str(Path(save_path).absolute()), recheck=recheck, upload=upload_only, magnet=magnet)
        if upload_only and identity not in self.handles:
            self.uploads.add(identity)
        return self._handle(identity)

    def started(self, identity, *, metadata):
        self._forget(identity)
        if metadata:
            self.metadata_pending.add(identity)
            self.metadata_audit[identity] = {"metadata_validated": False, "payload_before_validation": 0}
        self._handle(identity)

    def add_magnet(self, identity, magnet, save_path):
        self._call("add_magnet", identity=identity, magnet=magnet, save=str(Path(save_path).absolute()))
        if identity not in self.handles:
            self.metadata_pending.add(identity)
            self.metadata_audit[identity] = {"metadata_validated": False, "payload_before_validation": 0}
        return self._handle(identity)

    def accept_metadata(self, identity, entry):
        result = self._call("accept_metadata", identity=identity, name=Path(entry.file).name,
                            size=entry.size, magnet=entry.magnet)
        if result["accepted"]:
            self.metadata_pending.discard(identity)
            self.metadata_audit[identity] = result["audit"]
            self._downloads.pop(identity, None)
        return result["accepted"]

    def completed_size(self, identity, entry, *, handle=None):
        return self._call("validate_completed", identity=identity, name=Path(entry.file).name,
                          size=entry.size, magnet=entry.magnet)

    def flushed_for_read(self, identity, handle):
        return self._call("flush", identity=identity)

    def promote(self, identity, source, final):
        self._call("promote", identity=identity, source=str(Path(source).absolute()),
                   destination=str(Path(final).absolute()))
        self.promoted(identity)

    def promoted(self, identity):
        self.moves.add(identity)
        self.uploads.add(identity)
        self._downloads.pop(identity, None)

    def remove(self, identity, *, forget_resume=False):
        self._call("remove", identity=identity, forget_resume=forget_resume)
        self._forget(identity)

    def _forget(self, identity):
        self.handles.pop(identity, None)
        self.uploads.discard(identity)
        self.moves.discard(identity)
        self.metadata_pending.discard(identity)
        self.metadata_audit.pop(identity, None)
        self._downloads.pop(identity, None)
        self.errors.pop(identity, None)

    def reconcile_seeds(self, store, snapshot, verifying, blocked, authorized, automatic):
        result = manage("seeding.reconcile_inventory", {
            "session": self._id, "path": str(store.path), "root": str(store.root), "snapshot": snapshot,
            "authorized": list(authorized),
            "verifying": list(verifying), "blocked": list(blocked), "automatic": automatic,
        })
        for identity in result["removed"]:
            self._forget(identity)
        for identity in result["added"]:
            self.uploads.add(identity)
            self._handle(identity)
        return result

    def connect(self, peers):
        self._call("connect", peers=[_peer(endpoint) for endpoint in peers])

    def save_resume(self):
        self._call("save_resume", modified=False)

    def close(self):
        if self.session is None:
            return
        try:
            self._call("close")
        finally:
            self.session = None
            self.handles.clear()
