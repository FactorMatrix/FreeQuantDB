"""Python paths and file-descriptor pins for the Spring data-root service."""

from contextlib import contextmanager
import os
from pathlib import Path

from .backend.resources import declaration
from .backend.spring import manage, wait_native_job
from .layout import runtime_path
from .root_safety import DataRootUnavailable
from .util import FQDBError

_current_root: Path | None = None
DEFAULT_UPLOAD_LIMIT = declaration("root-settings.json")["upload_limit"]


def user_config_path() -> Path:
    if explicit := os.environ.get("FQDB_USER_CONFIG"):
        return Path(explicit).expanduser().resolve()
    if os.name == "nt":
        return Path(os.environ.get("LOCALAPPDATA", Path.home() / "AppData/Local")) / "FQDB/config.json"
    return Path(os.environ.get("XDG_CONFIG_HOME", Path.home() / ".config")) / "fqdb/config.json"


def default_data_root() -> Path:
    return Path.home() / ".fqdb"


def _call(operation, args, *, wait=False):
    try:
        return (wait_native_job if wait else manage)("root." + operation, args)
    except FQDBError as exc:
        message = str(exc)
        marker = "Data directory unavailable: "
        if marker in message:
            raise DataRootUnavailable(message[message.index(marker):]) from None
        raise


def _selection(root):
    def expand(path):
        return os.path.expanduser(os.fspath(path)) if path is not None else None

    return {"registry": str(user_config_path()), "cwd": os.getcwd(), "default": str(default_data_root()),
            "explicit": expand(root), "process": expand(_current_root), "environment": expand(os.getenv("FQDB_DATA_DIR"))}


def saved_root() -> Path | None:
    saved = _call("saved", {"registry": str(user_config_path())}).get("root")
    return Path(saved) if saved else None


def resolve_root(root=None) -> Path:
    return Path(_call("resolve", _selection(root))["root"])


def select_root(root, persist=True) -> Path:
    global _current_root
    if persist:
        config = Config(root).ensure()
        config.remember(select=True)
        _current_root = config.root
    else:
        _current_root = resolve_root(root)
    return _current_root


class Config:
    def __init__(self, root=None, *, _startup=None):
        self._state = _call("open", _selection(root) | {"selection": _startup})
        self._startup = self._state.pop("selection", ())
        self.root = Path(self._state["root"])
        self.path = runtime_path(self.root, "config")

    def _select_process(self):
        global _current_root
        _current_root = self.root

    @property
    def layout(self):
        return self._state["layout"]

    def check_available(self):
        state = self._state
        checked = _call("check", {"state": state})
        if not state.get("snapshot") and self._state is state:
            self._state = checked

    @contextmanager
    def pin(self):
        self.check_available()
        descriptor = None
        try:
            if hasattr(os, "O_DIRECTORY"):
                try:
                    descriptor = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
                    stamp = os.fstat(descriptor)
                except OSError as exc:
                    raise DataRootUnavailable(self.root, str(exc)) from exc
                expected = self._state.get("snapshot")
                if expected and [str(stamp.st_dev), str(stamp.st_ino)] != expected[0]:
                    raise DataRootUnavailable(self.root, "the data directory changed while opening it")
            yield self
        finally:
            if descriptor is not None:
                os.close(descriptor)

    def ensure(self):
        self._state = _call("ensure", {"state": self._state}, wait=True)
        return self

    def remember(self, *, select=False):
        self._state = _call("remember", {"state": self._state, "registry": str(user_config_path()), "select": select}, wait=True)

    def read(self):
        return _call("read", {"state": self._state})["settings"]

    def change_peers(self, kind, action, item, *, reconnect=False):
        return _call("peers", {"state": self._state, "kind": kind, "action": action, "item": item, "reconnect": reconnect}, wait=True)

    def update(self, **values):
        return _call("write", {"state": self._state, "updates": values}, wait=True)["settings"]
