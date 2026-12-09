"""Materialize the overview outside the HTTP request path."""

from datetime import datetime, timezone
import json
import logging
from threading import Lock, Thread
from time import monotonic
from uuid import uuid4

from fqdb.util import atomic_json
from ..spring import CoreUnavailable

log = logging.getLogger(__name__)

_VERSION = 1
_REFRESH_SECONDS = 300
_RETRY_SECONDS = 15


class OverviewSnapshot:
    def __init__(self, path, build, check_available, *, on_invalidate=None):
        self.on_invalidate = on_invalidate
        self.path = path
        self._dirty_path = path.with_suffix(".dirty")
        self._dirty = self._dirty_path.exists()
        self.build = build
        self.check_available = check_available
        self._lock = Lock()
        self._saved = self._read()
        self._thread = None
        self._closed = False
        self._requested = self._running = self._completed = 0
        self._next_refresh = 0
        self._error = None

    def _read(self):
        try:
            saved = json.loads(self.path.read_text(encoding="utf-8"))
            if (
                saved["version"] == _VERSION
                and isinstance(saved["generation"], str)
                and isinstance(saved["updated_at"], str)
                and isinstance(saved["summary"]["datasets"], list)
                and isinstance(saved["summary"]["totals"], dict)
            ):
                return saved
        except (OSError, ValueError, KeyError, TypeError):
            pass
        return {}

    def calendar_versions(self):
        if self._dirty or not self._saved:
            return {}, 0
        try:
            age = (datetime.now(timezone.utc) - datetime.fromisoformat(self._saved["updated_at"])).total_seconds()
            versions = self._saved.get("calendar_versions", {})
            if isinstance(versions, dict) and 0 <= age < _REFRESH_SECONDS:
                return versions, _REFRESH_SECONDS - age
        except (TypeError, ValueError):
            pass
        return {}, 0

    def _schedule(self, force):
        # All readers, including a manual refresh, can wait for the same scan.
        if self._closed or self._thread is not None:
            return
        if force or monotonic() >= self._next_refresh:
            self._requested += 1
            self._thread = Thread(target=self._run, name="fqdb-overview", daemon=True)
            self._thread.start()

    def _status(self):
        return {
            "state": "refreshing" if self._thread else "failed" if self._error else "ready",
            "generation": self._saved.get("generation"),
            "request": self._requested,
            "completed": self._completed,
            "updated_at": self._saved.get("updated_at"),
            "error": self._error,
        }

    def status(self, *, force=False):
        with self._lock:
            self._schedule(force)
            return self._status()

    def read(self):
        with self._lock:
            self._schedule(False)
            return self._saved.get("summary"), self._status()

    def invalidate(self):
        if self.on_invalidate:
            self.on_invalidate()
        with self._lock:
            if self._saved.get("calendar_versions") and not self._dirty:
                self._dirty = True
                try:
                    self._dirty_path.touch()
                except OSError:
                    log.warning("Could not mark the calendar checkpoint stale", exc_info=True)
            self._next_refresh = 0
            # A committed change may postdate the scan in progress. All changes
            # published before its successor starts are covered by that successor.
            if not self._closed and self._thread is not None and self._running == self._requested:
                self._requested += 1

    def _run(self):
        while True:
            with self._lock:
                if self._closed:
                    return
                self._running = self._requested
            try:
                self.check_available()
                summary = self.build()
                self.check_available()
                saved = {
                    "version": _VERSION,
                    "generation": uuid4().hex,
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                    "calendar_versions": summary.pop("_calendar_versions", {}),
                    "summary": summary,
                }
                error = None
            except Exception as exc:
                log.warning("Could not refresh the dashboard overview", exc_info=True)
                saved = {}
                error = str(exc) if isinstance(exc, CoreUnavailable) else "读取数据目录失败，请重试校验本地数据。"
            if saved:
                with self._lock:
                    if self._closed:
                        return
                try:
                    atomic_json(self.path, saved)
                except (OSError, TypeError, ValueError):
                    log.warning("Could not save the dashboard overview", exc_info=True)
            with self._lock:
                if self._closed:
                    return
                if saved:
                    self._saved = saved
                self._error = error
                self._completed = self._running
                self._next_refresh = monotonic() + (_RETRY_SECONDS if error else _REFRESH_SECONDS)
                if self._completed == self._requested:
                    if saved and self._dirty:
                        try:
                            self._dirty_path.unlink(missing_ok=True)
                            self._dirty = False
                        except OSError:
                            log.warning("Could not clear the calendar checkpoint marker", exc_info=True)
                    self._thread = None
                    return

    def close(self):
        with self._lock:
            self._closed = True
