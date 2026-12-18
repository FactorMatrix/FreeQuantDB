"""Backend services core - compatibility shim."""

from __future__ import annotations

from pathlib import Path
from typing import Any


class Owner:
    """Owner class - compatibility shim for Java backend integration.

    This is a minimal stub that delegates to Java backend via spring.manage.
    The actual implementation is now in Java backend.
    """

    def __init__(self, config, overlay_ip=None):
        self.config = config
        self.overlay_ip = overlay_ip
        self._engine = None

    @property
    def engine(self):
        if self._engine is None:
            from fqdb.backend.spring import manage
            self._engine = self._get_engine()
        return self._engine

    def _get_engine(self):
        """Get engine from Java backend."""
        # This will be implemented by the Java backend
        raise NotImplementedError("Owner.engine is now managed by Java backend")

    @property
    def running(self):
        return False

    @property
    def peers(self):
        raise NotImplementedError("Owner.peers is now managed by Java backend")

    @property
    def catalogs(self):
        raise NotImplementedError("Owner.catalogs is now managed by Java backend")

    @property
    def seeding(self):
        raise NotImplementedError("Owner.seeding is now managed by Java backend")

    @property
    def config(self):
        return self._config

    def start(self):
        raise NotImplementedError("Owner.start() is now managed by Java backend")

    def close(self):
        pass

    def dispatch(self, action: str, args: dict) -> dict:
        """Dispatch action to Java backend."""
        from fqdb.backend.spring import manage
        return manage(action, args)

    def close(self):
        pass
