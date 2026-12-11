"""Access the Spring host supervisor owned by this worker."""

import sys
from uuid import uuid4

from fqdb.backend.spring import manage, wait_native_job
from .host_storage import host_directory_path


class EasyTierHosts:
    def __init__(self, config, *, supported=True):
        self.config = config
        self.owner = uuid4().hex
        self.supported = supported and sys.platform in ("linux", "win32")
        self._session = None
        self._started = False

    def _args(self, **fields):
        return {"owner": self.owner, "supported": self.supported, **fields}

    def authorize(self, session):
        if session != self._session:
            manage("easytier.host_authorize", self._args(session=session))
            self._session = session

    def status(self, identity=None):
        return manage("easytier.host_status", self._args(id=identity))

    def start(self, identity):
        with self.config.pin():
            result = manage("easytier.host_start", self._args(
                id=identity, input={"id": identity}, root=str(self.config.root),
                directory=str(self.config.root / ".state"),
                hosts=str(host_directory_path(self.config, "legacy").parent),
                platform=sys.platform, interpreter=sys.executable,
            ))
            self._started = True
            return result

    def stop(self, identity):
        return manage("easytier.host_stop", self._args(id=identity))

    def has_work(self):
        return self._started and manage("easytier.host_active", self._args())

    def close(self):
        wait_native_job("easytier.host_close", self._args())

    def _credentials(self, action, identity, **fields):
        return wait_native_job("easytier.host_credentials", self._args(action=action, id=identity, **fields))["value"]

    def list_credentials(self, identity):
        return self._credentials("list", identity)

    def issue_credential(self, identity, ttl, reusable):
        return self._credentials("issue", identity, ttl=ttl, reusable=reusable)

    def revoke_credential(self, identity, credential_id):
        return self._credentials("revoke", identity, credential=credential_id)
