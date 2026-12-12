"""Bridge workbench local file operations to the data-root transaction in Spring."""

from fqdb.backend.spring import wait_native_job
from fqdb.util import FQDBError


class LocalData:
    def __init__(self, owner):
        self.owner = owner

    def preview(self, dataset, frequency):
        owner = self.owner
        with owner.config.pin(), owner.storage_lock:
            reply = wait_native_job("removal.preview_packages", {
                "root": str(owner.config.root), "dataset": dataset, "frequency": frequency,
            })
        return {"items": reply["items"]}

    def delete(self, dataset, frequency, ids):
        owner = self.owner
        with owner.config.pin(), owner.storage_lock, owner.lock:
            engine = owner._engine
            reply = wait_native_job("removal.delete_packages", {
                "root": str(owner.config.root), "dataset": dataset, "frequency": frequency, "ids": ids,
                "session": engine._id if engine else None, "moving": list(engine.moves) if engine else [],
                "verifying": list(owner.seeding.verifying_seeds),
            })
            for identity in reply.pop("retired"):
                engine._forget(identity)
            for identity in reply.pop("invalidated"):
                owner.seeding.storage_changed(identity)
            if reply.get("error"):
                raise FQDBError(reply["error"])
            reply.pop("ready", None)
            return reply
