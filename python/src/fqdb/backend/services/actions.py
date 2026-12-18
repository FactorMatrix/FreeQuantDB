"""Backend service actions - compatibility shim."""

from fqdb.backend.spring import manage


def starts_worker(action: str, args: dict) -> bool:
    """Determine if a worker should be started for the given action.

    Returns True if the action requires starting a local worker process.
    """
    # Actions that require starting a local worker (Java backend)
    worker_actions = {
        "worker.start",
        "worker.stop",
        "worker.restart",
        "gateway.open",
        "gateway.close",
        "gateway.background_start",
        "seeding.start",
        "seeding.start_auto",
        "seeding.stop",
        "download",
        "subscribe",
        "unsubscribe",
        "publish",
        "repair",
    }
    return action in worker_actions
