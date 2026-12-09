"""Read the worker's transfer state vocabulary from the management core."""

from functools import lru_cache

from .spring import manage


@lru_cache(maxsize=1)
def transfer_rules():
    return {key: tuple(states) for key, states in manage("downloads.rules", {}).items()}
