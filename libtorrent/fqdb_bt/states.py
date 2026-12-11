"""State names common to the two native session bindings."""

CHECKING = frozenset(("checking_files", "checking_resume_data"))
SEED_CHECKING = CHECKING | {"queued_for_checking"}


def native_state(state):
    """Normalize either a native enum or the name supplied by the Java transport."""
    name = state if isinstance(state, str) else state.name
    return name.lower()
