"""EasyTier connectivity for the workbench, native hosts and seed bridges."""

# The independently installed seed bridge also checks this build marker.
_CREDENTIAL_CORE_BUILD = "2.7.1-0d9c52b1-20261115"


def run(path, worker_user=None):
    """Start an explicitly configured isolated instance."""
    from .supervisor import run as start_instance

    return start_instance(path, worker_user)
