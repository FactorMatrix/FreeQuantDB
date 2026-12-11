"""Snapshots must remain immutable while the canonical file changes."""
import os
import pytest

from fqdb.publish.paths import atomic_link
from fqdb.util import install_immutable


def test_snapshot_install_and_atomic_switch_preserve_old_bytes(data_root):
    first = data_root / "SYNTHETIC-first"
    second = data_root / "SYNTHETIC-second"
    visible = data_root / "data" / "SYNTHETIC-visible"
    saved = data_root / "SYNTHETIC-saved"
    first.write_bytes(b"first version")
    second.write_bytes(b"second version")
    install_immutable(first, saved)
    assert saved.read_bytes() == b"first version" and os.path.samefile(first, saved)
    with pytest.raises(FileExistsError):
        install_immutable(second, saved)
    atomic_link(first, visible)
    atomic_link(second, visible)
    assert visible.read_bytes() == b"second version"
    assert saved.read_bytes() == b"first version" and os.path.samefile(first, saved)
    with pytest.raises(FileNotFoundError):
        install_immutable(data_root / "SYNTHETIC-absent", data_root / "other")
