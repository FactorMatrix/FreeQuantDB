import os
import sys

import pytest

from fqdb.easytier.reaper import _pin, _remove_directory


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="isolated EasyTier requires Linux")


def test_reaper_preserves_replacement_directory_and_external_file_targets(tmp_path):
    runtime = tmp_path / "fqdb-et-test"
    runtime.mkdir()
    original = tmp_path / "original"
    external = tmp_path / "credentials"
    external.write_text("private input")
    fd = os.open(runtime, os.O_RDONLY | os.O_DIRECTORY)
    try:
        runtime.rename(original)
        runtime.mkdir()
        replacement = runtime / "node.json"
        replacement.write_text("other instance")
        _remove_directory(runtime, fd)
        assert replacement.read_text() == "other instance"
        (original / "core.toml").symlink_to(external)
        _remove_directory(original, fd)
        assert not original.exists() and external.read_text() == "private input"
    finally:
        os.close(fd)


def test_reaper_rejects_a_replaced_inode_before_registration(tmp_path):
    from contextlib import ExitStack

    runtime = tmp_path / "synthetic-state"
    runtime.mkdir()
    original = runtime.stat()
    runtime.rename(runtime.with_name("original-state"))
    runtime.mkdir()
    with ExitStack() as stack, pytest.raises(ValueError, match="changed before cleanup"):
        _pin(stack, runtime, f"{original.st_dev}:{original.st_ino}")
