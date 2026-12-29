import os
from pathlib import Path
import tempfile

import pytest

# Keep test collection and existing explicit lifecycle fixtures passive. The
# default startup tests opt back in inside subprocesses with isolated homes.
os.environ["FQDB_AUTOSTART"] = "0"
# Synthetic HTTP mirrors bind only to the test process's loopback interface.
os.environ["FQDB_PRIVATE_MIRRORS"] = "127.0.0.1,::1"

from gateway_helpers import loopback_config


@pytest.fixture
def empty_data_root(tmp_path):
    # pytest manages retention on the system scratch disk. An explicit diagnostics
    # directory still lets an operator retain the cases for an individual run.
    selected = os.environ.get("FQDB_TEST_DATA_ROOT")
    if selected:
        root = Path(selected).expanduser().resolve()
        root.mkdir(parents=True, exist_ok=True)
        case_dir = Path(tempfile.mkdtemp(dir=root, prefix="case-"))
        data_dir = case_dir / "data-root"
        data_dir.mkdir()
        return data_dir
    root = tmp_path / "data-root"
    root.mkdir()
    return root


@pytest.fixture(autouse=True)
def isolated_user_selection(empty_data_root, monkeypatch):
    # SDK initialization persists its choice for later processes. Keep that
    # state and the default home fallback inside this test's SSD root.
    from fqdb import config

    monkeypatch.delenv("FQDB_DATA_DIR", raising=False)
    home = str(empty_data_root / "SYNTHETIC-home")
    monkeypatch.setenv("HOME", home)
    monkeypatch.setenv("USERPROFILE", home)
    monkeypatch.setenv("FQDB_USER_CONFIG", str(empty_data_root / "user-config.json"))
    monkeypatch.setattr(config, "_current_root", None)


@pytest.fixture
def data_root(empty_data_root):
    return loopback_config(empty_data_root).root


def pytest_collection_modifyitems(items):
    """Assign layered pytest markers consistently so suites can be filtered by tier."""
    browser_entry_files = {"test_gateway_autosync.py", "test_gateway_lifecycle.py", "test_spring_http.py"}
    for item in items:
        name = Path(str(item.fspath)).name
        node = item.nodeid.lower()
        if name.startswith("browser_") or "playwright" in name or (name in browser_entry_files and "browser" in node):
            item.add_marker(pytest.mark.browser)
        elif any(token in name for token in ("_e2e", "test_bt_", "test_provider_", "easytier")):
            item.add_marker(pytest.mark.e2e)
        elif name.startswith("test_java_"):
            item.add_marker(pytest.mark.java)
            item.add_marker(pytest.mark.integration)
        elif any(token in name for token in ("gateway", "console", "web", "service", "workbench", "overview", "upgrade", "mcp", "sync", "subscription")):
            item.add_marker(pytest.mark.integration)
        else:
            item.add_marker(pytest.mark.unit)
