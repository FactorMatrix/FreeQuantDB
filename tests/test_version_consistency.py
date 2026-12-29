"""Verify single-source version alignment, protocol handshake, and frontend bundle sync."""

from __future__ import annotations

from pathlib import Path
import re
import tomllib
import xml.etree.ElementTree as ET

import pytest

import fqdb
from fqdb.config import Config
from fqdb.service.client import Client, _verified_endpoints
from fqdb.util import FQDBError
from workbench_http import Resident


ROOT = Path(__file__).resolve().parents[1]


def test_versions_are_synchronized_across_all_manifests():
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    py_version = pyproject["project"]["version"]

    pom = ET.fromstring((ROOT / "backend/pom.xml").read_text(encoding="utf-8"))
    ns = {"m": "http://maven.apache.org/POM/4.0.0"}
    pom_version = pom.findtext("m:version", namespaces=ns)

    install_text = (ROOT / "install.sh").read_text(encoding="utf-8")
    install_match = re.search(r'(?m)^\s*version="([^"]+)"', install_text)
    assert install_match is not None, "install.sh missing default version"
    install_version = install_match.group(1)

    build_props = (ROOT / "backend/src/main/resources/fqdb-build.properties").read_text(encoding="utf-8")
    assert "version=@project.version@" in build_props
    assert f"protocol_version={fqdb.PROTOCOL_VERSION}" in build_props

    assert py_version == pom_version == fqdb.__version__ == install_version


def test_frontend_assets_match_index_html_without_stale_bundles():
    index_html = (ROOT / "frontend/index.html").read_text(encoding="utf-8")
    referenced = set(re.findall(r"assets/([A-Za-z0-9._-]+)", index_html))
    assert referenced, "frontend/index.html should reference built assets"

    assets_dir = ROOT / "frontend/assets"
    on_disk = {p.name for p in assets_dir.iterdir() if p.is_file()}
    # index.html entrypoints may dynamically import hashed chunk files; verify all referenced exist
    # and every hashed bundle is reachable either from index.html or another JS bundle in assets/.
    missing = referenced - on_disk
    assert not missing, f"frontend/index.html references missing assets: {sorted(missing)}"

    reachable = set(referenced)
    frontier = list(referenced)
    while frontier:
        name = frontier.pop()
        path = assets_dir / name
        if path.suffix not in {".js", ".css"}:
            continue
        text = path.read_text(encoding="utf-8", errors="ignore")
        for candidate in on_disk - reachable:
            if candidate in text:
                reachable.add(candidate)
                frontier.append(candidate)
    orphans = on_disk - reachable
    assert not orphans, f"Unreferenced stale files in frontend/assets/: {sorted(orphans)}"


def test_health_exposes_protocol_version_and_client_rejects_mismatch(data_root, monkeypatch):
    owner = Resident(Config(data_root))
    try:
        health = owner.client.get("/api/health")
        assert health["protocol_version"] == fqdb.PROTOCOL_VERSION
        assert health["version"] == fqdb.__version__

        # Simulate a mismatched protocol version reported by an incompatible resident service
        # via both `/api/health` and the in-band `X-FQDB-Protocol-Version` response header.
        _verified_endpoints.clear()
        endpoint = owner.client.endpoint()
        monkeypatch.setattr(fqdb, "PROTOCOL_VERSION", fqdb.PROTOCOL_VERSION + 99)
        with pytest.raises(FQDBError, match="protocol version mismatch"):
            Client._verify_protocol(endpoint)
        with pytest.raises(FQDBError, match="protocol version mismatch"):
            owner.client.get("/api/status")
        # `shutdown` remains permitted so `fqdb service stop` can always stop a mismatched daemon.
    finally:
        monkeypatch.undo()
        _verified_endpoints.clear()
        owner.close()
