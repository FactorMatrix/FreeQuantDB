"""Exercise the image installer without a daemon, registry or published release."""

import os
from pathlib import Path
import subprocess
import sys
import tomllib

import pytest


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="tests the Unix Compose installer")
INSTALL = Path(__file__).resolve().parents[1] / "install.sh"
VERSION = tomllib.loads((INSTALL.parent / "pyproject.toml").read_text())["project"]["version"]
IMAGE = f"ghcr.io/factormatrix/freequantdb:{VERSION}"


@pytest.mark.parametrize("mode", ["cached", "registry", "release", "invalid", "custom", "fresh", "tampered", "dotenv"])
def test_image_install(mode, tmp_path):
    binaries = tmp_path / "bin"
    binaries.mkdir()
    log = tmp_path / "calls"
    loaded = tmp_path / "loaded"
    data = tmp_path / "existing"
    compose = data / "source/compose.yaml"
    if mode not in {"fresh", "tampered"}:
        compose.parent.mkdir(parents=True)
        compose.write_text("services: {}\n")
    if mode == "dotenv":
        (data / ".env").write_text("FQDB_IMAGE=local/custom:1\n")
    for name, body in {
        "docker": """
echo "$*" >> "$CALLS"
case "$*" in
  *"config --images fqdb") echo "${FQDB_IMAGE:-freequantdb:java-dev}" ;;
  "info --format "*) echo linux/aarch64 ;;
  "image inspect --format "*) echo linux/arm64 ;;
  "image inspect "*) [[ "$MODE" == cached || "$MODE" == fresh ]] ;;
  "pull "*) [[ "$MODE" == registry ]] ;;
  "load --input "*) touch "$LOADED" ;;
esac
""",
        "curl": """
echo "$*" >> "$CALLS"
path="${@: -1}"
case "$path" in
  */compose.yaml)
    cp "$COMPOSE_TEMPLATE" "$path"
    if [[ "$MODE" == tampered ]]; then echo "modified" >> "$path"; fi ;;
  *.sha256)
    archive="$(basename "${path%.sha256}")"
    if [[ "$MODE" == invalid ]]; then hash=$(printf %064d 0); else hash=$(printf image | sha256sum); hash=${hash%% *}; fi
    printf '%s  %s\\n' "$hash" "$archive" > "$path" ;;
  *) printf image > "$path" ;;
esac
""",
    }.items():
        stub = binaries / name
        stub.write_text("#!/usr/bin/env bash\n" + body)
        stub.chmod(0o755)

    env = {
        "COMPOSE_TEMPLATE": str(INSTALL.parent / "compose.yaml"),
        **os.environ, "PATH": f"{binaries}:{os.environ['PATH']}", "MODE": mode,
        "FQDB_IMAGE": "local/custom:1" if mode == "custom" else "", "CALLS": str(log), "LOADED": str(loaded),
    }
    if mode == "dotenv":
        env.pop("FQDB_IMAGE")
    result = subprocess.run(["bash", str(INSTALL), str(data)], env=env, capture_output=True, text=True)
    calls = log.read_text()
    if mode == "tampered":
        assert result.returncode != 0 and not compose.exists()
        assert "up -d" not in calls and not (data / ".install-lock").exists()
        return
    if mode not in {"custom", "dotenv"}:
        assert "image inspect " + IMAGE in calls
    if mode == "fresh":
        assert compose.read_bytes() == (INSTALL.parent / "compose.yaml").read_bytes()
    else:
        assert compose.read_text() == "services: {}\n"
    assert result.returncode == (1 if mode == "invalid" else 0), result.stderr
    assert loaded.exists() == (mode == "release")
    assert ("github.com/FactorMatrix/FreeQuantDB/releases/download" in calls) == (mode in {"release", "invalid"})
    assert ("up -d --pull never --no-build --wait" in calls) == (mode in {"cached", "registry", "release", "fresh"})
    assert ("up -d --no-build --wait" in calls) == (mode in {"custom", "dotenv"})
    assert not (data / ".install-lock").exists()
    assert not list(data.glob(".install.*"))
