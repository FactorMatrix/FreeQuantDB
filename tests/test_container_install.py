"""Exercise the image installer without a daemon, registry or published release."""

import os
from pathlib import Path
import subprocess
import sys

import pytest


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="tests the Unix Compose installer")
INSTALL = Path(__file__).resolve().parents[1] / "install.sh"
IMAGE = "ghcr.io/factormatrix/freequantdb:0.2.0rc2"


@pytest.mark.parametrize("mode", ["cached", "registry", "release", "invalid", "custom"])
def test_image_install(mode, tmp_path):
    binaries = tmp_path / "bin"
    binaries.mkdir()
    log = tmp_path / "calls"
    loaded = tmp_path / "loaded"
    data = tmp_path / "existing"
    (data / "source").mkdir(parents=True)
    compose = data / "source/compose.yaml"
    compose.write_text("services: {}\n")
    for name, body in {
        "docker": """
echo "$*" >> "$CALLS"
case "$*" in
  *"config --images fqdb") echo "$IMAGE" ;;
  "info --format "*) echo linux/aarch64 ;;
  "image inspect --format "*) echo linux/arm64 ;;
  "image inspect "*) [[ "$MODE" == cached ]] ;;
  "pull "*) [[ "$MODE" == registry ]] ;;
  "load --input "*) touch "$LOADED" ;;
esac
""",
        "curl": """
echo "$*" >> "$CALLS"
path="${@: -1}"
case "$path" in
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
        **os.environ, "PATH": f"{binaries}:{os.environ['PATH']}", "MODE": mode,
        "IMAGE": "local/custom:1" if mode == "custom" else IMAGE, "CALLS": str(log), "LOADED": str(loaded),
    }
    result = subprocess.run(["bash", str(INSTALL), str(data)], env=env, capture_output=True, text=True)
    calls = log.read_text()
    assert compose.read_text() == "services: {}\n"
    assert result.returncode == (1 if mode == "invalid" else 0), result.stderr
    assert loaded.exists() == (mode == "release")
    assert ("github.com/FactorMatrix/FreeQuantDB/releases/download" in calls) == (mode in {"release", "invalid"})
    assert ("up -d --pull never --no-build --wait" in calls) == (mode in {"cached", "registry", "release"})
    assert ("up -d --wait" in calls) == (mode == "custom")
    assert not (data / ".install-lock").exists()
    assert not list(data.glob(".install.*"))
