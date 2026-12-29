"""Tests for the detached pip upgrader, rollback behavior, and `fqdb update` compatibility."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "python/src"))

from fqdb.cli.upgrade import handle_update
from fqdb.upgrade import runner


class _HealthHandler(BaseHTTPRequestHandler):
    version = "0.2.9"

    def do_GET(self):  # noqa: N802
        if self.path == "/api/health":
            body = json.dumps({"status": "running", "version": self.version}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()

    def log_message(self, format, *args):  # noqa: A002
        return


class UpgradeRunnerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "data"
        (self.root / ".state/state").mkdir(parents=True)
        (self.root / ".state/logs").mkdir(parents=True)
        self.server = HTTPServer(("127.0.0.1", 0), _HealthHandler)
        self.port = self.server.server_port
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def test_successful_upgrade_flow(self):
        _HealthHandler.version = "0.2.9"
        calls = []

        def fake_pip(python, spec, *, force=False, extra_args=None, log_file):
            calls.append(("pip", spec, force))

        def fake_restart(python, root, port, log_file):
            calls.append(("restart", port))
            return {"url": f"http://127.0.0.1:{self.port}", "token": "tok"}

        with mock.patch.object(runner, "_run_pip", side_effect=fake_pip), \
             mock.patch.object(runner, "_restart_service", side_effect=fake_restart):
            result = runner.run_upgrade(
                self.root,
                old_pid=0,
                port=self.port,
                from_version="0.2.8",
                target_version="0.2.9",
                skip_pypi_check=True,
            )

        self.assertEqual(result["state"], "succeeded")
        self.assertFalse(result["rollback_attempted"])
        self.assertEqual(calls, [("pip", "fqdb==0.2.9", False), ("restart", self.port)])
        saved = json.loads((self.root / ".state/state/upgrade.json").read_text(encoding="utf-8"))
        self.assertEqual(saved["state"], "succeeded")

    def test_install_failure_triggers_rollback(self):
        _HealthHandler.version = "0.2.8"
        calls = []

        def fake_pip(python, spec, *, force=False, extra_args=None, log_file):
            calls.append((spec, force))
            if spec == "fqdb==0.2.9":
                raise RuntimeError("simulated wheel failure")

        def fake_restart(python, root, port, log_file):
            return {"url": f"http://127.0.0.1:{self.port}", "token": "tok"}

        with mock.patch.object(runner, "_run_pip", side_effect=fake_pip), \
             mock.patch.object(runner, "_restart_service", side_effect=fake_restart):
            result = runner.run_upgrade(
                self.root,
                old_pid=0,
                port=self.port,
                from_version="0.2.8",
                target_version="0.2.9",
                skip_pypi_check=True,
            )

        self.assertEqual(result["state"], "failed")
        self.assertTrue(result["rollback_attempted"])
        self.assertTrue(result["rollback_succeeded"])
        self.assertEqual(calls, [("fqdb==0.2.9", False), ("fqdb==0.2.8", True)])

    def test_health_version_mismatch_triggers_rollback(self):
        calls = []

        def fake_pip(python, spec, *, force=False, extra_args=None, log_file):
            calls.append((spec, force))
            _HealthHandler.version = "0.2.8"

        def fake_restart(python, root, port, log_file):
            return {"url": f"http://127.0.0.1:{self.port}", "token": "tok"}

        with mock.patch.object(runner, "_run_pip", side_effect=fake_pip), \
             mock.patch.object(runner, "_restart_service", side_effect=fake_restart), \
             mock.patch.object(runner, "_check_health", side_effect=[RuntimeError("bad version"), {"status": "running"}]):
            result = runner.run_upgrade(
                self.root,
                old_pid=0,
                port=self.port,
                from_version="0.2.8",
                target_version="0.2.9",
                skip_pypi_check=True,
            )

        self.assertEqual(result["state"], "failed")
        self.assertTrue(result["rollback_attempted"])
        self.assertTrue(result["rollback_succeeded"])
        self.assertEqual(calls, [("fqdb==0.2.9", False), ("fqdb==0.2.8", True)])

    def test_update_command_is_software_upgrade_only_and_shared_with_sdk(self):
        import fqdb
        from fqdb.cli import upgrade as upgrade_cli
        from fqdb.cli.application import CommandLine
        from fqdb.cli import catalogs, local, sharing, transfers

        cli = CommandLine()
        for group in (local, transfers, sharing, catalogs):
            group.register(cli)
        # `--source` is no longer accepted on `fqdb update` (catalog refresh lives under `fqdb catalog refresh`).
        with self.assertRaises(SystemExit):
            cli.parser.parse_args(["update", "--source", "/tmp/catalog"])

        called = {}

        def fake_run_update(client, *, check=False, version=None, channel=None, wait=False):
            called.update(check=check, version=version, channel=channel, wait=wait)
            return {"update_available": False}

        with mock.patch.object(upgrade_cli, "run_update", side_effect=fake_run_update), \
             mock.patch("fqdb.api.client", return_value=object()):
            self.assertEqual(fqdb.update(check=True, channel="stable"), {"update_available": False})
            self.assertEqual(called, {"check": True, "version": None, "channel": "stable", "wait": False})
            res = handle_update(object(), {"check": False, "version": "0.2.9", "channel": None, "wait": True})
            self.assertEqual(res, {"update_available": False})
            self.assertEqual(called, {"check": False, "version": "0.2.9", "channel": None, "wait": True})

    def test_install_script_syntax_and_host_updater_syntax(self):
        repo = Path(__file__).resolve().parents[1]
        r1 = subprocess.run(["bash", "-n", str(repo / "install.sh")], capture_output=True, text=True, check=False)
        self.assertEqual(r1.returncode, 0, r1.stderr)
        r2 = subprocess.run(
            [sys.executable, "-m", "py_compile", str(repo / "scripts/fqdb_host_updater.py")],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(r2.returncode, 0, r2.stderr)

    def test_host_updater_stdlib_only_and_compose_sha_matches_installer(self):
        import hashlib
        repo = Path(__file__).resolve().parents[1]
        updater_src = (repo / "scripts/fqdb_host_updater.py").read_text(encoding="utf-8")
        self.assertNotIn("from filelock", updater_src)
        digest = hashlib.sha256((repo / "compose.yaml").read_bytes().replace(b"\r\n", b"\n")).hexdigest()
        installer_src = (repo / "install.sh").read_text(encoding="utf-8")
        self.assertIn(f'compose_sha256="{digest}"', installer_src)


if __name__ == "__main__":
    unittest.main()
