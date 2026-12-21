"""Tests for pairing, session tokens, stored credentials and the service unit.

The behaviour under test is the one `opencode pair` and the App depend on:
a code works exactly once, a token stands in for the password everywhere, and
secrets land in a 0600 file rather than in a unit or a log line.
"""
import json
import os
import stat
import tempfile
import unittest

from agy_modules.connector import service
from agy_modules.connector.pairing import (
    CredentialStore,
    PairingStore,
    SESSION_TTL_SECONDS,
    issue_session,
    resolve_password,
    store_password,
    stored_endpoint,
    verify_session,
)


class TestPairingStore(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = PairingStore(directory=self.tmp.name, ttl=300)

    def tearDown(self):
        self.tmp.cleanup()

    def test_issue_returns_code_and_lifetime(self):
        issued = self.store.issue()
        self.assertTrue(issued["code"])
        self.assertEqual(issued["expires_in"], 300)
        self.assertEqual(self.store.pending(), 1)

    def test_code_works_once(self):
        code = self.store.issue()["code"]
        self.assertTrue(self.store.consume(code))
        self.assertFalse(self.store.consume(code))
        self.assertEqual(self.store.pending(), 0)

    def test_unknown_code_rejected(self):
        self.assertFalse(self.store.consume("not-a-code"))
        self.assertFalse(self.store.consume(""))

    def test_expired_code_rejected(self):
        expired = PairingStore(directory=self.tmp.name, ttl=-1)
        code = expired.issue()["code"]
        self.assertFalse(self.store.consume(code))
        self.assertEqual(self.store.pending(), 0)

    def test_consumed_code_is_deleted_from_the_file(self):
        code = self.store.issue()["code"]
        self.store.consume(code)
        with open(self.store.path, "r", encoding="utf-8") as handle:
            self.assertEqual(json.load(handle), {})

    def test_pairing_file_is_private(self):
        self.store.issue()
        mode = stat.S_IMODE(os.stat(self.store.path).st_mode)
        self.assertEqual(mode, 0o600, f"pairing.json is {oct(mode)}, not 0600")


class TestSessionTokens(unittest.TestCase):
    def test_token_verifies_for_its_password(self):
        token = issue_session("pw")
        self.assertTrue(verify_session(token, "pw"))

    def test_token_rejected_for_another_password(self):
        token = issue_session("pw")
        self.assertFalse(verify_session(token, "other"))

    def test_tampered_token_rejected(self):
        token = issue_session("pw")
        stamp, _, mac = token.partition(".")
        self.assertFalse(verify_session(f"{stamp}.{'0' * len(mac)}", "pw"))
        self.assertFalse(verify_session(f"{int(stamp) + 1}.{mac}", "pw"))

    def test_expired_token_rejected(self):
        token = issue_session("pw", now=0)
        self.assertFalse(verify_session(token, "pw"))

    def test_garbage_rejected(self):
        for candidate in ("", "abc", ".", "123", "123.", "x.y"):
            self.assertFalse(verify_session(candidate, "pw"))

    def test_no_password_means_no_token(self):
        self.assertIsNone(issue_session(""))

    def test_token_is_not_the_password(self):
        """The App stores whatever pairing returns; it must not be the secret."""
        token = issue_session("pw")
        self.assertNotEqual(token, "pw")
        self.assertLess(SESSION_TTL_SECONDS, 400 * 24 * 3600 + 1)


class TestCredentialStore(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = CredentialStore(directory=self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def _value(self, key="k"):
        return {"type": "key", "key": key}

    def test_create_is_active_and_listed(self):
        entry = self.store.create("github", "GitHub", self._value())
        self.assertTrue(entry["active"])
        self.assertTrue(entry["id"].startswith("cred_"))
        self.assertEqual(len(self.store.list()), 1)

    def test_duplicate_id_conflicts(self):
        self.store.create("github", "One", self._value(), credential_id="cred_x")
        with self.assertRaises(ValueError):
            self.store.create("github", "Two", self._value(), credential_id="cred_x")

    def test_second_credential_deactivates_the_first(self):
        first = self.store.create("github", "One", self._value())
        second = self.store.create("github", "Two", self._value())
        entries = {e["id"]: e for e in self.store.list()}
        self.assertFalse(entries[first["id"]]["active"])
        self.assertTrue(entries[second["id"]]["active"])

    def test_activate_switches_within_integration_only(self):
        github = self.store.create("github", "GH", self._value())
        gitlab = self.store.create("gitlab", "GL", self._value())
        self.assertTrue(self.store.activate(github["id"]))
        entries = {e["id"]: e for e in self.store.list()}
        self.assertTrue(entries[github["id"]]["active"])
        self.assertTrue(entries[gitlab["id"]]["active"], "another integration is untouched")

    def test_activate_unknown_returns_false(self):
        self.assertFalse(self.store.activate("cred_missing"))

    def test_remove_promotes_another(self):
        first = self.store.create("github", "One", self._value())
        second = self.store.create("github", "Two", self._value())
        self.assertTrue(self.store.remove(second["id"]))
        entries = self.store.list()
        self.assertEqual([e["id"] for e in entries], [first["id"]])
        self.assertTrue(entries[0]["active"])

    def test_remove_unknown_returns_false(self):
        self.assertFalse(self.store.remove("cred_missing"))

    def test_update_label(self):
        entry = self.store.create("github", "One", self._value())
        updated = self.store.update(entry["id"], label="Renamed")
        self.assertEqual(updated["label"], "Renamed")

    def test_update_unknown_returns_none(self):
        self.assertIsNone(self.store.update("cred_missing", label="x"))

    def test_credentials_file_is_private(self):
        self.store.create("github", "One", self._value())
        mode = stat.S_IMODE(os.stat(self.store.path).st_mode)
        self.assertEqual(mode, 0o600, f"credentials.json is {oct(mode)}, not 0600")


class TestPasswordStorage(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.saved = os.environ.pop("AGY_CONNECTOR_PASSWORD", None)

    def tearDown(self):
        if self.saved is not None:
            os.environ["AGY_CONNECTOR_PASSWORD"] = self.saved
        self.tmp.cleanup()

    def test_explicit_flag_wins(self):
        self.assertEqual(resolve_password("flag", self.tmp.name), "flag")

    def test_environment_next(self):
        os.environ["AGY_CONNECTOR_PASSWORD"] = "env"
        self.assertEqual(resolve_password(None, self.tmp.name), "env")

    def test_stored_file_last(self):
        store_password("stored", state_dir=self.tmp.name)
        self.assertEqual(resolve_password(None, self.tmp.name), "stored")

    def test_nothing_configured(self):
        self.assertIsNone(resolve_password(None, self.tmp.name))

    def test_store_keeps_host_and_port(self):
        store_password("pw", state_dir=self.tmp.name, host="0.0.0.0", port=47800)
        self.assertEqual(stored_endpoint(self.tmp.name), ("0.0.0.0", 47800))
        # A later write without an address must not erase the known one.
        store_password("pw2", state_dir=self.tmp.name)
        self.assertEqual(stored_endpoint(self.tmp.name), ("0.0.0.0", 47800))

    def test_server_file_is_private(self):
        path = store_password("pw", state_dir=self.tmp.name)
        mode = stat.S_IMODE(os.stat(path).st_mode)
        self.assertEqual(mode, 0o600, f"server.json is {oct(mode)}, not 0600")

    def test_empty_endpoint_when_nothing_stored(self):
        self.assertEqual(stored_endpoint(self.tmp.name), (None, None))


class TestServiceUnit(unittest.TestCase):
    def test_unit_has_no_secret(self):
        """The unit is world-readable; a password in it would be too."""
        text = service.render_unit("0.0.0.0", 47800, "/repo/bin/agy-connector",
                                   python="/usr/bin/python3")
        self.assertNotIn("--password", text)
        self.assertNotIn("token", text.lower())

    def test_unit_restarts_and_binds(self):
        text = service.render_unit("0.0.0.0", 47801, "/repo/bin/agy-connector",
                                   python="/usr/bin/python3")
        self.assertIn("Restart=always", text)
        self.assertIn("--port 47801", text)
        self.assertIn("--host 0.0.0.0", text)
        self.assertIn("WantedBy=default.target", text)

    def test_unit_starts_the_module_not_the_file(self):
        """A plain script start breaks the relative imports in the package."""
        text = service.render_unit("0.0.0.0", 47800, "/repo/bin/agy-connector",
                                   python="/usr/bin/python3")
        self.assertIn("-m agy_modules.connector.service", text)
        self.assertNotIn("connector/service.py", text)
        self.assertIn("WorkingDirectory=/repo", text)

    def test_start_limit_sits_in_the_unit_section(self):
        """In [Service] systemd ignores it with a warning, so restarts never stop."""
        text = service.render_unit("0.0.0.0", 47800, "/repo/bin/agy-connector",
                                   python="/usr/bin/python3")
        unit_section, _, service_section = text.partition("[Service]")
        self.assertIn("StartLimitIntervalSec=60", unit_section)
        self.assertNotIn("StartLimitIntervalSec", service_section)

    def test_unit_makes_agy_findable(self):
        """systemd's PATH has no ~/.local/bin, so every prompt died there.

        The service was healthy and `/api/info` answered, yet `_run_prompt`
        failed with "agy not found in PATH" — a silent breakage the unit has
        to prevent.
        """
        text = service.render_unit("0.0.0.0", 47800, "/repo/bin/agy-connector",
                                   python="/usr/bin/python3")
        path_line = next(line for line in text.splitlines()
                         if line.startswith("Environment=PATH="))
        entries = path_line.split("=", 2)[2].split(":")
        self.assertIn(os.path.expanduser("~/.local/bin"), entries)
        self.assertIn("/usr/bin", entries)

    def test_launcher_path_resolves_inside_the_repo(self):
        path = service.launcher_path()
        self.assertTrue(path.endswith(os.path.join("bin", "agy-connector")), path)

    def test_unit_name_and_path(self):
        self.assertEqual(service.UNIT_NAME, "agy-connector.service")
        self.assertTrue(service.unit_path().endswith(service.UNIT_NAME))
        self.assertEqual(service.SOCKET_UNIT_NAME, "agy-connector.socket")
        self.assertTrue(service.socket_unit_path().endswith(service.SOCKET_UNIT_NAME))

    def test_zero_downtime_socket_and_kill_mode(self):
        unit = service.render_unit("0.0.0.0", 47800, "/repo/bin/agy-connector",
                                   python="/usr/bin/python3")
        sock = service.render_socket_unit("0.0.0.0", 47800, "/repo/bin/agy-connector")
        self.assertIn("Requires=agy-connector.socket", unit)
        self.assertIn("KillMode=process", unit)
        self.assertIn("ListenStream=0.0.0.0:47800", sock)
        self.assertIn("ReusePort=yes", sock)
        self.assertIn("Service=agy-connector.socket".replace("socket", "service"), sock)


class TestInstallScriptServiceSetup(unittest.TestCase):
    def test_install_script_parses_space_connector_options_and_dry_run_service(self):
        import subprocess
        install = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "install.sh")
        syntax = subprocess.run(["bash", "-n", install], capture_output=True, text=True, timeout=15)
        self.assertEqual(syntax.returncode, 0, syntax.stderr)
        proc = subprocess.run(
            [
                "bash", install, "--dry-run", "--no-skills", "--no-prompts", "--no-mcp",
                "--with-connector", "--connector-host", "127.0.0.1",
                "--connector-port", "47999",
            ],
            capture_output=True, text=True, timeout=30,
            env={**os.environ, "HOME": tempfile.mkdtemp(prefix="agy-install-home-")},
        )
        out = proc.stdout + proc.stderr
        self.assertEqual(proc.returncode, 0, out)
        self.assertNotIn("Unknown option", out)
        self.assertIn("service install", out)
        self.assertIn("127.0.0.1", out)
        self.assertIn("47999", out)

    def test_install_script_wires_go_proxy_service(self):
        """The OpenCode Go slot talks to 127.0.0.1:8849; install.sh must start that bridge."""
        import os
        import subprocess
        import tempfile
        install = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "install.sh")
        proc = subprocess.run(
            [
                "bash", install, "--dry-run", "--no-skills", "--no-prompts", "--no-mcp",
                "--with-go-proxy", "--go-proxy-port", "8851",
            ],
            capture_output=True, text=True, timeout=30,
            env={**os.environ, "HOME": tempfile.mkdtemp(prefix="agy-install-home-")},
        )
        out = proc.stdout + proc.stderr
        self.assertEqual(proc.returncode, 0, out)
        self.assertIn("opencode-go-proxy.service", out)
        self.assertIn("8851", out)

        # --with-connector implies the Go proxy bridge (the App's Go agent needs it)
        proc2 = subprocess.run(
            [
                "bash", install, "--dry-run", "--no-skills", "--no-prompts", "--no-mcp",
                "--with-connector", "--connector-host", "127.0.0.1", "--connector-port", "47999",
            ],
            capture_output=True, text=True, timeout=30,
            env={**os.environ, "HOME": tempfile.mkdtemp(prefix="agy-install-home-")},
        )
        out2 = proc2.stdout + proc2.stderr
        self.assertEqual(proc2.returncode, 0, out2)
        self.assertIn("opencode-go-proxy.service", out2)

    def test_go_proxy_installer_writes_unit_for_checkout_path(self):
        """install_opencode_go_service.sh must point the unit at this repo checkout."""
        import os
        import subprocess
        import tempfile
        repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        script = os.path.join(repo, "scripts", "install_opencode_go_service.sh")
        tmp = tempfile.mkdtemp(prefix="agy-go-proxy-home-")
        bindir = os.path.join(tmp, "bin")
        os.makedirs(bindir, exist_ok=True)
        # Stub systemctl so the test never touches the real user bus.
        stub = os.path.join(bindir, "systemctl")
        with open(stub, "w", encoding="utf-8") as fh:
            fh.write("#!/usr/bin/env bash\nexit 0\n")
        os.chmod(stub, 0o755)
        proc = subprocess.run(
            ["bash", script],
            capture_output=True, text=True, timeout=30,
            env={
                **os.environ,
                "HOME": tmp,
                "PATH": f"{bindir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
                "OPENCODE_GO_PORT": "8851",
            },
        )
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        unit = os.path.join(tmp, ".config", "systemd", "user", "opencode-go-proxy.service")
        self.assertTrue(os.path.exists(unit), f"missing unit: {unit}")
        text = open(unit, "r", encoding="utf-8").read()
        self.assertIn(os.path.join(repo, "scripts", "opencode_go_proxy.py"), text)
        self.assertIn("--port 8851", text)


if __name__ == "__main__":
    unittest.main()
