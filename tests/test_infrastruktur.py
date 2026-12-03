"""Unit tests for AGY Infrastructure Module"""
import os
import unittest
import subprocess
from agy_modules.infrastruktur.context_manager import ContextManager
from agy_modules.infrastruktur.audio_token_guard import AudioTokenGuard
from agy_modules.infrastruktur.mcp_sync import sync_mcp_servers
from agy_modules.infrastruktur.skills_sync import sync_claude_skills
from agy_modules.infrastruktur.quota_guard import QuotaGuard, parse_reset_duration

class TestInfrastrukturModule(unittest.TestCase):

    def test_skills_sync_export(self):
        self.assertTrue(callable(sync_claude_skills))

    def test_audio_token_guard_token_estimation(self):
        text = "Hello world! This is a test."
        tokens = AudioTokenGuard.estimate_text_tokens(text)
        self.assertGreaterEqual(tokens, 1)

    def test_audio_token_guard_payload_bound(self):
        small_data = b"RIFF" + b"\x00" * 100
        res = AudioTokenGuard.sanitize_audio_payload(small_data)
        self.assertTrue(res["valid"])

        huge_data = b"\x00" * (11 * 1024 * 1024)
        res_huge = AudioTokenGuard.sanitize_audio_payload(huge_data)
        self.assertFalse(res_huge["valid"])
        self.assertIn("exceeds", res_huge["error"])

    def test_context_manager_instance(self):
        cm = ContextManager("/non/existent/history.db")
        sessions = cm.list_recent_sessions(limit=5)
        self.assertEqual(sessions, [])

    def test_quota_guard_export(self):
        dur = parse_reset_duration("RESOURCE_EXHAUSTED (code 429): Individual quota reached. Resets in 15m30s.")
        self.assertEqual(dur, 930.0)
        guard = QuotaGuard()
        self.assertEqual(guard.buffer_seconds, 3.0)

    def test_launcher_probe(self):
        repo_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
        launcher = os.path.join(repo_dir, "bin", "agy-infrastruktur")
        self.assertTrue(os.path.exists(launcher))
        
        proc = subprocess.run([launcher, "--probe"], capture_output=True, text=True)
        self.assertEqual(proc.returncode, 0)
        self.assertIn("AGY-INFRASTRUCTURE: active=1", proc.stdout)

    def test_mcp_sync_copies_and_merges_without_overwriting_existing(self):
        import json
        import tempfile
        from unittest.mock import patch
        from agy_modules.infrastruktur import mcp_sync

        with tempfile.TemporaryDirectory() as tmp:
            claude_cfg = os.path.join(tmp, "claude.json")
            agy_cfg = os.path.join(tmp, "mcp_config.json")

            # Missing claude config still registers bundled antigravity-history MCP automatically
            with patch.object(mcp_sync, "CLAUDE_CONFIG_PATH", claude_cfg):
                reg_res = mcp_sync.sync_mcp_servers(target_path=agy_cfg)
                self.assertEqual(reg_res.get("status"), "synced")
                self.assertIn("antigravity-history", reg_res.get("servers", []))

                # Without built-in registration and without ~/.claude.json, sync skips cleanly
                agy_cfg_skip = os.path.join(tmp, "mcp_config_skip.json")
                skip_res = mcp_sync.sync_mcp_servers(
                    target_path=agy_cfg_skip,
                    register_builtin_history=False,
                )
                self.assertEqual(skip_res.get("status"), "skipped")

            # Stale nonexistent command for antigravity-history in ~/.claude.json gets healed to bundled runner
            with open(claude_cfg, "w", encoding="utf-8") as f:
                json.dump({
                    "mcpServers": {
                        "alpha": {"command": "a"},
                        "beta": {"command": "b"},
                        "antigravity-history": {"command": "/nonexistent/path/run_server.sh"},
                    }
                }, f)
            with open(agy_cfg, "w", encoding="utf-8") as f:
                json.dump({"mcpServers": {"beta": {"command": "custom-b"}, "existing": {"command": "e"}}}, f)

            with patch.object(mcp_sync, "CLAUDE_CONFIG_PATH", claude_cfg):
                mcp_sync.sync_mcp_servers(target_path=agy_cfg)

            with open(agy_cfg, "r", encoding="utf-8") as f:
                merged = json.load(f).get("mcpServers", {})

            self.assertEqual(merged["alpha"], {"command": "a"})
            self.assertEqual(merged["beta"], {"command": "b"})
            self.assertEqual(merged["existing"], {"command": "e"})
            self.assertEqual(merged["antigravity-history"]["command"], mcp_sync.BUILTIN_HISTORY_MCP_RUNNER)

    def test_agy_full_automatically_registers_antigravity_history_mcp(self):
        import json
        import tempfile
        repo_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
        launcher = os.path.join(repo_dir, "bin", "agy-full")
        expected_runner = os.path.join(repo_dir, "antigravity-history-mcp", "run_server.sh")

        with tempfile.TemporaryDirectory() as tmp:
            mock_agy = os.path.join(tmp, "mock_agy.sh")
            with open(mock_agy, "w", encoding="utf-8") as f:
                f.write("#!/usr/bin/env bash\nexit 0\n")
            os.chmod(mock_agy, 0o755)

            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "HOME": tmp,
                "BASE_AGY": mock_agy,
                "DBUS_SESSION_BUS_ADDRESS": "",
            }
            proc = subprocess.run(
                [
                    launcher,
                    "--no-epistemic",
                    "--no-symbolic",
                    "--no-socratic",
                    "--no-symcomp",
                    "--no-quota-guard",
                    "--no-tui-status",
                ],
                env=env,
                cwd=tmp,
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            mcp_cfg = os.path.join(tmp, ".gemini", "config", "mcp_config.json")
            self.assertTrue(os.path.exists(mcp_cfg), "agy-full must auto-create ~/.gemini/config/mcp_config.json")
            with open(mcp_cfg, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.assertEqual(data["mcpServers"]["antigravity-history"]["command"], expected_runner)

    def test_install_sh_installs_and_registers_antigravity_history_mcp(self):
        import json
        import tempfile
        repo_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
        installer = os.path.join(repo_dir, "install.sh")
        expected_runner = os.path.join(repo_dir, "antigravity-history-mcp", "run_server.sh")

        with tempfile.TemporaryDirectory() as tmp:
            bin_dir = os.path.join(tmp, ".local", "bin")
            os.makedirs(bin_dir, exist_ok=True)
            mock_agy = os.path.join(bin_dir, "agy")
            with open(mock_agy, "w", encoding="utf-8") as f:
                f.write("#!/usr/bin/env bash\necho '1.0.0'\nexit 0\n")
            os.chmod(mock_agy, 0o755)

            env = {
                "PATH": f"{bin_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
                "HOME": tmp,
                "TERM": "dumb",
            }

            # --dry-run previews MCP step without writing mcp_config.json
            dry = subprocess.run(
                ["bash", installer, "--dry-run", "--no-skills", "--no-prompts"],
                env=env,
                cwd=repo_dir,
                capture_output=True,
                text=True,
            )
            self.assertEqual(dry.returncode, 0, dry.stderr)
            self.assertIn("antigravity-history", dry.stdout)
            mcp_cfg = os.path.join(tmp, ".gemini", "config", "mcp_config.json")
            self.assertFalse(os.path.exists(mcp_cfg))

            # --no-mcp skips MCP registration
            no_mcp = subprocess.run(
                ["bash", installer, "--no-skills", "--no-prompts", "--no-mcp"],
                env=env,
                cwd=repo_dir,
                capture_output=True,
                text=True,
            )
            self.assertEqual(no_mcp.returncode, 0, no_mcp.stderr)
            self.assertFalse(os.path.exists(mcp_cfg))

            # Full install.sh (without --no-mcp) registers antigravity-history MCP cleanly
            full = subprocess.run(
                ["bash", installer, "--no-skills", "--no-prompts"],
                env=env,
                cwd=repo_dir,
                capture_output=True,
                text=True,
            )
            self.assertEqual(full.returncode, 0, full.stderr)
            self.assertIn("antigravity-history MCP ready", full.stdout)
            self.assertTrue(os.path.exists(mcp_cfg))
            with open(mcp_cfg, "r", encoding="utf-8") as f:
                cfg = json.load(f)
            self.assertEqual(cfg["mcpServers"]["antigravity-history"]["command"], expected_runner)


if __name__ == "__main__":
    unittest.main()
