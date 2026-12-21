"""Unit tests for Claude & Antigravity Skills Synchronizer (skills_sync.py)"""
import os
import tempfile
import unittest
try:
    import yaml
except ImportError:
    yaml = None
from agy_modules.infrastruktur.skills_sync import (
    normalize_skill_frontmatter,
    sync_claude_skills,
)


class TestSkillsSync(unittest.TestCase):

    def test_normalize_skill_without_frontmatter(self):
        content = """# devmind

## Zweck

Sub-Skill für den Prompt-Mind DevMind v2.0 Unified — sprachagnostische Engineering-Haltung.

## Instructions
Execute cleanly.
"""
        norm, modified = normalize_skill_frontmatter(content, "devmind")
        self.assertTrue(modified)
        self.assertTrue(norm.startswith("---\n"))
        parts = norm.split("---", 2)
        parsed = yaml.safe_load(parts[1])
        self.assertEqual(parsed["name"], "devmind")
        self.assertIn("DevMind", parsed["description"])
        self.assertIn("# devmind", parts[2])

    def test_normalize_skill_with_invalid_yaml(self):
        # YAML error due to unquoted colon in description
        invalid_content = """---
name: test-skill
description: Methodik: curl + JSON-Mining (NICHT WebFetch): Doppelpunkte ohne Quotes brechen YAML.
---
# Test Skill Body
"""
        norm, modified = normalize_skill_frontmatter(invalid_content, "test-skill")
        self.assertTrue(modified)
        parts = norm.split("---", 2)
        parsed = yaml.safe_load(parts[1])
        self.assertEqual(parsed["name"], "test-skill")
        self.assertIn("curl + JSON-Mining", parsed["description"])

    def test_normalize_already_valid_frontmatter(self):
        valid_content = """---
name: clean-skill
description: 'A completely clean description.'
---
# Clean Skill
"""
        norm, modified = normalize_skill_frontmatter(valid_content, "clean-skill")
        self.assertFalse(modified)
        self.assertEqual(norm, valid_content)

    def test_sync_claude_skills_temporary_directory(self):
        with tempfile.TemporaryDirectory() as tmp_src:
            with tempfile.TemporaryDirectory() as tmp_cfg:
                with tempfile.TemporaryDirectory() as tmp_ws:
                    os.makedirs(os.path.join(tmp_ws, ".git"))
                    # Create two mock skills: one valid, one missing frontmatter
                    s1 = os.path.join(tmp_src, "valid-skill")
                    os.makedirs(s1)
                    with open(os.path.join(s1, "SKILL.md"), "w") as f:
                        f.write("---\nname: valid-skill\ndescription: A valid skill\n---\nBody")

                    s2 = os.path.join(tmp_src, "missing-fm-skill")
                    os.makedirs(s2)
                    with open(os.path.join(s2, "SKILL.md"), "w") as f:
                        f.write("# missing-fm-skill\n\nThis is the description paragraph.\n")

                    res = sync_claude_skills(
                        claude_skills_dir=tmp_src,
                        gemini_config_dir=tmp_cfg,
                        workspace_dir=tmp_ws,
                    )
                    self.assertEqual(res["status"], "synced")
                    self.assertEqual(res["total_skills"], 2)
                    self.assertEqual(res["valid"], 2)
                    self.assertEqual(res["normalized"], 1)

                    # Verify workspace .agents/skills linkage was created
                    ws_skills_link = os.path.join(tmp_ws, ".agents", "skills")
                    self.assertTrue(os.path.exists(ws_skills_link))

    def test_live_claude_skills_all_valid(self):
        claude_dir = os.path.expanduser("~/.claude/skills")
        if not os.path.exists(claude_dir):
            self.skipTest("Live ~/.claude/skills not available")

        res = sync_claude_skills(claude_skills_dir=claude_dir, dry_run=True)
        self.assertEqual(res["errors"], [])
        self.assertEqual(res["valid"], res["total_skills"])
        self.assertGreater(res["total_skills"], 50)


    def test_stamp_caching_and_dry_run_still_validates(self):
        """Regression for commit 3014ee9: dry_run=False writes/uses stamp, dry_run=True never skips broken files."""
        with tempfile.TemporaryDirectory() as tmp:
            claude_dir = os.path.join(tmp, "claude_skills")
            gemini_cfg = os.path.join(tmp, "gemini_cfg")
            skill_dir = os.path.join(claude_dir, "good-skill")
            os.makedirs(skill_dir)
            skill_md = os.path.join(skill_dir, "SKILL.md")
            with open(skill_md, "w", encoding="utf-8") as f:
                f.write("---\nname: good-skill\ndescription: Works cleanly.\n---\n\nBody.\n")

            res1 = sync_claude_skills(claude_skills_dir=claude_dir, gemini_config_dir=gemini_cfg, dry_run=False)
            self.assertEqual(res1["errors"], [])
            stamp = os.path.join(gemini_cfg, ".skills_sync_stamp")
            self.assertTrue(os.path.exists(stamp))

            # Modify SKILL.md inside subdir (parent dir mtime unchanged!) with unclosed frontmatter missing description
            with open(skill_md, "w", encoding="utf-8") as f:
                f.write("---\nname: good-skill\n")

            # dry_run=True MUST still detect the invalid file despite matching stamp
            res_dry = sync_claude_skills(claude_skills_dir=claude_dir, gemini_config_dir=gemini_cfg, dry_run=True)
            self.assertEqual(len(res_dry["errors"]), 1)

            # Adding a new subdir bumps dir_mtime and invalidates stamp cache
            new_skill = os.path.join(claude_dir, "added-skill")
            os.makedirs(new_skill)
            with open(os.path.join(new_skill, "SKILL.md"), "w", encoding="utf-8") as f:
                f.write("---\nname: added-skill\ndescription: New.\n---\n")
            res2 = sync_claude_skills(claude_skills_dir=claude_dir, gemini_config_dir=gemini_cfg, dry_run=False)
            self.assertEqual(res2["total_skills"], 2)

    def test_sanitize_skills_strips_leaks_and_preserves_whitelist(self):
        import re
        from scripts.sanitize_skills import export_sanitized_skills, sanitize_text, verify_skills_dir

        raw = (
            "Path /home/tester/secret/file and /run/media/tester/ML6/project/work "
            "plus Example Family Name and Tester Person Name.\n"
        )
        rules = [
            (re.compile(r"Example Family Name", re.I), "Mustermann"),
            (re.compile(r"Tester Person Name", re.I), "Dev User"),
            (re.compile(r"/run/media/[^/]+/ML[0-9]+/"), "~/projects/"),
            (re.compile(r"/home/[^/]+/"), "~/"),
        ]
        forbidden = [p for p, _ in rules]

        cleaned = sanitize_text(raw, "other-skill/SKILL.md", rules=rules)
        self.assertNotIn("Tester Person Name", cleaned)
        self.assertNotIn("Example Family Name", cleaned)
        self.assertNotIn("/home/tester", cleaned)
        self.assertIn("~/projects", cleaned)

        # Whitelisted StoryWriter files preserve Mustermann-mapped character names but strip paths & dev user
        sw_cleaned = sanitize_text(raw, "StoryWriterMind.json.txt", rules=rules)
        self.assertIn("Example Family Name", sw_cleaned)
        self.assertNotIn("/home/tester", sw_cleaned)
        self.assertNotIn("Tester Person Name", sw_cleaned)

        with tempfile.TemporaryDirectory() as tmp:
            src = os.path.join(tmp, "src")
            dst = os.path.join(tmp, "dst")
            os.makedirs(os.path.join(src, "demo"))
            with open(os.path.join(src, "demo", "SKILL.md"), "w") as f:
                f.write(raw)

            self.assertTrue(len(verify_skills_dir(src, forbidden_patterns=forbidden)) > 0)
            count = export_sanitized_skills(src, dst, rules=rules)
            self.assertEqual(count, 1)
            self.assertEqual(verify_skills_dir(dst, forbidden_patterns=forbidden), [])


if __name__ == "__main__":
    unittest.main()
