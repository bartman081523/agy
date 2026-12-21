#!/usr/bin/env python3
"""Sanitizes skills and prompts for public open-source distribution.

Scans and replaces:
  - Real personal names and family references (plain and URL-encoded)
  - Private LAN IPs, tunnels, and dynamic-DNS subdomains
  - Hardcoded absolute user paths (/run/media/<user>/..., /home/<user>/...)
  - Passwords and private API tokens

Private patterns are loaded from environment variables or a local, git-ignored
.env file (see example.env) — never hardcode personal values in this script.

Preserves:
  - Fictional names and narrative settings in StoryWriterMind / MindState / MindChat
"""

import json
import os
import re
import sys

STORYWRITER_WHITELIST = [
    "StoryWriterMind",
    "StoryWriterMind_v2",
    "MindChat",
    "MindChat_v2",
    "MindState",
    "EmotionalHumanMind",
]


def _load_dotenv(path: str) -> dict[str, str]:
    """Minimal .env loader (KEY=VALUE lines, ignores comments)."""
    values: dict[str, str] = {}
    if not os.path.isfile(path):
        return values
    with open(path, "r", encoding="utf-8", errors="ignore") as fh:
        for raw in fh:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            val = val.strip()
            if len(val) >= 2 and val[0] == val[-1] and val[0] in "\"'":
                val = val[1:-1]
            values[key.strip()] = val
    return values


def _load_pattern_list(name: str, dotenv: dict[str, str]) -> list[str]:
    raw = os.environ.get(name)
    if raw is None:
        raw = dotenv.get(name, "")
    if not raw:
        return []
    stripped = raw.strip()
    try:
        parsed = json.loads(stripped)
        if isinstance(parsed, list):
            return [str(p) for p in parsed if str(p)]
    except json.JSONDecodeError:
        pass
    # Backwards-compatible fallback: single regex string.
    return [stripped]


def _build_rules(dotenv: dict[str, str]):
    """Return (sanitization_rules, forbidden_patterns) built from env patterns."""
    password_patterns = _load_pattern_list("SANITIZE_PASSWORD_PATTERNS", dotenv)
    name_patterns = _load_pattern_list("SANITIZE_NAME_PATTERNS", dotenv)
    dev_user_patterns = _load_pattern_list("SANITIZE_DEV_USER_PATTERNS", dotenv)
    email_patterns = _load_pattern_list("SANITIZE_EMAIL_PATTERNS", dotenv)
    host_patterns = _load_pattern_list("SANITIZE_HOST_PATTERNS", dotenv)

    rules = []
    # 1. Passwords (strict safeguard)
    for pat in password_patterns:
        rules.append((re.compile(pat, re.IGNORECASE), "REDACTED_PASSWORD"))
    # 2. Family/personal names (replaced with Mustermann placeholders; skipped for StoryWriter files)
    for pat in name_patterns:
        rules.append((re.compile(pat, re.IGNORECASE), "Mustermann"))
    # 3. Developer's own name (always redacted, even in StoryWriter files)
    for pat in dev_user_patterns:
        rules.append((re.compile(pat, re.IGNORECASE), "Dev User"))
    # 4. Email addresses
    for pat in email_patterns:
        rules.append((re.compile(pat, re.IGNORECASE), "user@example.com"))
    # 5. Private hosts, tunnels & domains
    for pat in host_patterns:
        rules.append((re.compile(pat, re.IGNORECASE), "https://api.example.com"))
    rules.extend([
        (re.compile(r"\bDuckDNS\b", re.I), "CloudAPI"),
        (re.compile(r"\bngrok\b", re.I), "TunnelAPI"),
    ])
    # 4. User and volume paths (generic — no personal usernames hardcoded)
    rules.extend([
        (re.compile(r"/run/media/[^/]+/ML[0-9]/prompts-bartman/prompts/universal/"), "~/.gemini/antigravity-cli/prompts/universal/"),
        (re.compile(r"/run/media/[^/]+/ML[0-9]/prompts-bartman/prompts/"), "~/.gemini/antigravity-cli/prompts/"),
        (re.compile(r"/run/media/[^/]+/ML[0-9]/"), "~/projects/"),
        (re.compile(r"/home/[^/]+/\.claude/skills/"), "~/.gemini/antigravity-cli/skills/"),
        (re.compile(r"/home/[^/]+/"), "~/"),
    ])

    forbidden = [rule[0] for rule in rules if rule[1] in ("REDACTED_PASSWORD", "user@example.com")]
    forbidden.extend(
        rule[0]
        for rule in rules[
            : len(password_patterns)
            + len(name_patterns)
            + len(dev_user_patterns)
            + len(email_patterns)
            + len(host_patterns)
        ]
    )
    # deduplicate by pattern string while preserving order
    seen = set()
    forbidden_unique = []
    for pat in forbidden:
        if pat.pattern not in seen:
            seen.add(pat.pattern)
            forbidden_unique.append(pat)
    return rules, forbidden_unique


_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_DOTENV = _load_dotenv(os.path.join(_REPO_ROOT, ".env"))
SANITIZATION_RULES, FORBIDDEN_PATTERNS = _build_rules(_DOTENV)

# Keep module-level alias for callers that import it directly.
SANITIZATION_TEXT_RULES = SANITIZATION_RULES


def sanitize_text(text: str, filename: str, rules=None) -> str:
    active_rules = SANITIZATION_RULES if rules is None else rules
    is_story = any(w in filename for w in STORYWRITER_WHITELIST)
    result = text
    for pattern, replacement in active_rules:
        if is_story and "Mustermann" in replacement:
            continue
        result = pattern.sub(replacement, result)
    return result


def export_sanitized_skills(src_dir: str, dst_dir: str, rules=None) -> int:
    os.makedirs(dst_dir, exist_ok=True)
    count = 0
    for root, dirs, files in os.walk(src_dir):
        if ".git" in root or "__pycache__" in root:
            continue
        rel_dir = os.path.relpath(root, src_dir)
        target_dir = os.path.join(dst_dir, rel_dir)
        os.makedirs(target_dir, exist_ok=True)
        for f in files:
            if f.endswith(".pyc"):
                continue
            src_file = os.path.join(root, f)
            dst_file = os.path.join(target_dir, f)
            try:
                with open(src_file, "r", encoding="utf-8", errors="ignore") as rfh:
                    content = rfh.read()
                clean = sanitize_text(content, f, rules=rules)
                with open(dst_file, "w", encoding="utf-8") as wfh:
                    wfh.write(clean)
                count += 1
            except Exception as e:
                print(f"Skipping {src_file}: {e}", file=sys.stderr)
    return count


def verify_skills_dir(target_dir: str, forbidden_patterns=None) -> list[str]:
    """Scans all files in target_dir for potential sensitive leaks."""
    leaks = []
    patterns = FORBIDDEN_PATTERNS if forbidden_patterns is None else forbidden_patterns
    for root, dirs, files in os.walk(target_dir):
        if ".git" in root or "__pycache__" in root:
            continue
        for f in files:
            if f.endswith(".pyc") or f == "sanitize_skills.py":
                continue
            if any(w in f for w in STORYWRITER_WHITELIST):
                continue
            path = os.path.join(root, f)
            try:
                with open(path, "r", encoding="utf-8", errors="ignore") as rfh:
                    content = rfh.read()
                for pat in patterns:
                    matches = pat.findall(content)
                    if matches:
                        leaks.append(f"{path}: matched sensitive pattern ({len(matches)} occurrences)")
            except Exception as e:
                leaks.append(f"{path}: read error {e}")
    return leaks


if __name__ == "__main__":
    if "--verify-only" in sys.argv:
        idx = sys.argv.index("--verify-only")
        check_dir = (
            os.path.join(_REPO_ROOT, "skills") if idx + 1 >= len(sys.argv) else sys.argv[idx + 1]
        )
        print(f"Verifying {check_dir} for privacy leaks ...")
        leaks = verify_skills_dir(check_dir)
        if leaks:
            print(f"FAILED: Found {len(leaks)} potential leaks:")
            for l in leaks:
                print(f"  {l}")
            sys.exit(1)
        print("PASS: 0 leaks found.")
        sys.exit(0)

    src = os.path.expanduser("~/.claude/skills")
    dst = os.path.join(_REPO_ROOT, "skills")
    print(f"Sanitizing skills from {src} to {dst} ...")
    n = export_sanitized_skills(src, dst)
    print(f"Successfully sanitized and exported {n} skill files.")
