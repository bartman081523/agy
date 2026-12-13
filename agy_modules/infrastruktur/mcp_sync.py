"""Infrastructure Module: MCP Config & Antigravity History MCP Syncer
Automatically syncs Claude Code MCP servers (claude-history, rea) and ensures the
bundled antigravity-history MCP server is installed and registered in Antigravity.
"""
import importlib.util
import json
import os
import subprocess
import sys
from typing import Any, Dict, Optional

CLAUDE_CONFIG_PATH = os.path.expanduser("~/.claude.json")
AGY_GLOBAL_MCP_PATH = os.path.expanduser("~/.gemini/config/mcp_config.json")
REPO_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BUILTIN_HISTORY_MCP_DIR = os.path.join(REPO_DIR, "antigravity-history-mcp")
BUILTIN_HISTORY_MCP_RUNNER = os.path.join(BUILTIN_HISTORY_MCP_DIR, "run_server.sh")


def ensure_antigravity_history_mcp_ready(
    runner_path: str = BUILTIN_HISTORY_MCP_RUNNER,
    install_deps: bool = False,
) -> Dict[str, Any]:
    """Ensure the bundled antigravity-history MCP runner is executable and fastmcp is available."""
    if not os.path.isfile(runner_path):
        return {"status": "missing", "runner": runner_path}

    try:
        mode = os.stat(runner_path).st_mode
        if not (mode & 0o111):
            os.chmod(runner_path, mode | 0o755)
    except OSError:
        pass

    mcp_dir = os.path.dirname(runner_path)
    venv_dir = os.path.join(mcp_dir, "venv")
    venv_py = os.path.join(venv_dir, "bin", "python3")
    req_file = os.path.join(mcp_dir, "requirements.txt")

    if os.path.isfile(venv_py) and os.access(venv_py, os.X_OK):
        return {"status": "ready", "runtime": venv_py, "runner": runner_path}

    if importlib.util.find_spec("fastmcp") is not None:
        return {"status": "ready", "runtime": sys.executable, "runner": runner_path}

    if not install_deps:
        return {"status": "needs_deps", "runner": runner_path}

    try:
        subprocess.run([sys.executable, "-m", "venv", venv_dir], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=120)
        pip_cmd = [venv_py, "-m", "pip", "install", "--quiet", "--disable-pip-version-check"]
        if os.path.isfile(req_file):
            pip_cmd.extend(["-r", req_file])
        else:
            pip_cmd.append("fastmcp")
        subprocess.run(pip_cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=300)
        return {"status": "installed", "runtime": venv_py, "runner": runner_path}
    except Exception as e:
        return {"status": "error", "error": str(e), "runner": runner_path}


def _is_valid_command_entry(spec: Any) -> bool:
    if not isinstance(spec, dict):
        return False
    cmd = str(spec.get("command", "")).strip()
    if not cmd:
        return False
    if os.path.isabs(cmd):
        return os.path.exists(cmd)
    return True


def sync_mcp_servers(
    target_path: str = AGY_GLOBAL_MCP_PATH,
    register_builtin_history: bool = True,
    install_history_deps: bool = False,
) -> Dict[str, Any]:
    """Sync mcpServers from ~/.claude.json and register bundled antigravity-history MCP."""
    try:
        agy_mcps: Dict[str, Dict[str, Any]] = {}
        claude_exists = os.path.exists(CLAUDE_CONFIG_PATH)
        if claude_exists:
            with open(CLAUDE_CONFIG_PATH, "r", encoding="utf-8") as f:
                claude_data = json.load(f)
            claude_mcps = claude_data.get("mcpServers", {})
            for name, spec in claude_mcps.items():
                if not isinstance(spec, dict):
                    continue
                normalized = {}
                for key in ("command", "args", "env", "url"):
                    if key in spec:
                        normalized[key] = spec[key]
                agy_mcps[name] = normalized

        current: Dict[str, Any] = {}
        if os.path.exists(target_path):
            try:
                with open(target_path, "r", encoding="utf-8") as f:
                    loaded = json.load(f)
                if isinstance(loaded, dict):
                    current = loaded
            except Exception:
                current = {}

        existing_servers = current.get("mcpServers", {})
        if not isinstance(existing_servers, dict):
            existing_servers = {}

        history_state = None
        if register_builtin_history and os.path.isfile(BUILTIN_HISTORY_MCP_RUNNER):
            history_state = ensure_antigravity_history_mcp_ready(
                BUILTIN_HISTORY_MCP_RUNNER,
                install_deps=install_history_deps,
            )
            # Keep an existing valid antigravity-history command if present, otherwise register bundled runner
            existing_hist = agy_mcps.get("antigravity-history") or existing_servers.get("antigravity-history")
            if not _is_valid_command_entry(existing_hist):
                agy_mcps["antigravity-history"] = {"command": BUILTIN_HISTORY_MCP_RUNNER}
            elif "antigravity-history" not in agy_mcps and not _is_valid_command_entry(existing_servers.get("antigravity-history")):
                agy_mcps["antigravity-history"] = {"command": BUILTIN_HISTORY_MCP_RUNNER}

        if not agy_mcps:
            reason = "No ~/.claude.json" if not claude_exists else "No mcpServers in ~/.claude.json"
            return {"status": "skipped", "reason": reason}

        os.makedirs(os.path.dirname(os.path.abspath(target_path)), exist_ok=True)
        current["mcpServers"] = existing_servers
        current["mcpServers"].update(agy_mcps)

        with open(target_path, "w", encoding="utf-8") as f:
            json.dump(current, f, indent=2)

        result: Dict[str, Any] = {
            "status": "synced",
            "servers": list(current["mcpServers"].keys()),
            "target": target_path,
        }
        if history_state is not None:
            result["antigravity_history"] = history_state
        return result
    except Exception as e:
        return {"status": "error", "error": str(e)}


if __name__ == "__main__":
    install_deps = "--install-deps" in sys.argv[1:]
    quiet = "--quiet" in sys.argv[1:]
    res = sync_mcp_servers(install_history_deps=install_deps)
    if not quiet:
        print(json.dumps(res, indent=2))
    sys.exit(1 if res.get("status") == "error" else 0)
