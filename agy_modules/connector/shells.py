"""Subprocess shell manager, skill discovery, and MCP config helpers for agy-connector."""

from __future__ import annotations

import copy
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

from . import schema


_DEFAULT_SHELL_TIMEOUT = 300
_MAX_OUTPUT_PREVIEW = 65_536


class ShellManager:
    """Runs and tracks user-initiated `/api/shell` commands cleanly."""

    def __init__(self, tmp_dir: Optional[str] = None) -> None:
        self._base_dir = Path(tmp_dir or tempfile.gettempdir()) / "agy-connector-shells"
        self._lock = threading.RLock()
        self._entries: Dict[str, Dict[str, Any]] = {}
        self._procs: Dict[str, subprocess.Popen[bytes]] = {}

    def start(
        self,
        command: str,
        cwd: str,
        *,
        env: Optional[Dict[str, str]] = None,
        shell_bin: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        shell_id = f"sh_{uuid.uuid4().hex[:16]}"
        self._base_dir.mkdir(parents=True, exist_ok=True)
        out_path = self._base_dir / f"{shell_id}.log"
        chosen_shell = shell_bin or os.environ.get("SHELL") or shutil.which("bash") or "/bin/sh"
        work_dir = cwd if cwd and os.path.isdir(cwd) else os.path.expanduser("~")
        merged_env = dict(os.environ)
        if env:
            merged_env.update({str(k): str(v) for k, v in env.items()})
        started = schema.now_ms()
        entry = schema.shell_info(
            shell_id=shell_id,
            command=command,
            cwd=work_dir,
            status="running",
            started=started,
            file=str(out_path),
            shell=chosen_shell,
            metadata=metadata or {},
        )
        handle = open(out_path, "wb")
        try:
            proc = subprocess.Popen(
                [chosen_shell, "-c", command],
                cwd=work_dir,
                env=merged_env,
                stdout=handle,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        except Exception:
            handle.close()
            raise
        with self._lock:
            self._entries[shell_id] = entry
            self._procs[shell_id] = proc
        watcher = threading.Thread(
            target=self._watch_proc,
            args=(shell_id, proc, handle),
            daemon=True,
        )
        watcher.start()
        return copy.deepcopy(entry)

    def _watch_proc(
        self,
        shell_id: str,
        proc: subprocess.Popen[bytes],
        handle: Any,
    ) -> None:
        try:
            rc = proc.wait(timeout=_DEFAULT_SHELL_TIMEOUT)
            status = "exited"
        except subprocess.TimeoutExpired:
            try:
                proc.kill()
                rc = proc.wait(timeout=5)
            except Exception:
                rc = -9
            status = "timeout"
        finally:
            try:
                handle.close()
            except Exception:
                pass
        completed = schema.now_ms()
        with self._lock:
            entry = self._entries.get(shell_id)
            if entry is not None:
                if entry.get("status") != "killed":
                    entry["status"] = status
                entry["exitCode"] = int(rc)
                entry["time"]["completed"] = completed
            self._procs.pop(shell_id, None)

    def list(self, cwd: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            items = list(self._entries.values())
            if cwd:
                real_cwd = os.path.realpath(cwd)
                filtered = [item for item in items if os.path.realpath(item["cwd"]) == real_cwd]
                if filtered:
                    items = filtered
            items.sort(key=lambda item: item["time"]["started"], reverse=True)
            return copy.deepcopy(items)

    def get(self, shell_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            entry = self._entries.get(shell_id)
            return copy.deepcopy(entry) if entry is not None else None

    def output(self, shell_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            entry = self._entries.get(shell_id)
            if entry is None:
                return None
            out_path = entry.get("file") or ""
            status = entry.get("status", "exited")
            exit_code = entry.get("exitCode")
        text = ""
        truncated = False
        if out_path and os.path.isfile(out_path):
            try:
                data = Path(out_path).read_bytes()
                if len(data) > _MAX_OUTPUT_PREVIEW:
                    truncated = True
                    data = data[-_MAX_OUTPUT_PREVIEW:]
                text = data.decode("utf-8", errors="replace")
            except OSError:
                pass
        payload: Dict[str, Any] = {
            "id": shell_id,
            "status": status,
            "output": text,
            "truncated": truncated,
        }
        if exit_code is not None:
            payload["exitCode"] = exit_code
        return payload

    def kill(self, shell_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            entry = self._entries.get(shell_id)
            if entry is None:
                return None
            proc = self._procs.get(shell_id)
            entry["status"] = "killed"
        if proc is not None and proc.poll() is None:
            try:
                proc.terminate()
                proc.wait(timeout=2)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
        with self._lock:
            entry = self._entries.get(shell_id)
            if entry is not None:
                entry["time"].setdefault("completed", schema.now_ms())
                return copy.deepcopy(entry)
        return None


def _parse_skill_frontmatter(raw: str) -> tuple[Optional[str], Optional[str]]:
    if not raw.startswith("---"):
        return None, None
    lines = raw.splitlines()
    name: Optional[str] = None
    desc: Optional[str] = None
    for line in lines[1:]:
        if line.strip() == "---":
            break
        match = re.match(r"^(name|description)\s*:\s*(.+)$", line)
        if match:
            key, val = match.group(1), match.group(2).strip().strip("\"'")
            if key == "name":
                name = val
            elif key == "description":
                desc = val
    return name, desc


def discover_skills(skill_dirs: List[str]) -> List[Dict[str, Any]]:
    """Discover local ``SKILL.md`` entries from configured roots without duplicates."""
    seen: set[str] = set()
    skills: List[Dict[str, Any]] = []
    for base in skill_dirs:
        root = Path(base)
        if not root.is_dir():
            continue
        try:
            children = sorted(root.iterdir(), key=lambda p: p.name)
        except OSError:
            continue
        for child in children:
            if not child.is_dir():
                continue
            skill_file = child / "SKILL.md"
            if not skill_file.is_file():
                continue
            try:
                content = skill_file.read_text(encoding="utf-8", errors="replace")
            except OSError:
                continue
            fm_name, desc = _parse_skill_frontmatter(content)
            skill_id = fm_name or child.name
            if skill_id in seen:
                continue
            seen.add(skill_id)
            skills.append(
                schema.skill_info(
                    skill_id=skill_id,
                    name=fm_name or child.name,
                    path=str(child),
                    content=content,
                    description=desc,
                )
            )
    return skills


def read_skill_file(skill_dirs: List[str], skill_id: str, rel_path: str) -> Optional[str]:
    """Read a single UTF-8 file confined strictly inside a discovered skill dir."""
    if not rel_path or "\0" in rel_path:
        return None
    for item in discover_skills(skill_dirs):
        if item["id"] != skill_id:
            continue
        root = os.path.realpath(item["path"])
        target = os.path.realpath(os.path.join(root, rel_path))
        if target != root and not target.startswith(root + os.sep):
            return None
        if not os.path.isfile(target):
            return None
        try:
            return Path(target).read_text(encoding="utf-8", errors="replace")
        except OSError:
            return None
    return None


def load_mcp_entries(mcp_config_path: Optional[str]) -> List[Dict[str, Any]]:
    """Read configured MCP servers in OpenCode ``Mcp.Info`` shape."""
    if not mcp_config_path:
        return []
    path = Path(mcp_config_path)
    if not path.is_file():
        return []
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    servers = raw.get("mcpServers") if isinstance(raw, dict) else None
    if not isinstance(servers, dict):
        return []
    entries: List[Dict[str, Any]] = []
    for name in sorted(servers):
        cfg = servers[name]
        if not isinstance(cfg, dict):
            continue
        disabled = bool(cfg.get("disabled"))
        entry: Dict[str, Any] = {
            "name": name,
            "status": "disabled" if disabled else "connected",
            "type": "remote" if cfg.get("url") or cfg.get("serverUrl") else "local",
            "config": cfg,
            "tools": [],
            "resources": [],
        }
        entries.append(entry)
    return entries
