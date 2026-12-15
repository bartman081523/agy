"""Persistent local metadata store for agy-connector.

Antigravity's own ``conversation_summaries.db`` is kept strictly read-only to
avoid SQLite lock contention with a running ``agy`` process. Any OpenCode state
that does not live inside Antigravity's per-conversation database — registered
projects and worktrees, session title overrides, archive/delete flags, forks,
metadata, per-session environment/agent/model/instructions, config patches,
forms, permissions, and write-only secrets — is stored atomically in JSON files
under ``state_dir``.
"""

from __future__ import annotations

import copy
import hashlib
import json
import os
import re
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

from .pairing import DEFAULT_STATE_DIR


SECRET_NAME_RE = re.compile(r"^[A-Z_][A-Z0-9_]*$")
DEFAULT_CONV_DIR = Path.home() / ".gemini" / "antigravity-cli" / "conversations"

DEFAULT_FLAGS: Dict[str, bool] = {
    "full_codemode": False,
    "mcp_apps": True,
    "env_secrets": True,
    "sidebar_multi_select": True,
}


def now_ms() -> int:
    """Return current Unix epoch timestamp in milliseconds."""
    return int(time.time() * 1000)


def project_id_for(directory: str) -> str:
    """Compute a deterministic project ID matching server._project_id_for."""
    cleaned = directory.rstrip("/") or "/"
    digest = hashlib.sha1(cleaned.encode("utf-8")).hexdigest()
    return digest[:16]


def bare_conversation_id(session_id_or_cid: str) -> str:
    """Strip an optional ``ses_`` prefix from a session identifier."""
    value = str(session_id_or_cid or "").strip()
    if value.startswith("ses_"):
        return value[4:]
    return value


def resolve_meta_dir(
    state_dir: Optional[str],
    conv_dir: Optional[str],
) -> Path:
    """Choose the persistence directory without polluting live user state in tests."""
    if state_dir:
        return Path(state_dir)
    if conv_dir and Path(conv_dir).resolve() != DEFAULT_CONV_DIR.resolve():
        return Path(conv_dir).parent
    return DEFAULT_STATE_DIR


def _read_json_file(path: Path, default: Dict[str, Any]) -> Dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return data
    except (FileNotFoundError, OSError, json.JSONDecodeError):
        pass
    return copy.deepcopy(default)


def _write_json_file(path: Path, data: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".tmp-", suffix=".json", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(data, handle, indent=2, sort_keys=True)
            handle.write("\n")
        os.chmod(tmp_name, 0o600)
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _empty_meta() -> Dict[str, Any]:
    return {
        "version": 1,
        "sessions": {},
        "projects": {},
        "config": {},
        "forms": {},
        "permissions": {},
        "saved_permissions": {},
    }


def _empty_secrets() -> Dict[str, Any]:
    return {"version": 1, "entries": {}}


class ConnectorMetaStore:
    """Thread-safe atomic JSON store for connector-side OpenCode metadata."""

    def __init__(self, directory: Optional[Path] = None) -> None:
        self.directory = Path(directory) if directory else DEFAULT_STATE_DIR
        self.meta_path = self.directory / "connector-meta.json"
        self.secrets_path = self.directory / "connector-secrets.json"
        self._lock = threading.RLock()
        self._meta: Dict[str, Any] = _read_json_file(self.meta_path, _empty_meta())
        self._secrets: Dict[str, Any] = _read_json_file(self.secrets_path, _empty_secrets())
        self._ensure_buckets()

    def _ensure_buckets(self) -> None:
        base = _empty_meta()
        for key, default in base.items():
            if key not in self._meta or (isinstance(default, dict) and not isinstance(self._meta[key], dict)):
                self._meta[key] = copy.deepcopy(default)
        if not isinstance(self._secrets.get("entries"), dict):
            self._secrets["entries"] = {}

    def _save_meta(self) -> None:
        _write_json_file(self.meta_path, self._meta)

    def _save_secrets(self) -> None:
        _write_json_file(self.secrets_path, self._secrets)

    # -- Sessions --------------------------------------------------------

    def get_session(self, session_id_or_cid: str) -> Dict[str, Any]:
        cid = bare_conversation_id(session_id_or_cid)
        with self._lock:
            entry = self._meta["sessions"].get(cid)
            return copy.deepcopy(entry) if isinstance(entry, dict) else {}

    def all_sessions(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(self._meta["sessions"])

    def update_session(self, session_id_or_cid: str, **fields: Any) -> Dict[str, Any]:
        cid = bare_conversation_id(session_id_or_cid)
        with self._lock:
            entry = self._meta["sessions"].setdefault(cid, {})
            for key, value in fields.items():
                if value is _UNSET:
                    continue
                if value is None:
                    entry.pop(key, None)
                else:
                    entry[key] = copy.deepcopy(value)
            entry["updated_ms"] = now_ms()
            self._save_meta()
            return copy.deepcopy(entry)

    def set_session_fields(self, session_id_or_cid: str, updates: Dict[str, Any]) -> Dict[str, Any]:
        """Apply dict updates where ``None`` values explicitly remove keys."""
        cid = bare_conversation_id(session_id_or_cid)
        with self._lock:
            entry = self._meta["sessions"].setdefault(cid, {})
            for key, value in updates.items():
                if value is None:
                    entry.pop(key, None)
                else:
                    entry[key] = copy.deepcopy(value)
            entry["updated_ms"] = now_ms()
            self._save_meta()
            return copy.deepcopy(entry)

    def is_deleted(self, session_id_or_cid: str) -> bool:
        cid = bare_conversation_id(session_id_or_cid)
        with self._lock:
            return bool(self._meta["sessions"].get(cid, {}).get("deleted"))

    def record_user_idx_bindings(
        self,
        session_id_or_cid: str,
        conversation: str,
        bindings: Dict[int, str],
        remove_from: Optional[int] = None,
    ) -> None:
        """Persist client message ID -> Antigravity step idx bindings.

        App prompts carry client-generated IDs (`SessionMessage.ID.create()`),
        while the transcript is rebuilt from SQLite step indexes. Keeping the
        mapping on disk lets a revert boundary resolve to the same message ID
        after the connector service restarts.
        """
        cid = bare_conversation_id(session_id_or_cid)
        if not conversation:
            return
        with self._lock:
            entry = self._meta["sessions"].setdefault(cid, {})
            mapping = entry.get("user_idx_ids")
            if not isinstance(mapping, dict):
                mapping = {}
            conv_map = mapping.get(conversation)
            if not isinstance(conv_map, dict):
                conv_map = {}
            for idx, msg_id in (bindings or {}).items():
                if isinstance(msg_id, str) and msg_id:
                    try:
                        conv_map[str(int(idx))] = msg_id
                    except (TypeError, ValueError):
                        continue
            if remove_from is not None:
                for key in list(conv_map):
                    try:
                        if int(key) >= int(remove_from):
                            conv_map.pop(key, None)
                    except (TypeError, ValueError):
                        conv_map.pop(key, None)
            if conv_map:
                mapping[conversation] = conv_map
            else:
                mapping.pop(conversation, None)
            if mapping:
                entry["user_idx_ids"] = mapping
            else:
                entry.pop("user_idx_ids", None)
            entry["updated_ms"] = now_ms()
            self._save_meta()

    def mark_deleted(self, session_id_or_cid: str) -> None:
        self.set_session_fields(session_id_or_cid, {"deleted": True})

    def set_metadata_keys(self, session_id_or_cid: str, patch: Dict[str, Any]) -> Dict[str, Any]:
        cid = bare_conversation_id(session_id_or_cid)
        with self._lock:
            entry = self._meta["sessions"].setdefault(cid, {})
            meta = dict(entry.get("metadata") or {})
            for key, value in patch.items():
                if value is None:
                    meta.pop(key, None)
                else:
                    meta[key] = value
            entry["metadata"] = meta
            entry["updated_ms"] = now_ms()
            self._save_meta()
            return copy.deepcopy(meta)

    def update_environment(
        self,
        session_id_or_cid: str,
        *,
        replace: Optional[Dict[str, Optional[str]]] = None,
        set_vars: Optional[Dict[str, str]] = None,
        unset_keys: Optional[List[str]] = None,
    ) -> Dict[str, str]:
        cid = bare_conversation_id(session_id_or_cid)
        with self._lock:
            entry = self._meta["sessions"].setdefault(cid, {})
            if replace is not None:
                env = {str(k): str(v) for k, v in replace.items() if v is not None}
            else:
                env = dict(entry.get("environment") or {})
                for key, val in (set_vars or {}).items():
                    if val is None:
                        env.pop(str(key), None)
                    else:
                        env[str(key)] = str(val)
                for key in unset_keys or []:
                    env.pop(str(key), None)
            entry["environment"] = env
            entry["updated_ms"] = now_ms()
            self._save_meta()
            return dict(env)

    def session_environment(self, session_id_or_cid: str) -> Dict[str, str]:
        cid = bare_conversation_id(session_id_or_cid)
        with self._lock:
            return dict(self._meta["sessions"].get(cid, {}).get("environment") or {})

    # -- Projects & Worktrees --------------------------------------------

    def register_project(
        self,
        directory: str,
        *,
        worktree: Optional[str] = None,
        name: Optional[str] = None,
        vcs: Optional[str] = None,
        sandbox: Optional[str] = None,
        project_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Register or update a project keyed by its canonical root directory."""
        root = os.path.abspath(worktree or directory)
        pid = project_id or project_id_for(root)
        ts = now_ms()
        with self._lock:
            existing = self._meta["projects"].get(pid)
            if isinstance(existing, dict):
                record = copy.deepcopy(existing)
                record["canonical"] = root
                record.pop("worktree", None)
                if name:
                    record["name"] = name
                if vcs is not None:
                    record["vcs"] = vcs
                sandboxes = list(record.get("sandboxes") or [])
                if sandbox:
                    sb = os.path.abspath(sandbox)
                    if sb != root and sb not in sandboxes:
                        sandboxes.append(sb)
                record["sandboxes"] = sandboxes
                time_block = dict(record.get("time") or {})
                time_block.setdefault("created", ts)
                time_block["updated"] = ts
                time_block["active"] = ts
                record["time"] = time_block
            else:
                sandboxes = []
                if sandbox:
                    sb = os.path.abspath(sandbox)
                    if sb != root:
                        sandboxes.append(sb)
                record = {
                    "id": pid,
                    "canonical": root,
                    "name": name or (os.path.basename(root) or root),
                    "sandboxes": sandboxes,
                    "time": {"created": ts, "updated": ts, "active": ts},
                }
                if vcs:
                    record["vcs"] = vcs
            self._meta["projects"][pid] = record
            self._save_meta()
            return copy.deepcopy(record)

    def list_projects(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [copy.deepcopy(p) for p in self._meta["projects"].values() if isinstance(p, dict)]

    def get_project(self, project_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            record = self._meta["projects"].get(project_id)
            return copy.deepcopy(record) if isinstance(record, dict) else None

    def update_project(self, project_id: str, patch: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        with self._lock:
            record = self._meta["projects"].get(project_id)
            if not isinstance(record, dict):
                return None
            if "name" in patch:
                record["name"] = patch["name"]
            if "icon" in patch and isinstance(patch["icon"], dict):
                icon = dict(record.get("icon") or {})
                icon.update(patch["icon"])
                record["icon"] = icon
            if "commands" in patch and isinstance(patch["commands"], dict):
                cmds = dict(record.get("commands") or {})
                cmds.update(patch["commands"])
                record["commands"] = cmds
            if "vcs" in patch:
                record["vcs"] = patch["vcs"]
            time_block = dict(record.get("time") or {})
            time_block.setdefault("created", now_ms())
            ts_now = now_ms()
            time_block["updated"] = ts_now
            time_block["active"] = ts_now
            record["time"] = time_block
            self._meta["projects"][project_id] = record
            self._save_meta()
            return copy.deepcopy(record)

    def add_sandbox(self, project_id: str, directory: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            record = self._meta["projects"].get(project_id)
            if not isinstance(record, dict):
                return None
            target = os.path.realpath(directory)
            sandboxes = list(record.get("sandboxes") or [])
            if target != os.path.realpath(record.get("worktree", "")) and target not in sandboxes:
                sandboxes.append(target)
            record["sandboxes"] = sandboxes
            record.setdefault("time", {})["updated"] = now_ms()
            self._save_meta()
            return copy.deepcopy(record)

    def remove_sandbox(self, project_id: str, directory: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            record = self._meta["projects"].get(project_id)
            if not isinstance(record, dict):
                return None
            target = os.path.realpath(directory)
            record["sandboxes"] = [
                sb for sb in (record.get("sandboxes") or [])
                if os.path.realpath(sb) != target
            ]
            record.setdefault("time", {})["updated"] = now_ms()
            self._save_meta()
            return copy.deepcopy(record)

    # -- Config & Flags --------------------------------------------------

    def get_config(self) -> Dict[str, Any]:
        with self._lock:
            return copy.deepcopy(self._meta["config"])

    def update_config(self, patch: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            _deep_merge(self._meta["config"], patch)
            self._save_meta()
            return copy.deepcopy(self._meta["config"])

    def flags(self) -> Dict[str, bool]:
        with self._lock:
            result = dict(DEFAULT_FLAGS)
            exp = self._meta["config"].get("experimental")
            if isinstance(exp, dict):
                for key in DEFAULT_FLAGS:
                    if isinstance(exp.get(key), bool):
                        result[key] = exp[key]
            return result

    # -- Permissions & Forms ---------------------------------------------

    def list_permissions(self, session_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            items = list(self._meta["permissions"].values())
            if session_id is not None:
                items = [item for item in items if item.get("sessionID") == session_id]
            return copy.deepcopy(items)

    def get_permission(self, request_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            item = self._meta["permissions"].get(request_id)
            return copy.deepcopy(item) if isinstance(item, dict) else None

    def create_permission(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        rid = str(payload.get("id") or f"per_{uuid.uuid4().hex[:16]}")
        record = copy.deepcopy(payload)
        record["id"] = rid
        record.setdefault("created", now_ms())
        with self._lock:
            self._meta["permissions"][rid] = record
            self._save_meta()
            return copy.deepcopy(record)

    def remove_permission(self, request_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            removed = self._meta["permissions"].pop(request_id, None)
            if removed is not None:
                self._save_meta()
            return copy.deepcopy(removed) if isinstance(removed, dict) else None

    def list_saved_permissions(self) -> List[Dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(list(self._meta["saved_permissions"].values()))

    def add_saved_permission(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        spid = str(payload.get("id") or f"pers_{uuid.uuid4().hex[:16]}")
        record = copy.deepcopy(payload)
        record["id"] = spid
        record.setdefault("created", now_ms())
        with self._lock:
            self._meta["saved_permissions"][spid] = record
            self._save_meta()
            return copy.deepcopy(record)

    def remove_saved_permission(self, saved_id: str) -> bool:
        with self._lock:
            existed = self._meta["saved_permissions"].pop(saved_id, None) is not None
            if existed:
                self._save_meta()
            return existed

    def list_forms(self, session_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._lock:
            items = list(self._meta["forms"].values())
            if session_id is not None:
                items = [item for item in items if item.get("sessionID") == session_id]
            return copy.deepcopy(items)

    def get_form(self, form_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            item = self._meta["forms"].get(form_id)
            return copy.deepcopy(item) if isinstance(item, dict) else None

    def save_form(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        fid = str(payload.get("id") or f"frm_{uuid.uuid4().hex[:16]}")
        record = copy.deepcopy(payload)
        record["id"] = fid
        with self._lock:
            self._meta["forms"][fid] = record
            self._save_meta()
            return copy.deepcopy(record)

    def remove_form(self, form_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            removed = self._meta["forms"].pop(form_id, None)
            if removed is not None:
                self._save_meta()
            return copy.deepcopy(removed) if isinstance(removed, dict) else None

    # -- Write-only Secrets ----------------------------------------------

    def list_secrets(
        self,
        *,
        scope: Optional[str] = None,
        project_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        with self._lock:
            summaries: List[Dict[str, Any]] = []
            for entry in self._secrets["entries"].values():
                if not isinstance(entry, dict):
                    continue
                if scope and entry.get("scope") != scope:
                    continue
                if project_id and entry.get("projectID") != project_id:
                    continue
                summaries.append(_secret_summary(entry))
            summaries.sort(key=lambda item: (item["scope"], item["name"]))
            return summaries

    def set_secret(
        self,
        *,
        name: str,
        value: str,
        scope: str,
        project_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        if not SECRET_NAME_RE.match(name or ""):
            raise ValueError(f"Invalid secret name: {name!r}")
        if not value or "\0" in value:
            raise ValueError("Secret value must be non-empty and free of NUL bytes")
        if scope not in ("global", "project"):
            raise ValueError(f"Invalid secret scope: {scope!r}")
        if scope == "project" and not project_id:
            raise ValueError("projectID is required when scope is 'project'")
        key = f"{scope}:{project_id or ''}:{name}"
        ts = now_ms()
        with self._lock:
            existing = self._secrets["entries"].get(key)
            sid = existing["id"] if isinstance(existing, dict) else f"sec_{uuid.uuid4().hex[:16]}"
            created = existing["timeCreated"] if isinstance(existing, dict) else ts
            record = {
                "id": sid,
                "name": name,
                "value": value,
                "scope": scope,
                "timeCreated": created,
                "timeUpdated": ts,
            }
            if scope == "project" and project_id:
                record["projectID"] = project_id
            self._secrets["entries"][key] = record
            self._save_secrets()
            return _secret_summary(record)

    def remove_secret(
        self,
        *,
        name: str,
        scope: str,
        project_id: Optional[str] = None,
    ) -> bool:
        key = f"{scope}:{project_id or ''}:{name}"
        with self._lock:
            existed = self._secrets["entries"].pop(key, None) is not None
            if existed:
                self._save_secrets()
            return existed

    def resolved_secrets_env(self, project_id: Optional[str] = None) -> Dict[str, str]:
        """Inject stored secrets into connector-launched subprocess environments."""
        env: Dict[str, str] = {}
        with self._lock:
            for entry in self._secrets["entries"].values():
                if not isinstance(entry, dict):
                    continue
                if entry.get("scope") == "global":
                    env[entry["name"]] = entry["value"]
            if project_id:
                for entry in self._secrets["entries"].values():
                    if isinstance(entry, dict) and entry.get("scope") == "project" and entry.get("projectID") == project_id:
                        env[entry["name"]] = entry["value"]
        return env


_UNSET = object()


def _secret_summary(entry: Dict[str, Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {
        "id": entry["id"],
        "name": entry["name"],
        "scope": entry["scope"],
        "timeCreated": entry["timeCreated"],
        "timeUpdated": entry["timeUpdated"],
    }
    if entry.get("projectID"):
        out["projectID"] = entry["projectID"]
    return out


def _deep_merge(target: Dict[str, Any], patch: Dict[str, Any]) -> None:
    for key, value in patch.items():
        if value is None:
            target.pop(key, None)
        elif isinstance(value, dict) and isinstance(target.get(key), dict):
            _deep_merge(target[key], value)
        else:
            target[key] = copy.deepcopy(value)
