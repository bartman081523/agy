"""The OpenCode App wire contract, served from Antigravity.

Standard library only: `http.server` for HTTP, `ThreadingHTTPServer` so a
long-lived SSE subscriber cannot block a request. No Node, no Bun, no OpenCode.

Endpoints (see `schema` for the verified contract):

    GET  /api/info                          GET  /api/mcp
    GET  /api/session                       GET  /api/project
    POST /api/session                       PATCH /api/project/<id>
    GET  /api/session/<id>                  GET  /api/location
    PATCH /api/session/<id>                 POST /api/location/reload
    DELETE /api/session/<id>                GET  /api/agent
    GET  /api/session/<id>/message          GET  /api/config
    GET  /api/session/<id>/message/<msg>    GET  /api/config/shell
    POST /api/session/<id>/prompt           GET  /api/vcs
    GET  /api/session/<id>/inbox            GET  /api/vcs/status
    POST /api/session/<id>/interrupt        GET  /api/vcs/branch
    POST /api/session/<id>/revert/stage     GET  /api/vcs/diff
    GET  /api/session/<id>/diff             GET  /api/credential
    GET  /api/session/<id>/permission       POST /api/credential
    GET  /api/session/active                GET  /api/event
    POST /api/pair                          GET  /auth/connect/<code>

Auth
----
HTTP Basic with any username, a bearer token, or a session cookie — each
carrying either the configured password or a session token the pairing flow
issued. With no password configured the server is open, which is only safe on
loopback; the CLI refuses to bind a non-loopback address without one.

Pairing
-------
`POST /api/pair` issues a single-use code; `GET /auth/connect/<code>` redeems
it for a session token, which the App then stores in place of the password.
Rotating the password revokes every token at once.

Service-First & Writes
----------------------
`agy-connector.service` owns the prompt queue, execution, watchers and session
state without requiring an open TUI; a terminal only attaches through the
optional local UNIX-socket bridge (`tui_bridge`). Antigravity databases are
opened read-only. `POST /api/session/<id>/prompt` runs `agy --print` in the
conversation for existing sessions, omits `--conversation` for a brand-new App
session and binds the created conversation ID to the stable App session ID;
if no database appears, a fallback transcript is kept in the metadata store.
Peer-forwarded session calls support listing, reading, and continuation across
paired instances (with a hop header to prevent loops).
"""
from __future__ import annotations

import base64
import copy
from dataclasses import dataclass, field
import email.utils
import hashlib
import hmac
import json
import mimetypes
import os
from pathlib import Path
import queue
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import parse_qs, quote, unquote, urlparse


def URL_HOST(url: str) -> str:
    return urlparse(url).hostname or url

from . import accounts_catalog, attachments as attachment_store, history_search, schema, tui_bridge
from .attachments import (
    AttachmentError,
    MAX_PROMPT_BODY_BYTES,
    MAX_UPLOAD_BYTES,
)
from .lan import PEER_HOP_HEADER, Peer, PeerRegistry, PeerStore
from .meta_store import (
    DEFAULT_CONV_DIR,
    ConnectorMetaStore,
    bare_conversation_id,
    resolve_meta_dir,
)
from .pairing import (
    DEFAULT_STATE_DIR,
    CredentialStore,
    PairingStore,
    SESSION_TTL_SECONDS,
    issue_session,
    resolve_password,
    stored_endpoint,
    verify_session,
)
from .shells import ShellManager, discover_skills, load_mcp_entries, read_skill_file
from .sources import AntigravitySource, ConversationMeta

DEFAULT_PORT = 47800

# Event names the App subscribes to; a subscription filter arrives as
# ?types=server.connected&types=session.* in the query string.
EVENT_CONNECTED = "server.connected"

# The App reads this cookie name from the pairing redirect. It is the one
# opencode derives from the host, kept fixed here because the connector
# serves one address per process.
SESSION_COOKIE = "opencode_session"

_REAL_AGY_EXECUTABLES = frozenset({
    "agy",
    "agy-full",
    "agy-modular",
    "agy-epistemic",
    "agy-symbolic",
    "agy-socratic",
    "agy-symcomp",
    "agy-symbolic-epistemic",
    "agy-infrastruktur",
})


def _should_use_stream_json(agy_cmd: Optional[List[str]]) -> bool:
    """Enable multi-turn `--input-format stream-json` for real `agy` binaries."""
    mode = os.environ.get("AGY_CONNECTOR_STREAM_JSON", "").strip().lower()
    if mode in ("0", "false", "no", "off"):
        return False
    if mode in ("1", "true", "yes", "on"):
        return True
    if not agy_cmd:
        return False
    return os.path.basename(str(agy_cmd[0])) in _REAL_AGY_EXECUTABLES


def default_version() -> str:
    """The version this checkout is, read from `VERSION` next to the package.

    Hard-coding it meant a running connector kept reporting an old version
    after an update, which made a fixed build look broken.
    """
    here = os.path.dirname(os.path.abspath(__file__))
    for candidate in (os.path.join(here, "..", "..", "VERSION"),
                      os.path.join(here, "..", "VERSION")):
        try:
            with open(os.path.normpath(candidate), "r", encoding="utf-8") as handle:
                value = handle.read().strip()
            if value:
                return value
        except OSError:
            continue
    return "0.0.0"


class EventBus:
    """Fan-out of SSE frames to every connected subscriber."""

    def __init__(self) -> None:
        self._subscribers: List[Tuple["queue.Queue[str]", Optional[List[str]]]] = []
        self._lock = threading.Lock()
        self._seq = 0

    def subscribe(self, types: Optional[List[str]] = None) -> "queue.Queue[str]":
        channel: "queue.Queue[str]" = queue.Queue(maxsize=2048)
        with self._lock:
            self._subscribers.append((channel, types))
        return channel

    def unsubscribe(self, channel: "queue.Queue[str]") -> None:
        with self._lock:
            self._subscribers = [(c, t) for c, t in self._subscribers if c is not channel]

    def _matches(self, types: Optional[List[str]], event_type: str) -> bool:
        if not types:
            return True
        for wanted in types:
            if wanted == event_type:
                return True
            if wanted.endswith("*") and event_type.startswith(wanted[:-1]):
                return True
        return False

    def publish(self, event_type: str, data: Dict[str, Any]) -> None:
        with self._lock:
            self._seq += 1
            event_id = f"evt_{self._seq}"
            targets = list(self._subscribers)
        frame = schema.sse_frame(event_type, data, event_id)
        for channel, types in targets:
            if not self._matches(types, event_type):
                continue
            try:
                channel.put_nowait(frame)
            except queue.Full:
                # A slow consumer is dropped rather than blocking the server;
                # the App reconnects and re-reads, exactly as with opencode.
                pass


def _first_directory(workspace: str) -> str:
    """`workspace_uris` holds a JSON array of `file://` URIs; take the root.

    The column is a JSON list, not a single path: `["file:///run/media/..."]`.
    Reading it as a plain string put the brackets into `location.directory`,
    which the App then failed to resolve.
    """
    if not workspace:
        return ""
    text = workspace.strip()
    candidates: List[str] = []
    if text.startswith("["):
        try:
            parsed = json.loads(text)
            if isinstance(parsed, list):
                candidates = [str(entry) for entry in parsed if entry]
        except Exception:
            candidates = []
    if not candidates:
        candidates = [part.strip() for part in text.split(",") if part.strip()]

    for candidate in candidates:
        if candidate.startswith("file://"):
            path = unquote(urlparse(candidate).path)
            if path:
                return path
        elif candidate.startswith("/"):
            return candidate
    return ""


def _project_id_for(directory: str) -> str:
    """Stable project id from a directory path.

    OpenCode derives a project id from the repository root; the connector
    hashes the path cleanly so project IDs are stable across restarts.
    """
    cleaned = directory.rstrip("/") or "/"
    digest = hashlib.sha1(cleaned.encode("utf-8")).hexdigest()
    return digest[:16]


_PLACEHOLDER_PROJECT_IDS = frozenset({
    "",
    "antigravity",
    "default",
    "default-cli-project",
    "global",
    "outside-of-project",
})


def _is_placeholder_project_id(project_id: Any) -> bool:
    return str(project_id or "").strip().lower() in _PLACEHOLDER_PROJECT_IDS


def _canonical_project_id(directory: str, *candidates: Any) -> str:
    """Choose a real per-folder project ID, never Antigravity's placeholder.

    Every live summary row carries ``default-cli-project`` regardless of the
    workspace directory, so trusting that column collapses all conversations
    into one project named after whichever folder was seen last. Prefer an
    explicit non-placeholder override; otherwise hash the actual directory.
    """
    for candidate in candidates:
        if isinstance(candidate, str) and not _is_placeholder_project_id(candidate):
            return candidate.strip()
    cleaned = (directory or "").strip()
    if cleaned:
        return _project_id_for(cleaned)
    return "default"


def _query_directory(query: Dict[str, List[str]]) -> Optional[str]:
    """Read ``location[directory]`` (OpenCode App deepObject) or ``directory``."""
    raw = (query.get("location[directory]") or query.get("directory") or [None])[0]
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    return None


def _fork_title(value: Optional[str]) -> Optional[str]:
    """Increment fork suffix cleanly matching OpenCode's SessionProjector."""
    if value is None:
        return None
    text = value.strip()
    if not text:
        return None
    match = re.match(r"^(.+) \(fork #(\d+)\)$", text)
    if match:
        return f"{match.group(1)} (fork #{int(match.group(2)) + 1})"
    return f"{text} (fork #1)"


@dataclass
class _ActiveRun:
    """Tracks one in-flight prompt execution for `/active`, `/wait`, and `/interrupt`."""

    session_id: str
    conversation_id: str
    inbox_id: str
    mode: str
    started_at: int
    done: threading.Event = field(default_factory=threading.Event)
    lock: threading.Lock = field(default_factory=threading.Lock)
    proc: Optional[subprocess.Popen] = None
    interrupted: bool = False


@dataclass
class _HeadlessStreamSession:
    """One long-lived `agy --input-format stream-json` process for a session."""

    session_id: str
    profile_key: Tuple[Any, ...]
    bound_conversation: Optional[str]
    proc: subprocess.Popen
    events: "queue.Queue[Optional[Dict[str, Any]]]" = field(default_factory=queue.Queue)
    stdin_lock: threading.Lock = field(default_factory=threading.Lock)
    close_lock: threading.Lock = field(default_factory=threading.Lock)
    stderr_lock: threading.Lock = field(default_factory=threading.Lock)
    stderr_tail: List[str] = field(default_factory=list)
    eof: threading.Event = field(default_factory=threading.Event)
    last_used: float = field(default_factory=time.monotonic)
    turn_count: int = 0
    closed: bool = False


class ConnectorState:
    """Everything a request handler needs, built once."""

    def __init__(self, source: AntigravitySource, password: Optional[str] = None,
                 version: Optional[str] = None, tmp_dir: Optional[str] = None,
                 agy_command: Optional[List[str]] = None,
                 hostname: Optional[str] = None,
                 state_dir: Optional[str] = None,
                 meta_dir: Optional[str] = None,
                 mcp_config_path: Optional[str] = None,
                 skill_dirs: Optional[List[str]] = None,
                 accounts_path: Optional[str] = None,
                 settings_path: Optional[str] = None,
                 enable_live_probes: Optional[bool] = None,
                 catalog: Optional[accounts_catalog.AccountsCatalog] = None,
                 peers: Optional[List[Any]] = None) -> None:
        self.source = source
        self.password = password
        self.version = version or default_version()
        self.tmp_dir = tmp_dir or "/tmp"
        self.agy_command = agy_command or ["agy"]
        self.hostname = hostname or socket.gethostname()
        self.events = EventBus()
        self._explicit_peers: List[Any] = list(peers or [])
        # Isolated tests must never reach the real user's configured peers.
        isolated = Path(str(source.conv_dir)).resolve() != DEFAULT_CONV_DIR.resolve()
        if state_dir:
            peer_state_dir = state_dir
        elif isolated:
            peer_state_dir = str(Path(str(source.conv_dir)).resolve().parent)
        else:
            peer_state_dir = DEFAULT_STATE_DIR
        self.peer_state_dir = peer_state_dir
        self.peer_store = PeerStore(
            path=os.path.join(peer_state_dir, "peers.json")
        )
        self.peer_invites = PairingStore(
            directory=peer_state_dir, filename="peer_invites.json"
        )
        self.peers: List[Any] = []
        self.pairing = PairingStore(directory=state_dir)
        self.credentials = CredentialStore(directory=state_dir)
        resolved_meta = Path(meta_dir) if meta_dir else resolve_meta_dir(state_dir, str(source.conv_dir))
        self.meta_store = ConnectorMetaStore(directory=resolved_meta)
        self.attachments = attachment_store.AttachmentStore(directory=resolved_meta)
        self.shells = ShellManager(tmp_dir=self.tmp_dir)
        self.mcp_config_path = mcp_config_path
        self.skill_dirs = list(skill_dirs) if skill_dirs is not None else []
        self.catalog = catalog or accounts_catalog.AccountsCatalog(
            accounts_path=accounts_path,
            settings_path=settings_path,
            agy_command=self.agy_command,
            enable_live_probes=enable_live_probes,
        )
        self.runtime_mcp: Dict[str, Dict[str, Any]] = {}
        self.plugins_reloaded_at: int = schema.now_ms()
        self.watches: Dict[str, Dict[str, Any]] = {}
        self._sessions: Dict[str, Dict[str, Any]] = {}
        self._lock = threading.Lock()
        self._conv_locks: Dict[str, threading.Lock] = {}
        self._active_runs: Dict[str, _ActiveRun] = {}
        self._headless_sessions: Dict[str, _HeadlessStreamSession] = {}
        self._headless_lock = threading.Lock()
        self._headless_reaper: Optional[threading.Thread] = None
        self._headless_reaper_stop = threading.Event()
        self._external_busy: Dict[str, Tuple[str, float]] = {}
        self._queue_workers: Dict[str, threading.Thread] = {}
        self._pending_inbox_seq = 0
        self._pending_inbox: Dict[str, List[Dict[str, Any]]] = {}
        self._user_idx_ids: Dict[Tuple[str, int], str] = {}
        self._claimed_msg_ids: Dict[str, Set[str]] = {}
        self._watched: Dict[str, Tuple[int, int, str]] = {}
        self._watched_turns: Dict[str, List[Tuple[int, str, str, str, int, str]]] = {}
        # Built OpenCode message lists keyed by conversation signature + binding
        # epoch + session selection. The Android client polls the newest page
        # every watch tick; reusing the built transcript keeps that O(payload)
        # instead of reparsing thousands of SQLite rows each time.
        self._transcript_cache: Dict[str, Tuple[Any, List[Dict[str, Any]]]] = {}
        self._transcript_order: List[str] = []
        self._transcript_max_entries = 4
        self._transcript_lock = threading.RLock()
        self._watcher: Optional[threading.Thread] = None
        self._watch_interval = 2.0
        self._tui_poll_interval = 0.25
        self._tui_settle_seconds = 1.5
        self._tui_followup_seconds = 12.0
        self.tui_dir: Optional[str] = None
        # Load bindings and reconcile legacy metadata before materializing
        # session overrides, so startup reads the repaired state exactly once.
        self._load_persisted_user_idx_bindings()
        self._reconcile_persisted_indexes()
        for cid, entry in self.meta_store.all_sessions().items():
            if not entry.get("deleted") and isinstance(entry.get("created_meta"), dict):
                base = copy.deepcopy(entry["created_meta"])
                base.pop("revert", None)
                self._sessions[base["id"]] = base
        self.reload_peers()

    def _load_persisted_user_idx_bindings(self) -> None:
        """Restore client message-ID -> step idx bindings from connector-meta.json."""
        for raw_sid, entry in self.meta_store.all_sessions().items():
            if entry.get("deleted"):
                continue
            mapping = entry.get("user_idx_ids")
            if not isinstance(mapping, dict):
                continue
            for conversation, conv_map in mapping.items():
                if not isinstance(conv_map, dict):
                    continue
                for idx_key, msg_id in conv_map.items():
                    if not isinstance(msg_id, str) or not msg_id:
                        continue
                    try:
                        idx = int(idx_key)
                    except (TypeError, ValueError):
                        continue
                    self._user_idx_ids[(str(conversation), idx)] = msg_id

    def _reconcile_persisted_indexes(self) -> None:
        """Bring legacy fork/rename/revert metadata in sync with Antigravity's index.

        Older connector versions updated only connector-meta.json: forks were
        missing from summary/FTS tables and renames never reached the TUI. On
        startup we repair those rows once and discard legacy staged reverts
        that lack a validated boundary, so a prompt can never act on a stale
        pre-fix revert.
        """
        for raw_sid, entry in self.meta_store.all_sessions().items():
            if entry.get("deleted"):
                continue
            sid = raw_sid if raw_sid.startswith("ses_") else schema.session_id(raw_sid)
            conv = self.conversation_for_session(sid) or schema.conversation_id(sid)
            revert = entry.get("revert")
            if isinstance(revert, dict) and isinstance(revert.get("messageID"), str):
                boundary = entry.get("revert_boundary")
                if not isinstance(boundary, dict):
                    resolved = (self.resolve_revert_boundary(sid, conv, revert["messageID"])
                                if conv else None)
                    if isinstance(resolved, dict):
                        self.meta_store.set_session_fields(sid, {
                            "revert_boundary": {
                                "messageID": revert["messageID"], **resolved,
                            },
                        })
                    else:
                        self.meta_store.set_session_fields(sid, {
                            "revert": None,
                            "revert_boundary": None,
                        })
            if not conv:
                continue
            fork_meta = entry.get("fork_meta")
            if isinstance(fork_meta, dict) and not self.source.has_summary_index(conv):
                parent_sid = fork_meta.get("sessionID")
                parent_conv = schema.conversation_id(parent_sid) if isinstance(parent_sid, str) else None
                if parent_conv and self.source.exists(parent_conv):
                    title = str(entry.get("title") or "").strip()
                    if not title:
                        title = f"Konversation {conv[:8]} (fork #1)"
                    directory = str(entry.get("directory") or "")
                    project_id = str(entry.get("project_id") or "")
                    steps = self.source.step_count(conv)
                    self.source.sync_forked_conversation_index(
                        parent_conv, conv, title=title,
                        step_count=steps,
                        directory=directory or None,
                        project_id=project_id or None,
                    )
            raw_title = str(entry.get("title") or "").strip()
            if raw_title and raw_title not in {
                "Neue Antigravity-Session", "Neue Session", "Konversation",
            }:
                meta = self.source.meta(conv)
                if meta is not None and (meta.title or "").strip() != raw_title:
                    self.source.sync_conversation_title(conv, raw_title)

    # -- peers -------------------------------------------------------------
    def reload_peers(self) -> None:
        """Rebuild the live peer list from the persisted store + CLI peers."""
        merged: List[Any] = []
        seen: Set[str] = set()
        for peer in self._explicit_peers:
            key = f"{getattr(peer, 'name', '')}|{getattr(peer, 'url', '')}"
            if key not in seen:
                seen.add(key)
                merged.append(peer)
        for peer in self.peer_store.peers():
            key = f"{peer.name}|{peer.url}"
            if key not in seen:
                seen.add(key)
                merged.append(peer)
        self.peers = merged

    def peer_for_session(self, session_id_value: str) -> Optional[Any]:
        for peer in self.peers:
            try:
                if peer.owns(session_id_value):
                    return peer
            except Exception:
                continue
        return None

    # -- active run tracking ----------------------------------------------
    def conversation_lock(self, conversation: str) -> threading.Lock:
        with self._lock:
            lock = self._conv_locks.get(conversation)
            if lock is None:
                lock = threading.Lock()
                self._conv_locks[conversation] = lock
            return lock

    def begin_run(self, session_id_value: str, conversation: str,
                  inbox_id: str, mode: str = "print") -> _ActiveRun:
        run = _ActiveRun(
            session_id=session_id_value,
            conversation_id=conversation,
            inbox_id=inbox_id,
            mode=mode,
            started_at=schema.now_ms(),
        )
        with self._lock:
            self._active_runs[session_id_value] = run
        return run

    def finish_run(self, session_id_value: str, run: _ActiveRun) -> None:
        with self._lock:
            if self._active_runs.get(session_id_value) is run:
                del self._active_runs[session_id_value]
        run.done.set()

    def set_external_busy(self, session_id_value: str, conversation: str) -> bool:
        """Mark an externally driven TUI session busy; return True if newly transitioned."""
        now = time.monotonic()
        with self._lock:
            was_busy = session_id_value in self._external_busy
            self._external_busy[session_id_value] = (conversation, now)
            return not was_busy and session_id_value not in self._active_runs

    def clear_external_busy(self, session_id_value: str) -> bool:
        with self._lock:
            return self._external_busy.pop(session_id_value, None) is not None

    def active_session_ids(self) -> List[str]:
        with self._lock:
            seen = list(self._active_runs.keys())
            known = set(seen)
            for sid in self._external_busy:
                if sid not in known:
                    seen.append(sid)
                    known.add(sid)
            return seen

    def is_session_running(self, session_id_value: str) -> bool:
        with self._lock:
            return session_id_value in self._active_runs

    def session_agent_and_model(self, session_id_value: Optional[str] = None) -> Tuple[str, Dict[str, str]]:
        """Return `(agent_id, {"id": ..., "providerID": ...})` active for a session."""
        def_agent, def_model, def_prov = self.catalog.default_selection()
        ov = self.meta_store.get_session(session_id_value) if session_id_value else {}
        raw_agent = str(ov.get("agent") or "").strip()
        canon_agent = accounts_catalog.canonical_agent_id(raw_agent)
        agent_id = (
            self.catalog.display_agent_id(canon_agent)
            if (canon_agent and canon_agent != "antigravity")
            else def_agent
        )
        raw_model = ov.get("model") if isinstance(ov.get("model"), dict) else {}
        mid = str(raw_model.get("id") or "").strip()
        pid = str(raw_model.get("providerID") or "").strip()
        if mid and mid != "antigravity":
            return agent_id, {
                "id": mid,
                "providerID": (pid or def_prov),
            }
        target_canon = accounts_catalog.canonical_agent_id(agent_id)
        matched = next(
            (a for a in self.catalog.list_agents() if accounts_catalog.canonical_agent_id(a["id"]) == target_canon),
            None,
        )
        if matched and isinstance(matched.get("model"), dict):
            return agent_id, dict(matched["model"])
        return agent_id, {"id": def_model, "providerID": def_prov}

    def is_session_busy(self, session_id_value: str) -> bool:
        with self._lock:
            worker = self._queue_workers.get(session_id_value)
            has_worker = worker is not None and worker.is_alive()
            return (
                session_id_value in self._active_runs
                or session_id_value in self._external_busy
                or has_worker
            )

    def wait_session(self, session_id_value: str, timeout: Optional[float] = None) -> bool:
        deadline = (time.monotonic() + timeout) if timeout is not None else None
        while True:
            with self._lock:
                run = self._active_runs.get(session_id_value)
                worker = self._queue_workers.get(session_id_value)
            if worker is not None and worker is not threading.current_thread() and worker.is_alive():
                rem = max(0.01, deadline - time.monotonic()) if deadline is not None else None
                worker.join(timeout=rem)
                if worker.is_alive():
                    return False
                continue
            if run is not None:
                rem = max(0.01, deadline - time.monotonic()) if deadline is not None else None
                if not run.done.wait(timeout=rem):
                    return False
                continue
            return True

    def interrupt_session(self, session_id_value: str) -> bool:
        with self._lock:
            run = self._active_runs.get(session_id_value)
            had_ext = session_id_value in self._external_busy
        if run is not None:
            with run.lock:
                run.interrupted = True
                proc = run.proc
            if proc is not None and proc.poll() is None:
                try:
                    # Start the headless runner in its own process group so
                    # Stop reaches helpers (e.g. a child inheriting stdout).
                    if hasattr(os, "killpg"):
                        os.killpg(proc.pid, signal.SIGTERM)
                    else:
                        proc.terminate()
                except (OSError, ProcessLookupError):
                    try:
                        proc.terminate()
                    except OSError:
                        pass
                if hasattr(os, "killpg"):
                    def _force_kill() -> None:
                        time.sleep(0.5)
                        try:
                            if proc.poll() is None:
                                os.killpg(proc.pid, signal.SIGKILL)
                        except (OSError, ProcessLookupError):
                            pass
                    threading.Thread(target=_force_kill, daemon=True).start()
        conv = self.conversation_for_session(session_id_value) or schema.conversation_id(session_id_value)
        tui_interrupted = False
        if conv is not None:
            tui_info = tui_bridge.ping_tui(conv, directory=self.tui_dir)
            if tui_info is not None:
                should_interrupt = (run is not None) or had_ext or bool(tui_info.get("pty_busy"))
                if not should_interrupt:
                    snap = self.source.step_snapshot(conv)
                    should_interrupt = bool(snap and (snap.get("active_steps") or snap.get("expects_followup")))
                if should_interrupt:
                    tui_ok, _ = tui_bridge.interrupt_tui(conv, directory=self.tui_dir)
                    tui_interrupted = tui_ok
        if run is not None:
            self.clear_external_busy(session_id_value)
            return True
        if had_ext or tui_interrupted:
            self.clear_external_busy(session_id_value)
            self.events.publish("session.execution.interrupted", {
                "sessionID": session_id_value,
                "reason": "user",
            })
            self.events.publish("session.status", {
                "sessionID": session_id_value,
                "status": {"type": "idle"},
            })
            if conv is not None:
                self.refresh_watched(conv)
            return True
        return False

    # -- persistent headless stream-json sessions --------------------------
    def _headless_idle_seconds(self) -> float:
        try:
            return max(1.0, float(os.environ.get("AGY_CONNECTOR_HEADLESS_IDLE_SECONDS", "900")))
        except (TypeError, ValueError):
            return 900.0

    def _headless_max_sessions(self) -> int:
        try:
            return max(1, int(os.environ.get("AGY_CONNECTOR_HEADLESS_MAX_SESSIONS", "4")))
        except (TypeError, ValueError):
            return 4

    @staticmethod
    def _close_headless_session_obj(session: _HeadlessStreamSession,
                                    terminate: bool = True) -> None:
        with session.close_lock:
            if session.closed:
                return
            session.closed = True
            proc = session.proc
            try:
                if proc.stdin is not None:
                    proc.stdin.close()
            except OSError:
                pass
            if terminate and proc.poll() is None:
                try:
                    if hasattr(os, "killpg"):
                        os.killpg(proc.pid, signal.SIGTERM)
                    else:
                        proc.terminate()
                except (OSError, ProcessLookupError):
                    try:
                        proc.terminate()
                    except OSError:
                        pass

                def _force_kill() -> None:
                    time.sleep(0.75)
                    try:
                        if proc.poll() is None:
                            if hasattr(os, "killpg"):
                                os.killpg(proc.pid, signal.SIGKILL)
                            else:
                                proc.kill()
                    except (OSError, ProcessLookupError):
                        pass

                threading.Thread(target=_force_kill, daemon=True).start()

    def _start_headless_stdout_reader(self, session: _HeadlessStreamSession) -> None:
        proc = session.proc
        if proc.stdout is None:
            session.eof.set()
            session.events.put(None)
            return

        def _read() -> None:
            try:
                for raw_line in proc.stdout:
                    line = raw_line.strip()
                    if not line:
                        continue
                    try:
                        event = json.loads(line)
                    except json.JSONDecodeError:
                        event = {"_raw": line}
                    if isinstance(event, dict):
                        session.events.put(event)
                    else:
                        session.events.put({"_raw": line})
            except (OSError, ValueError):
                pass
            finally:
                session.eof.set()
                session.events.put(None)

        threading.Thread(
            target=_read, daemon=True,
            name=f"HeadlessOut-{session.session_id[-8:]}",
        ).start()

    def _start_headless_stderr_reader(self, session: _HeadlessStreamSession) -> None:
        proc = session.proc
        if proc.stderr is None:
            return

        def _read() -> None:
            try:
                for raw_line in proc.stderr:
                    line = raw_line.rstrip("\r\n")
                    if not line:
                        continue
                    with session.stderr_lock:
                        session.stderr_tail.append(line)
                        if len(session.stderr_tail) > 80:
                            del session.stderr_tail[:-80]
            except (OSError, ValueError):
                pass

        threading.Thread(
            target=_read, daemon=True,
            name=f"HeadlessErr-{session.session_id[-8:]}",
        ).start()

    def _ensure_headless_reaper_locked(self) -> None:
        if self._headless_reaper is not None and self._headless_reaper.is_alive():
            return
        self._headless_reaper_stop.clear()
        thread = threading.Thread(
            target=self._headless_reaper_loop, daemon=True,
            name="ConnectorHeadlessReaper",
        )
        self._headless_reaper = thread
        thread.start()

    def _headless_reaper_loop(self) -> None:
        while not self._headless_reaper_stop.wait(timeout=5.0):
            idle = self._headless_idle_seconds()
            now = time.monotonic()
            to_close: List[_HeadlessStreamSession] = []
            with self._headless_lock:
                for sid, sess in list(self._headless_sessions.items()):
                    if sid in self._active_runs:
                        continue
                    dead = sess.proc.poll() is not None
                    stale = (now - sess.last_used) > idle
                    if dead or stale:
                        self._headless_sessions.pop(sid, None)
                        to_close.append(sess)
            for sess in to_close:
                self._close_headless_session_obj(sess, terminate=True)

    @staticmethod
    def stderr_tail_for(session: _HeadlessStreamSession) -> str:
        with session.stderr_lock:
            return "\n".join(session.stderr_tail[-40:])[:4000]

    def get_or_start_headless_session(
        self,
        session_id_value: str,
        *,
        profile_key: Tuple[Any, ...],
        bound_conversation: Optional[str],
        command: List[str],
        cwd: Optional[str],
        env: Dict[str, str],
    ) -> _HeadlessStreamSession:
        to_close: List[_HeadlessStreamSession] = []
        with self._headless_lock:
            existing = self._headless_sessions.get(session_id_value)
            if existing is not None:
                if (
                    not existing.closed
                    and existing.proc.poll() is None
                    and existing.profile_key == profile_key
                    and existing.bound_conversation == bound_conversation
                ):
                    existing.last_used = time.monotonic()
                    return existing
                self._headless_sessions.pop(session_id_value, None)
                to_close.append(existing)

            max_sessions = self._headless_max_sessions()
            while len(self._headless_sessions) >= max_sessions:
                candidates = [
                    (sess.last_used, sid, sess)
                    for sid, sess in self._headless_sessions.items()
                    if sid != session_id_value and sid not in self._active_runs
                ]
                if not candidates:
                    break
                candidates.sort(key=lambda item: item[0])
                _, victim_sid, victim = candidates[0]
                self._headless_sessions.pop(victim_sid, None)
                to_close.append(victim)

            proc = subprocess.Popen(
                command,
                cwd=cwd,
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                start_new_session=True,
            )
            session = _HeadlessStreamSession(
                session_id=session_id_value,
                profile_key=profile_key,
                bound_conversation=bound_conversation,
                proc=proc,
            )
            self._start_headless_stdout_reader(session)
            self._start_headless_stderr_reader(session)
            self._headless_sessions[session_id_value] = session
            self._ensure_headless_reaper_locked()

        for old in to_close:
            self._close_headless_session_obj(old, terminate=True)
        return session

    def write_headless_prompt(self, session: _HeadlessStreamSession,
                              payload_line: str) -> bool:
        with session.stdin_lock:
            if session.closed or session.proc.poll() is not None:
                return False
            stdin = session.proc.stdin
            if stdin is None:
                return False
            try:
                stdin.write(payload_line)
                stdin.flush()
                session.turn_count += 1
                session.last_used = time.monotonic()
                return True
            except (OSError, ValueError):
                return False

    @staticmethod
    def drain_headless_events(session: _HeadlessStreamSession) -> None:
        """Drop autonomous/leftover events queued after the previous result."""
        while True:
            try:
                session.events.get_nowait()
            except queue.Empty:
                return

    @staticmethod
    def touch_headless_session(session: _HeadlessStreamSession) -> None:
        session.last_used = time.monotonic()

    def bind_headless_conversation(self, session_id_value: str,
                                   session: _HeadlessStreamSession,
                                   conversation: str) -> None:
        """Teach a fresh-process session the UUID it just created."""
        with self._headless_lock:
            if self._headless_sessions.get(session_id_value) is session:
                session.bound_conversation = conversation

    def drop_headless_session(self, session_id_value: str,
                              session: Optional[_HeadlessStreamSession] = None,
                              terminate: bool = True) -> None:
        removed: Optional[_HeadlessStreamSession] = None
        with self._headless_lock:
            current = self._headless_sessions.get(session_id_value)
            if current is not None and (session is None or current is session):
                removed = self._headless_sessions.pop(session_id_value, None)
        if removed is not None:
            self._close_headless_session_obj(removed, terminate=terminate)

    def shutdown_headless(self, terminate: bool = False) -> None:
        self._headless_reaper_stop.set()
        with self._headless_lock:
            sessions = list(self._headless_sessions.values())
            self._headless_sessions.clear()
        for session in sessions:
            self._close_headless_session_obj(session, terminate=terminate)

    # -- inbox / user-turn reconciliation ---------------------------------
    def admit_inbox_prompt(self, session_id_value: str, conversation: str,
                           msg_id: str, text: str, queued_item: Dict[str, Any],
                           min_idx: int, hide_from_inbox: bool = False,
                           auto_run: bool = True,
                           model_text: Optional[str] = None,
                           files: Optional[List[Dict[str, Any]]] = None,
                           metadata: Optional[Dict[str, Any]] = None) -> None:
        """Record a prompt submitted by the App so its SQLite step keeps `msg_id`."""
        with self._lock:
            self._pending_inbox_seq += 1
            self._pending_inbox.setdefault(session_id_value, []).append({
                "seq": self._pending_inbox_seq,
                "item": queued_item,
                "conversation": conversation,
                "text": text,
                "model_text": model_text,
                "files": list(files or []),
                "metadata": dict(metadata) if metadata else None,
                "min_idx": min_idx,
                "delivered": False,
                "cancelled": False,
                "auto_run": bool(auto_run),
                "hide_from_inbox": bool(hide_from_inbox),
                "bound_idx": None,
            })
            self._claimed_msg_ids.setdefault(conversation, set()).add(msg_id)

    def mark_inbox_delivered(self, session_id_value: str, msg_id: str) -> None:
        with self._lock:
            entries = self._pending_inbox.get(session_id_value) or []
            for entry in entries:
                if entry["item"]["id"] == msg_id:
                    entry["delivered"] = True
            self._prune_pending_locked(session_id_value)

    def cancel_inbox_prompt(self, session_id_value: str, msg_id: str) -> bool:
        found = False
        with self._lock:
            entries = self._pending_inbox.get(session_id_value) or []
            for entry in entries:
                if entry["item"]["id"] == msg_id and not entry.get("cancelled"):
                    entry["cancelled"] = True
                    entry["delivered"] = True
                    entry["hide_from_inbox"] = True
                    found = True
            self._prune_pending_locked(session_id_value)
        return found

    def update_inbox_delivery(self, session_id_value: str, msg_id: str, mode: str) -> bool:
        updated = False
        with self._lock:
            entries = self._pending_inbox.get(session_id_value) or []
            for entry in entries:
                if entry["item"]["id"] == msg_id and not entry["delivered"] and not entry.get("cancelled"):
                    entry["item"]["delivery"] = mode
                    if mode == "steer":
                        entry["auto_run"] = True
                    updated = True
                    break
        return updated

    def pop_next_inbox_prompt(self, session_id_value: str) -> Optional[Dict[str, Any]]:
        """Pop the next runnable queued prompt (`steer` priority, then `queue` FIFO)."""
        with self._lock:
            entries = self._pending_inbox.get(session_id_value) or []
            candidates = [
                e for e in entries
                if not e["delivered"] and not e.get("cancelled") and e.get("auto_run", True)
            ]
            if not candidates:
                return None
            steer = [e for e in candidates if e["item"].get("delivery") == "steer"]
            chosen = steer[0] if steer else candidates[0]
            chosen["delivered"] = True
            chosen["hide_from_inbox"] = True
            snap_conv = chosen["conversation"]
        snap = self.source.step_snapshot(snap_conv)
        if snap is not None:
            with self._lock:
                chosen["min_idx"] = max(int(chosen.get("min_idx", -1)), int(snap["max_idx"]))
        return chosen

    def pending_inbox(self, session_id_value: str) -> List[Dict[str, Any]]:
        with self._lock:
            return [
                entry["item"]
                for entry in self._pending_inbox.get(session_id_value, [])
                if not entry["delivered"] and not entry.get("cancelled") and not entry.get("hide_from_inbox")
            ]

    def _prune_pending_locked(self, session_id_value: str) -> None:
        entries = self._pending_inbox.get(session_id_value)
        if not entries:
            return
        remaining = [
            e for e in entries
            if not e.get("cancelled") and not (e["delivered"] and e["bound_idx"] is not None)
        ]
        if remaining:
            self._pending_inbox[session_id_value] = remaining
        else:
            del self._pending_inbox[session_id_value]

    def _find_matching_user_idx_locked(
        self,
        conversation: str,
        user_turns: List[Dict[str, Any]],
        min_idx: int,
        want: str,
        exact: bool,
    ) -> Optional[int]:
        """Return the first unbound `step_type=14` idx after `min_idx` matching `want`."""
        for turn in user_turns:
            idx = turn["idx"]
            if idx <= min_idx or (conversation, idx) in self._user_idx_ids:
                continue
            norm = " ".join(turn["text"].split())
            if exact:
                if norm == want:
                    return idx
            elif want and (norm.endswith(want) or (len(want) >= 12 and want in norm)):
                return idx
        return None

    def reconcile_user_turns(self, conversation: str,
                             items: List[Dict[str, Any]]) -> None:
        """Bind each admitted client `msg_id` to its persisted `step_type=14` idx."""
        user_turns = [t for t in items if t["role"] == "user"]
        if not user_turns:
            return
        with self._lock:
            entries_for_conv = [
                (sid, entry)
                for sid, entries in list(self._pending_inbox.items())
                for entry in entries
                if entry["conversation"] == conversation and entry["bound_idx"] is None
            ]
            for _sid, entry in entries_for_conv:
                candidates: List[str] = []
                for raw in (entry.get("model_text"), entry.get("text")):
                    norm_candidate = " ".join(str(raw or "").split())
                    if norm_candidate and norm_candidate not in candidates:
                        candidates.append(norm_candidate)
                match_idx = None
                for want in candidates:
                    match_idx = self._find_matching_user_idx_locked(
                        conversation, user_turns, entry["min_idx"], want, exact=True
                    )
                    if match_idx is not None:
                        break
                if match_idx is not None:
                    self._user_idx_ids[(conversation, match_idx)] = entry["item"]["id"]
                    entry["bound_idx"] = match_idx
                    self.meta_store.record_user_idx_bindings(
                        _sid, conversation, {match_idx: entry["item"]["id"]}
                    )
            # Fallback after delivery for prompts prefixed by stray PC terminal draft chars.
            for _sid, entry in entries_for_conv:
                if entry["bound_idx"] is not None or not entry["delivered"]:
                    continue
                candidates = []
                for raw in (entry.get("model_text"), entry.get("text")):
                    norm_candidate = " ".join(str(raw or "").split())
                    if norm_candidate and norm_candidate not in candidates:
                        candidates.append(norm_candidate)
                match_idx = None
                for want in candidates:
                    match_idx = self._find_matching_user_idx_locked(
                        conversation, user_turns, entry["min_idx"], want, exact=False
                    )
                    if match_idx is not None:
                        break
                if match_idx is not None:
                    self._user_idx_ids[(conversation, match_idx)] = entry["item"]["id"]
                    entry["bound_idx"] = match_idx
                    self.meta_store.record_user_idx_bindings(
                        _sid, conversation, {match_idx: entry["item"]["id"]}
                    )
            for sid in {s for s, _ in entries_for_conv}:
                self._prune_pending_locked(sid)

    def user_message_id(self, conversation: str, idx: int, created: int) -> str:
        with self._lock:
            bound = self._user_idx_ids.get((conversation, idx))
        return bound or schema.message_id(conversation, idx, "u", created)

    def was_inbox_admitted(self, conversation: str, msg_id: str) -> bool:
        with self._lock:
            return msg_id in self._claimed_msg_ids.get(conversation, ())

    def get_admitted_prompt(self, session_id_value: str, msg_id: str) -> Optional[Dict[str, Any]]:
        """Return the queued inbox item if `msg_id` was already admitted (for idempotent retries)."""
        with self._lock:
            for entry in self._pending_inbox.get(session_id_value, ()):
                if entry.get("cancelled"):
                    continue
                item = entry.get("item")
                if isinstance(item, dict) and item.get("id") == msg_id:
                    return copy.deepcopy(item)
        return None

    def delivered_unbound_prompts(self, conversation: str) -> List[Dict[str, Any]]:
        """Return delivered App prompts not yet matched to a SQLite user step."""
        out: List[Dict[str, Any]] = []
        with self._lock:
            for entries in self._pending_inbox.values():
                for entry in entries:
                    if (
                        entry.get("conversation") == conversation
                        and entry.get("delivered")
                        and not entry.get("cancelled")
                        and entry.get("bound_idx") is None
                    ):
                        item = entry.get("item") or {}
                        msg_id = str(item.get("id") or "")
                        if not msg_id:
                            continue
                        time_obj = item.get("time") or {}
                        out.append({
                            "min_idx": int(entry.get("min_idx", -1)),
                            "seq": int(entry.get("seq", 0)),
                            "id": msg_id,
                            "created": int(time_obj.get("created") or 0),
                            "text": str(entry.get("text") or ""),
                            "files": list(entry.get("files") or []),
                            "metadata": dict(entry["metadata"]) if entry.get("metadata") else None,
                        })
        out.sort(key=lambda row: (row["min_idx"], row["seq"]))
        return out

    def publish_tool_started(self, session_id_value: str, asst_id: str,
                             tool: Dict[str, Any]) -> None:
        agent_id, model_ref = self.session_agent_and_model(session_id_value)
        self.events.publish("session.step.started", {
            "sessionID": session_id_value,
            "assistantMessageID": asst_id,
            "agent": agent_id,
            "model": model_ref,
            "started": schema.now_ms(),
        })
        self.events.publish("session.tool.input.started", {
            "sessionID": session_id_value,
            "assistantMessageID": asst_id,
            "id": tool["id"],
            "name": tool["name"],
        })
        self.events.publish("session.tool.called", {
            "sessionID": session_id_value,
            "assistantMessageID": asst_id,
            "id": tool["id"],
            "input": tool["input"],
            "executed": True,
        })

    def publish_tool_finished(self, session_id_value: str, asst_id: str,
                              tool: Dict[str, Any]) -> None:
        meta = copy.deepcopy(tool.get("metadata") or {})
        if tool["state_status"] == "error":
            payload: Dict[str, Any] = {
                "sessionID": session_id_value,
                "assistantMessageID": asst_id,
                "id": tool["id"],
                "error": schema.session_error(tool["error_message"] or "Tool execution failed"),
                "metadata": meta,
                "executed": True,
            }
            if tool["output"]:
                payload["content"] = [{"type": "text", "text": tool["output"]}]
            self.events.publish("session.tool.failed", payload)
        else:
            self.events.publish("session.tool.success", {
                "sessionID": session_id_value,
                "assistantMessageID": asst_id,
                "id": tool["id"],
                "metadata": meta,
                "content": [{"type": "text", "text": tool["output"] or "(ok)"}],
                "executed": True,
            })
        self.events.publish("session.step.ended", {
            "sessionID": session_id_value,
            "assistantMessageID": asst_id,
            "finish": "stop",
            "cost": 0,
            "tokens": schema.tokens(),
        })

    # -- change watcher ---------------------------------------------------
    def _turn_fingerprints(self, conversation: str,
                           items: Optional[List[Dict[str, Any]]] = None
                           ) -> List[Tuple[int, str, str, str, int, Any]]:
        if items is None:
            items = self.source.turns(conversation, include_tools=True)
        self.reconcile_user_turns(conversation, items)
        out: List[Tuple[int, str, str, str, int, Any]] = []
        for turn in items:
            created = turn.get("time_ms")
            if created is None:
                created = turn["idx"]
            role = turn["role"]
            status = int(turn.get("status", 3))
            extra: Any = None
            if role == "user":
                msg_id = self.user_message_id(conversation, turn["idx"], created)
                digest_src = turn["text"]
                extra = len(turn["text"])
            elif role == "tool":
                msg_id = schema.message_id(conversation, turn["idx"], "t", created)
                tool = turn["tool"]
                digest_src = json.dumps(
                    [tool["id"], tool["name"], tool["state_status"],
                     tool["output"], tool["error_message"]],
                    sort_keys=True,
                )
                extra = (tool["id"], tool["name"], tool["state_status"])
            else:
                msg_id = schema.message_id(conversation, turn["idx"], "a", created)
                digest_src = turn["text"]
                text = turn["text"] or ""
                extra = (len(text), text[:256])
            digest = hashlib.sha1(digest_src.encode("utf-8", "replace")).hexdigest()[:16]
            out.append((turn["idx"], role, digest, msg_id, status, extra))
        return out

    def watch(self, conversation: str) -> None:
        """Start watching a conversation for rewrites (a revert in `agy-full`)."""
        with self._lock:
            if conversation in self._watched:
                return
        signature = self.source.signature(conversation)
        if signature is None:
            return
        fps = self._turn_fingerprints(conversation)
        with self._lock:
            if conversation in self._watched:
                return
            self._watched[conversation] = signature
            self._watched_turns[conversation] = fps
        self.start_watcher()

    def watch_quietly(self, conversation: str) -> None:
        """Record a conversation without starting the loop (tests)."""
        signature = self.source.signature(conversation)
        if signature is None:
            return
        fps = self._turn_fingerprints(conversation)
        with self._lock:
            self._watched[conversation] = signature
            self._watched_turns[conversation] = fps

    def refresh_watched(self, conversation: str) -> None:
        """Sync the watched baseline after an in-process run finishes."""
        with self._lock:
            if conversation not in self._watched:
                return
        signature = self.source.signature(conversation)
        if signature is None:
            return
        fps = self._turn_fingerprints(conversation)
        with self._lock:
            if conversation in self._watched:
                self._watched[conversation] = signature
                self._watched_turns[conversation] = fps

    # -- revert -----------------------------------------------------------

    def has_staged_revert(self, session_id_value: str) -> bool:
        ov = self.meta_store.get_session(session_id_value)
        revert = ov.get("revert")
        return isinstance(revert, dict) and bool(revert.get("messageID"))

    def resolve_revert_boundary(
        self,
        session_id_value: str,
        conversation: str,
        message_id: str,
    ) -> Optional[Dict[str, Any]]:
        """Locate the step/position a revert boundary messageID points to.

        Mirrors how transcript message IDs are minted: generated IDs encode the
        step index (`msg_<ms:13><idx:7><kind><conv8>`), while App prompts can be
        rebound to client-supplied IDs (`_user_idx_ids`).  Returns a dict with
        either `idx` (SQLite step index) or `position` (fallback list index),
        or None when the message does not exist in this session.
        """
        if self.source.exists(conversation):
            turns = self.source.turns(conversation, include_tools=True)
            self.reconcile_user_turns(conversation, turns)
            for turn in turns:
                idx = int(turn["idx"])
                created = turn.get("time_ms")
                if created is None:
                    created = idx
                role = turn["role"]
                if role == "user":
                    candidates = [
                        schema.message_id(conversation, idx, "u", created),
                        self.user_message_id(conversation, idx, created),
                    ]
                elif role == "tool":
                    candidates = [schema.message_id(conversation, idx, "t", created)]
                else:
                    candidates = [schema.message_id(conversation, idx, "a", created)]
                if message_id in candidates:
                    return {"idx": idx, "type": role, "created": int(created)}
            # Unbound delivered/queued App prompt (not persisted as a step yet).
            with self._lock:
                for entry in self._pending_inbox.get(session_id_value, ()):
                    item = entry.get("item") or {}
                    if item.get("id") == message_id:
                        snap = self.source.step_snapshot(conversation)
                        max_idx = int(snap["max_idx"]) if snap else -1
                        return {
                            "idx": max_idx + 1,
                            "type": "user",
                            "created": int((item.get("time") or {}).get("created") or 0),
                        }
            # Deterministic generated ID fallback (`msg_...<name><conv8>`).
            match = re.match(r"^msg_(\d{13})(\d{7})([a-z])([0-9a-f]{8})$", message_id)
            if match:
                short = conversation.replace("-", "")[:8]
                if match.group(4) == short:
                    idx = int(match.group(2))
                    kind = match.group(3)
                    if kind == "i":
                        snap = self.source.step_snapshot(conversation)
                        max_idx = int(snap["max_idx"]) if snap else -1
                        return {"idx": max_idx + 1, "type": "idle", "created": int(match.group(1))}
                    if kind in ("u", "a", "t"):
                        return {"idx": idx, "type": {"u": "user", "a": "assistant", "t": "tool"}[kind],
                                "created": int(match.group(1))}
            return None
        # Fallback transcript kept in connector metadata (no Antigravity DB).
        msgs = self.meta_store.get_session(session_id_value).get("fallback_messages") or []
        for pos, msg in enumerate(msgs):
            if isinstance(msg, dict) and msg.get("id") == message_id:
                return {
                    "position": int(pos),
                    "type": str(msg.get("type") or ""),
                    "created": int((msg.get("time") or {}).get("created") or 0),
                }
        return None

    def _forget_reverted_state(self, session_id_value: str, conversation: str,
                               cutoff: int) -> None:
        """Drop in-memory reconciliation/inbox state for reverted steps."""
        with self._lock:
            for key in [k for k in self._user_idx_ids
                        if k[0] == conversation and k[1] >= cutoff]:
                self._user_idx_ids.pop(key, None)
            entries = self._pending_inbox.get(session_id_value) or []
            remaining: List[Dict[str, Any]] = []
            dropped: List[Dict[str, Any]] = []
            for entry in entries:
                bound = entry.get("bound_idx")
                min_idx = entry.get("min_idx", -1)
                if bound is not None and int(bound) >= cutoff:
                    dropped.append(entry)
                    continue
                if bound is None and isinstance(min_idx, int) and min_idx >= cutoff:
                    dropped.append(entry)
                    continue
                remaining.append(entry)
            if remaining:
                self._pending_inbox[session_id_value] = remaining
            else:
                self._pending_inbox.pop(session_id_value, None)
            claimed = self._claimed_msg_ids.get(conversation)
            if claimed is not None:
                kept_ids = {
                    str((e.get("item") or {}).get("id") or "")
                    for e in remaining
                    if e.get("conversation") == conversation
                }
                for entry in dropped:
                    msg_id = str((entry.get("item") or {}).get("id") or "")
                    if msg_id and msg_id not in kept_ids:
                        claimed.discard(msg_id)
        try:
            self.meta_store.record_user_idx_bindings(
                session_id_value, conversation, {}, remove_from=cutoff
            )
        except Exception:
            pass

    def commit_staged_revert_locked(self, session_id_value: str,
                                    conversation: str) -> Optional[Dict[str, Any]]:
        """Commit a staged revert; caller must hold the conversation lock.

        Returns None when nothing is staged, otherwise a result dict with
        ``ok`` plus either boundary/counts or an ``error_tag``/``message``.
        """
        ov = self.meta_store.get_session(session_id_value)
        revert = ov.get("revert")
        if not isinstance(revert, dict) or not revert.get("messageID"):
            return None
        message_id = str(revert.get("messageID"))
        boundary = ov.get("revert_boundary") if isinstance(ov.get("revert_boundary"), dict) else {}
        if self.source.exists(conversation):
            resolved = self.resolve_revert_boundary(session_id_value, conversation, message_id)
            cutoff: Optional[int] = None
            if isinstance(resolved, dict) and isinstance(resolved.get("idx"), int):
                cutoff = int(resolved["idx"])
            elif isinstance(boundary.get("idx"), int):
                cutoff = int(boundary["idx"])
            if cutoff is None:
                return {
                    "ok": False,
                    "error_tag": "MessageNotFoundError",
                    "message": f"Message not found: {message_id}",
                    "messageID": message_id,
                }
            prune = self.source.prune_conversation_steps(
                conversation, cutoff, backup=False
            )
            if not prune.get("ok"):
                return {
                    "ok": False,
                    "error_tag": "InvalidRequestError",
                    "message": str(prune.get("error") or "Could not rewind conversation"),
                }
            self._forget_reverted_state(session_id_value, conversation, cutoff)
            self.refresh_watched(conversation)
            remaining = int(prune.get("remaining_steps", cutoff))
        else:
            msgs = copy.deepcopy(
                self.meta_store.get_session(session_id_value).get("fallback_messages") or []
            )
            position: Optional[int] = None
            if isinstance(boundary.get("position"), int):
                position = int(boundary["position"])
            else:
                for pos, msg in enumerate(msgs):
                    if isinstance(msg, dict) and msg.get("id") == message_id:
                        position = pos
                        break
            if position is None or position < 0 or position > len(msgs):
                return {
                    "ok": False,
                    "error_tag": "MessageNotFoundError",
                    "message": f"Message not found: {message_id}",
                    "messageID": message_id,
                }
            msgs = msgs[:position]
            self.meta_store.set_session_fields(session_id_value, {
                "fallback_messages": msgs,
            })
            self._forget_reverted_state(session_id_value, conversation, 0)
            cutoff = position
            remaining = len(msgs)
        self.meta_store.set_session_fields(session_id_value, {
            "revert": None,
            "revert_boundary": None,
        })
        self.events.publish("session.revert.committed", {
            "sessionID": session_id_value,
            "to": message_id,
        })
        return {
            "ok": True,
            "messageID": message_id,
            "to": message_id,
            "cutoff": cutoff,
            "remaining": remaining,
        }

    def start_watcher(self) -> None:
        with self._lock:
            if self._watcher is not None and self._watcher.is_alive():
                return
            thread = threading.Thread(target=self._watch_loop, daemon=True,
                                      name="ConnectorWatch")
            self._watcher = thread
        thread.start()

    def _publish_external_turns(self, session_id_value: str, conversation: str,
                                added_turns: List[Dict[str, Any]],
                                active_steps: int,
                                expects_followup: Optional[bool] = None) -> None:
        saw_assistant = False
        followup = active_steps > 0 if expects_followup is None else bool(expects_followup)

        def _ensure_external_busy() -> None:
            if self.set_external_busy(session_id_value, conversation):
                self.events.publish("session.execution.started", {
                    "sessionID": session_id_value,
                })
                self.events.publish("session.status", {
                    "sessionID": session_id_value,
                    "status": {"type": "busy"},
                })

        for turn in added_turns:
            created = turn.get("time_ms")
            if created is None:
                created = turn["idx"]
            role = turn["role"]
            if role == "user":
                user_id = self.user_message_id(conversation, turn["idx"], created)
                if not self.was_inbox_admitted(conversation, user_id):
                    payload: Dict[str, Any] = {"text": turn["text"]}
                    fields = self.attachments.user_message_fields(user_id)
                    if fields is not None:
                        ui_text, metadata, files = fields
                        payload = {"text": ui_text}
                        if metadata:
                            payload["metadata"] = metadata
                        if files:
                            payload["files"] = files
                    self.events.publish("session.inbox.enqueued", {
                        "sessionID": session_id_value,
                        "inboxID": user_id,
                        "item": {
                            "type": "user",
                            "delivery": "steer",
                            "payload": payload,
                        },
                    })
                    self.events.publish("session.inbox.delivered", {
                        "sessionID": session_id_value,
                        "inboxID": user_id,
                    })
                _ensure_external_busy()
            elif role == "tool":
                saw_assistant = True
                _ensure_external_busy()
                asst_id = schema.message_id(conversation, turn["idx"], "t", created)
                tool = turn["tool"]
                self.publish_tool_started(session_id_value, asst_id, tool)
                if tool["state_status"] != "running":
                    self.publish_tool_finished(session_id_value, asst_id, tool)
            else:
                saw_assistant = True
                _ensure_external_busy()
                asst_id = schema.message_id(conversation, turn["idx"], "a", created)
                agent_id, model_ref = self.session_agent_and_model(session_id_value)
                self.events.publish("session.step.started", {
                    "sessionID": session_id_value,
                    "assistantMessageID": asst_id,
                    "agent": agent_id,
                    "model": model_ref,
                    "started": created if created > 1_000_000_000_000 else schema.now_ms(),
                })
                self.events.publish("session.text.started", {
                    "sessionID": session_id_value,
                    "assistantMessageID": asst_id,
                    "ordinal": 0,
                })
                self.events.publish("session.text.delta", {
                    "sessionID": session_id_value,
                    "assistantMessageID": asst_id,
                    "ordinal": 0,
                    "delta": turn["text"],
                })
                if int(turn.get("status", 3)) >= 3:
                    self.events.publish("session.text.ended", {
                        "sessionID": session_id_value,
                        "assistantMessageID": asst_id,
                        "ordinal": 0,
                        "text": turn["text"],
                    })
                    if turn.get("error"):
                        self.events.publish("session.step.failed", {
                            "sessionID": session_id_value,
                            "assistantMessageID": asst_id,
                            "error": schema.session_error("Antigravity turn failed"),
                        })
                    else:
                        self.events.publish("session.step.ended", {
                            "sessionID": session_id_value,
                            "assistantMessageID": asst_id,
                            "finish": "stop",
                            "cost": 0,
                            "tokens": schema.tokens(),
                        })
        if saw_assistant and active_steps == 0 and not followup:
            self.clear_external_busy(session_id_value)
            last_error = bool(added_turns[-1].get("error"))
            if last_error:
                self.events.publish("session.execution.failed", {
                    "sessionID": session_id_value,
                    "error": schema.session_error("Antigravity turn failed"),
                })
            else:
                self.events.publish("session.execution.succeeded", {
                    "sessionID": session_id_value,
                })
            self.events.publish("session.status", {
                "sessionID": session_id_value,
                "status": {"type": "idle"},
            })

    def _watch_loop(self) -> None:
        """Emit OpenCode events when a watched conversation changes externally.

        Distinguishes between:
        * a **revert/rewrite** (completed prefix altered or truncated) -> emits
          `session.revert.committed` so the App drops stale history;
        * **in-place active updates** (`status < 3` -> `3` on running tools or
          streaming assistant text) -> emits `session.tool.*` / `session.text.*`
          in place without a bogus revert;
        * **new appended turns** -> emits `session.inbox.*`, `session.step.*`,
          `session.text.*`, `session.tool.*`, `session.execution.*`.
        """
        while True:
            time.sleep(self._watch_interval)
            with self._lock:
                watched = list(self._watched.items())
            for conversation, previous in watched:
                session_id_value = self.session_id_for_conversation(conversation)
                if self.is_session_running(session_id_value):
                    continue
                current = self.source.signature(conversation)
                if current is None or current == previous:
                    continue
                snap = self.source.step_snapshot(conversation)
                if snap is None:
                    continue
                new_items = snap.get("items") or snap["turns"]
                new_fp = self._turn_fingerprints(conversation, items=new_items)
                with self._lock:
                    if self._watched.get(conversation) != previous:
                        continue
                    old_fp = list(self._watched_turns.get(conversation) or [])
                    self._watched[conversation] = current
                    self._watched_turns[conversation] = new_fp

                new_by_key = {(fp[0], fp[1]): fp for fp in new_fp}
                new_item_by_key = {(t["idx"], t["role"]): t for t in new_items}
                reverted_at: Optional[str] = None
                updated_in_place: List[Tuple[Tuple[int, str, str, str, int, Any], Dict[str, Any]]] = []
                benign_completed: List[Dict[str, Any]] = []
                for ofp in old_fp:
                    key = (ofp[0], ofp[1])
                    nfp = new_by_key.get(key)
                    if nfp is None:
                        reverted_at = ofp[3]
                        break
                    if nfp[2] != ofp[2] or nfp[3] != ofp[3] or nfp[4] != ofp[4]:
                        item = new_item_by_key[key]
                        if ofp[4] < 3:
                            updated_in_place.append((ofp, item))
                        elif ofp[1] == "user" and nfp[2] == ofp[2] and nfp[4] == ofp[4]:
                            # Only the client-supplied message ID changed: a
                            # prompt was reconciled onto an already completed
                            # user step. Never a transcript revert.
                            continue
                        elif ofp[1] == "assistant" and nfp[4] >= 3 and nfp[2] != ofp[2]:
                            old_len, old_prefix = ofp[5] or (0, "")
                            new_text = item.get("text") or ""
                            if len(new_text) >= old_len and new_text[:len(old_prefix)] == old_prefix:
                                # Completed text enriched in place (extended
                                # after its original content) — refresh the App
                                # without declaring a rewrite.
                                benign_completed.append(item)
                                continue
                            reverted_at = ofp[3]
                            break
                        elif ofp[1] == "tool" and nfp[2] != ofp[2]:
                            old_tool = ofp[5] or ()
                            new_tool = nfp[5] or ()
                            # Same tool call whose result filled in after
                            # completion is enrichment, not a revert.
                            if old_tool[:2] == new_tool[:2] and ofp[4] >= 3 and nfp[4] >= 3:
                                benign_completed.append(item)
                                continue
                            reverted_at = ofp[3]
                            break
                        elif ofp[1] == "user" and nfp[2] != ofp[2]:
                            reverted_at = ofp[3]
                            break
                        else:
                            reverted_at = ofp[3]
                            break

                if reverted_at is not None:
                    self.events.publish("session.revert.committed", {
                        "sessionID": session_id_value,
                        "to": reverted_at,
                    })
                    continue

                for item in benign_completed:
                    if item["role"] == "assistant":
                        created = item.get("time_ms") or item["idx"]
                        asst_id = schema.message_id(conversation, item["idx"], "a", created)
                        self.events.publish("session.text.ended", {
                            "sessionID": session_id_value,
                            "assistantMessageID": asst_id,
                            "ordinal": 0,
                            "text": item["text"],
                        })
                    elif item["role"] == "tool":
                        created = item.get("time_ms") or item["idx"]
                        asst_id = schema.message_id(conversation, item["idx"], "t", created)
                        self.publish_tool_finished(session_id_value, asst_id, item["tool"])

                for ofp, item in updated_in_place:
                    created = item.get("time_ms") or item["idx"]
                    if item["role"] == "tool":
                        tool = item["tool"]
                        asst_id = ofp[3]
                        if tool["state_status"] != "running":
                            self.publish_tool_finished(session_id_value, asst_id, tool)
                    elif item["role"] == "assistant":
                        asst_id = ofp[3]
                        self.events.publish("session.text.ended", {
                            "sessionID": session_id_value,
                            "assistantMessageID": asst_id,
                            "ordinal": 0,
                            "text": item["text"],
                        })
                        if int(item.get("status", 3)) >= 3:
                            self.events.publish("session.step.ended", {
                                "sessionID": session_id_value,
                                "assistantMessageID": asst_id,
                                "finish": "stop",
                                "cost": 0,
                                "tokens": schema.tokens(),
                            })

                old_keys = {(fp[0], fp[1]) for fp in old_fp}
                added = [t for t in new_items if (t["idx"], t["role"]) not in old_keys]
                if added:
                    self._publish_external_turns(
                        session_id_value,
                        conversation,
                        added,
                        snap.get("active_steps", 0),
                        expects_followup=snap.get("expects_followup"),
                    )
                elif updated_in_place and snap.get("active_steps", 0) == 0:
                    if snap.get("expects_followup"):
                        if self.set_external_busy(session_id_value, conversation):
                            self.events.publish("session.execution.started", {
                                "sessionID": session_id_value,
                            })
                            self.events.publish("session.status", {
                                "sessionID": session_id_value,
                                "status": {"type": "busy"},
                            })
                    else:
                        self.clear_external_busy(session_id_value)
                        self.events.publish("session.execution.succeeded", {
                            "sessionID": session_id_value,
                        })
                        self.events.publish("session.status", {
                            "sessionID": session_id_value,
                            "status": {"type": "idle"},
                        })
            # Reap stalled external busy entries (e.g. PC user pressed Esc).
            now_mono = time.monotonic()
            with self._lock:
                ext_snapshot = list(self._external_busy.items())
            for sid, (conv, last_act) in ext_snapshot:
                if self.is_session_running(sid):
                    continue
                quiet = now_mono - last_act
                if quiet < self._tui_followup_seconds:
                    continue
                tui_info = tui_bridge.ping_tui(conv, directory=self.tui_dir)
                if tui_info is not None and tui_info.get("pty_busy") and quiet < max(self._tui_followup_seconds * 2.5, 45.0):
                    continue
                snap = self.source.step_snapshot(conv)
                if snap and snap.get("active_steps", 0) > 0:
                    continue
                if self.clear_external_busy(sid):
                    self.events.publish("session.execution.succeeded", {
                        "sessionID": sid,
                    })
                    self.events.publish("session.status", {
                        "sessionID": sid,
                        "status": {"type": "idle"},
                    })

    # -- sessions ---------------------------------------------------------
    def _apply_session_overrides(self, info: Dict[str, Any]) -> Dict[str, Any]:
        """Merge persistent connector metadata overrides onto a Session.Info dict."""
        ov = self.meta_store.get_session(info["id"])
        def_agent, def_model, def_prov = self.catalog.default_selection()
        cur_model = info.get("model")
        needs_agent = info.get("agent") in (None, "", "antigravity")
        needs_model = not isinstance(cur_model, dict) or cur_model.get("id") in (None, "", "antigravity")
        cur_agent_raw = info.get("agent")
        cur_display_agent = (
            self.catalog.display_agent_id(cur_agent_raw)
            if cur_agent_raw not in (None, "", "antigravity", "auto")
            else cur_agent_raw
        )
        needs_agent_refresh = cur_agent_raw not in (None, "", "antigravity", "auto") and cur_display_agent != cur_agent_raw
        if not ov and not needs_agent and not needs_model and not needs_agent_refresh:
            pid = info.get("projectID")
            if pid not in ("", "default-cli-project", "outside-of-project", "global", None):
                return info
        result = copy.deepcopy(info)
        result.pop("revert", None)
        if isinstance(info.get("fork"), dict):
            result["fork"] = copy.deepcopy(info["fork"])
        if needs_agent:
            result["agent"] = def_agent
        elif needs_agent_refresh:
            result["agent"] = cur_display_agent
        if needs_model:
            result["model"] = {"id": def_model, "providerID": def_prov}
        directory = (result.get("location") or {}).get("directory") or ""
        result["projectID"] = _canonical_project_id(
            directory, result.get("projectID") if not _is_placeholder_project_id(result.get("projectID")) else None
        )
        if not ov:
            return result
        if isinstance(ov.get("title"), str) and ov["title"]:
            result["title"] = ov["title"]
        time_block = dict(result.get("time") or {})
        if "archived" in ov:
            if ov["archived"] is not None:
                time_block["archived"] = ov["archived"]
            else:
                time_block.pop("archived", None)
        if isinstance(ov.get("viewed_idle"), int):
            time_block["viewed"] = ov["viewed_idle"]
        if isinstance(ov.get("updated_ms"), int) and ov["updated_ms"] > time_block.get("updated", 0):
            time_block["updated"] = ov["updated_ms"]
        result["time"] = time_block
        if isinstance(ov.get("metadata"), dict):
            result["metadata"] = copy.deepcopy(ov["metadata"])
        if "permissions" in ov and ov["permissions"] is not None:
            result["permissions"] = copy.deepcopy(ov["permissions"])
        if isinstance(ov.get("agent"), str) and ov["agent"] and ov["agent"] != "antigravity":
            result["agent"] = self.catalog.display_agent_id(ov["agent"])
        if isinstance(ov.get("model"), dict) and ov["model"].get("id") and ov["model"]["id"] != "antigravity":
            result["model"] = {
                "id": str(ov["model"]["id"]),
                "providerID": str(ov["model"].get("providerID") or def_prov),
            }
        if isinstance(ov.get("directory"), str) and ov["directory"]:
            result["location"] = {"directory": ov["directory"]}
            moved = (info.get("location") or {}).get("directory") != ov["directory"]
            result["projectID"] = _canonical_project_id(
                ov["directory"],
                ov.get("project_id"),
                None if moved else result.get("projectID"),
            )
        elif isinstance(ov.get("project_id"), str) and ov["project_id"]:
            result["projectID"] = _canonical_project_id(
                directory, ov["project_id"]
            )
        if isinstance(ov.get("revert"), dict):
            result["revert"] = copy.deepcopy(ov["revert"])
        if isinstance(ov.get("fork_meta"), dict):
            fm = ov["fork_meta"]
            if fm.get("sessionID") and fm.get("boundary"):
                result["fork"] = {
                    "sessionID": fm["sessionID"],
                    "boundary": copy.deepcopy(fm["boundary"]),
                }
                result.pop("parentID", None)
        return result

    def session_ids(self) -> List[str]:
        with self._lock:
            return [sid for sid in self._sessions if not self.meta_store.is_deleted(sid)]

    def register_session(self, info: Dict[str, Any]) -> Dict[str, Any]:
        # When no persisted overrides exist the caller's dict is returned
        # unchanged (identity contract). Derived overrides are always applied
        # fresh from meta_store on lookup so clears/renames are visible at once.
        ov = self.meta_store.get_session(info["id"])
        base = info if not ov else copy.deepcopy(info)
        if ov:
            base.pop("revert", None)
        enriched = self._apply_session_overrides(base)
        with self._lock:
            self._sessions[enriched["id"]] = base
        return enriched

    def lookup_session(self, session_id_value: str) -> Optional[Dict[str, Any]]:
        if self.meta_store.is_deleted(session_id_value):
            return None
        with self._lock:
            found = self._sessions.get(session_id_value)
        if found is None:
            return None
        ov = self.meta_store.get_session(session_id_value)
        if not ov:
            return found
        return self._apply_session_overrides(copy.deepcopy(found))

    def _bound_conversation_id(self, session_id_value: str) -> Optional[str]:
        """Actual Antigravity conversation UUID an App session is bound to."""
        ov = self.meta_store.get_session(session_id_value)
        bound = ov.get("bound_conversation_id")
        if isinstance(bound, str) and bound.strip():
            return schema.conversation_id(bound.strip())
        return None

    def conversation_for_session(self, session_id_value: str) -> Optional[str]:
        """Conversation UUID to execute/read for a session (real binding wins).

        The App mints its own OpenCode-style session IDs (`ses_<time><random>`)
        that are not UUIDs. Once a headless prompt creates an Antigravity
        conversation, `bound_conversation_id` is the real UUID. Before that
        bind, a locally known session still needs a stable placeholder key so
        prompt admission, fallback transcripts and rebinding all address the
        same bucket.
        """
        bound = self._bound_conversation_id(session_id_value)
        if bound:
            return bound
        stripped = schema.conversation_id(session_id_value)
        if stripped is not None:
            return stripped
        if self.meta_store.is_deleted(session_id_value):
            return None
        with self._lock:
            local_known = session_id_value in self._sessions
        if local_known or self.meta_store.get_session(session_id_value):
            return bare_conversation_id(session_id_value)
        return None

    def session_id_for_conversation(self, conversation: str) -> str:
        """Stable App session ID owning an actual Antigravity conversation."""
        cid = schema.conversation_id(conversation) or conversation
        with self._lock:
            candidates = list(self._sessions.keys())
        for sid in candidates:
            if sid == schema.session_id(cid):
                continue
            if self._bound_conversation_id(sid) == cid:
                return sid
        for raw_sid, entry in self.meta_store.all_sessions().items():
            if entry.get("deleted"):
                continue
            sid = schema.session_id(raw_sid)
            if sid == schema.session_id(cid):
                continue
            if self._bound_conversation_id(sid) == cid:
                return sid
        return schema.session_id(cid)

    def bound_conversation_map(self) -> Dict[str, str]:
        """Map actual Antigravity conversation UUID -> stable App session ID."""
        out: Dict[str, str] = {}
        for raw_sid, entry in self.meta_store.all_sessions().items():
            if entry.get("deleted"):
                continue
            bound = entry.get("bound_conversation_id")
            if isinstance(bound, str) and bound.strip():
                cid = schema.conversation_id(bound.strip())
                if cid:
                    out[cid] = schema.session_id(raw_sid)
        return out

    def rebind_conversation(self, session_id_value: str,
                            old_conversation: str, new_conversation: str) -> None:
        """Attach a newly created `agy` conversation to a stable App session."""
        old_cid = schema.conversation_id(old_conversation) or old_conversation
        new_cid = schema.conversation_id(new_conversation)
        if not new_cid or new_cid == old_cid:
            return
        self.meta_store.set_session_fields(session_id_value, {
            "bound_conversation_id": new_cid,
        })
        # Replace the generic placeholder title with the real conversation title
        # once Antigravity has created its database.
        stored = self.meta_store.get_session(session_id_value)
        current_title = str(stored.get("title") or "").strip()
        if not current_title or current_title in {"Neue Antigravity-Session", "Konversation"}:
            meta = self.source.meta(new_cid)
            derived = ""
            if meta is not None:
                derived = (meta.display_title or "").strip()
                if derived.startswith("Konversation "):
                    derived = ""
            if not derived:
                derived = (self.source.first_user_message(new_cid) or "").strip()
            if derived:
                derived = derived[:120]
                self.meta_store.set_session_fields(session_id_value, {"title": derived})
                with self._lock:
                    local = self._sessions.get(session_id_value)
                    if isinstance(local, dict):
                        local["title"] = derived
        with self._lock:
            for sid, entries in list(self._pending_inbox.items()):
                if sid != session_id_value:
                    continue
                for entry in entries:
                    if entry.get("conversation") in (old_cid, old_conversation):
                        entry["conversation"] = new_cid
            moved_idx: List[Tuple[str, int]] = [
                (old_key, idx) for (old_key, idx) in list(self._user_idx_ids.keys())
                if old_key in (old_cid, old_conversation)
            ]
            for old_key, idx in moved_idx:
                msg_id = self._user_idx_ids.pop((old_key, idx), None)
                if msg_id:
                    self._user_idx_ids[(new_cid, idx)] = msg_id
            # Migrate persisted bindings from the placeholder conversation id
            # to the real Antigravity UUID after the first prompt.
            persisted = self.meta_store.get_session(session_id_value).get("user_idx_ids")
            if isinstance(persisted, dict):
                merged: Dict[int, str] = {}
                for old_key in (old_cid, old_conversation):
                    old_map = persisted.get(old_key)
                    if isinstance(old_map, dict):
                        for k, v in old_map.items():
                            try:
                                merged[int(k)] = str(v)
                            except (TypeError, ValueError):
                                pass
                if merged:
                    self.meta_store.record_user_idx_bindings(
                        session_id_value, new_cid, merged
                    )
                    # Drop the stale placeholder bucket so old IDs don't
                    # reappear on reconnect.
                    self._remove_persisted_bindings(session_id_value, [old_cid, old_conversation])
            moved = self._claimed_msg_ids.pop(old_conversation, None)
            if moved:
                self._claimed_msg_ids.setdefault(new_cid, set()).update(moved)
            if old_cid != old_conversation:
                moved = self._claimed_msg_ids.pop(old_cid, None)
                if moved:
                    self._claimed_msg_ids.setdefault(new_cid, set()).update(moved)

    def _remove_persisted_bindings(self, session_id_value: str,
                                   conversations: List[str]) -> None:
        entry = self.meta_store.get_session(session_id_value)
        mapping = entry.get("user_idx_ids")
        if not isinstance(mapping, dict):
            return
        changed = False
        for key in conversations:
            if key in mapping:
                mapping.pop(key, None)
                changed = True
        if changed:
            self.meta_store.set_session_fields(session_id_value, {
                "user_idx_ids": mapping if mapping else None,
            })
    def session_from_meta(self, meta: ConversationMeta,
                          bound_map: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        directory = _first_directory(meta.workspace) or os.path.expanduser("~")
        created = meta.last_modified_ms or schema.now_ms()
        if bound_map is not None:
            stable_sid = bound_map.get(meta.conversation_id) or schema.session_id(meta.conversation_id)
        else:
            stable_sid = self.session_id_for_conversation(meta.conversation_id)
        base = schema.session_info(
            session_id_value=stable_sid,
            directory=directory,
            created=created,
            updated=meta.last_modified_ms or created,
            title=meta.display_title,
            project_id=_canonical_project_id(directory, meta.project_id),
            parent_id=(schema.session_id(meta.parent_id) if meta.parent_id else None),
        )
        return self._apply_session_overrides(base)

    def _snapshot(self, session_id_value: str, conversation: str) -> Dict[str, Any]:
        """The session as it is now — used when announcing a change."""
        meta = self.source.meta(conversation)
        if meta is not None:
            return self.session_from_meta(meta)
        local = self.lookup_session(session_id_value)
        if local is not None:
            return local
        return self._apply_session_overrides(schema.session_info(
            session_id_value=session_id_value,
            directory=os.path.expanduser("~"),
            created=schema.now_ms(),
            updated=schema.now_ms(),
        ))


# ---------------------------------------------------------------------------
# Handler
# ---------------------------------------------------------------------------

class ConnectorHandler(BaseHTTPRequestHandler):
    server_version = "AntigravityConnector"
    protocol_version = "HTTP/1.1"

    state: ConnectorState  # set on the class by `serve`

    # True once this request's body has been read (or drained), so no handler
    # reads it twice and blocks on an empty socket.
    _body_consumed: bool = False

    # -- plumbing ---------------------------------------------------------
    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: D102
        if os.environ.get("AGY_CONNECTOR_QUIET", "0") == "1":
            return
        sys.stderr.write(f"[connector] {self.address_string()} {fmt % args}\n")

    def _json(self, payload: Any, status: int = 200) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        # 204 and 304 must not carry a body: a client that sees one treats the
        # connection as desynchronised and drops it.
        if status in (204, 304):
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Headers", "authorization,content-type,x-opencode-ticket")
            self.send_header("Access-Control-Allow-Methods", "GET,POST,PUT,PATCH,DELETE,OPTIONS")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "authorization,content-type,x-opencode-ticket")
        self.send_header("Access-Control-Allow-Methods", "GET,POST,PUT,PATCH,DELETE,OPTIONS")
        self.end_headers()
        if self.command.upper() == "HEAD":
            return
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _drain_body(self) -> None:
        """Consume an unread request body before answering.

        HTTP/1.1 keeps the connection open. A response sent while the body is
        still in the socket leaves those bytes to be parsed as the *next*
        request line, which is exactly the `{"input":{...}}GET /api/...` and
        the 501/404 storm that followed. Every error path calls this.

        A handler that already read the body must not read it twice: the second
        read would block until the client times out. `_body_consumed` guards it.
        """
        if self._body_consumed:
            return
        try:
            length = int(self.headers.get("content-length") or 0)
        except ValueError:
            self._body_consumed = True
            return
        if length <= 0:
            self._body_consumed = True
            return
        if length > 4 * 1024 * 1024:
            # A body this large is not worth reading to save a connection;
            # close it instead so the next request starts clean.
            self._body_consumed = True
            self.close_connection = True
            return
        try:
            self.rfile.read(length)
        except OSError:
            self.close_connection = True
        self._body_consumed = True

    def _error(self, tag: str, message: str, status: int) -> None:
        self._drain_body()
        self._json(schema.error(tag, message), status)

    def _authorized(self) -> bool:
        password = self.state.password
        if not password:
            return True

        def accepted(candidate: str) -> bool:
            """The password itself, or a session token this password signed.

            The App stores whatever the pairing flow returned, so a token has
            to work everywhere the password does — otherwise the first request
            after pairing fails.
            """
            if not candidate:
                return False
            if hmac.compare_digest(candidate, password):
                return True
            return verify_session(candidate, password)

        header = self.headers.get("authorization", "")
        if not header:
            # Browsers pass a session token as a cookie after pairing.
            cookie = self.headers.get("cookie", "")
            for part in cookie.split(";"):
                name, _, value = part.strip().partition("=")
                if name in (SESSION_COOKIE, "agy_session") and value:
                    return accepted(unquote(value.strip()))
            return False
        if header.lower().startswith("basic "):
            try:
                decoded = base64.b64decode(header.split(" ", 1)[1]).decode("utf-8")
            except Exception:
                return False
            _, _, supplied = decoded.partition(":")
            return accepted(supplied)
        if header.lower().startswith("bearer "):
            return accepted(header.split(" ", 1)[1].strip())
        return False

    def do_OPTIONS(self) -> None:  # noqa: N802
        self._json({}, 204)

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch("GET")

    def do_HEAD(self) -> None:  # noqa: N802
        self._dispatch("HEAD")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")

    def do_PUT(self) -> None:  # noqa: N802
        self._dispatch("PUT")

    def do_PATCH(self) -> None:  # noqa: N802
        self._dispatch("PATCH")

    def do_DELETE(self) -> None:  # noqa: N802
        self._dispatch("DELETE")

    # -- routing ----------------------------------------------------------
    def _dispatch(self, method: str) -> None:
        self._body_consumed = False
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)

        # Pairing first: `/auth/connect/<code>` is not under /api, and the
        # session routes below would otherwise never see it.
        if path.startswith("/auth/connect/") and method == "GET":
            return self._handle_connect(unquote(path[len("/auth/connect/"):]))

        if path == "/api/connector/peer/invite" and method == "POST":
            return self._handle_peer_invite()
        if path == "/api/connector/peer/claim" and method == "POST":
            return self._handle_peer_claim()
        if path == "/api/connector/peers" and method == "GET":
            return self._handle_peers_list()
        if path == "/api/connector/peer/reload" and method == "POST":
            return self._handle_peer_reload()

        # Peer-qualified session IDs (`ses_<peer>~<uuid>`) are routed to the
        # owning connector before any local handler strips the namespace.
        if self._maybe_proxy_peer_session(method, path, parsed.query):
            return

        if path in ("/api/info", "/api/server/info") and method == "GET":
            return self._handle_info()
        if path == "/api/debug/bootstrap" and method == "GET":
            return self._handle_debug_bootstrap(query)
        if path == "/api/debug/events" and method == "GET":
            return self._handle_events(query)
        if path == "/api/debug/logs" and method == "POST":
            return self._handle_debug_logs()
        if path == "/api/project" and method == "GET":
            return self._handle_projects(query)
        if path.startswith("/api/project/") and method == "PATCH":
            return self._handle_project_update(unquote(path[len("/api/project/"):]))
        if path == "/api/worktree":
            if method == "GET":
                return self._handle_worktree_list(query)
            if method == "POST":
                return self._handle_worktree_create()
            if method == "DELETE":
                return self._handle_worktree_remove()
        if path == "/api/worktree/refresh" and method == "POST":
            return self._handle_worktree_refresh()
        if path == "/api/location" and method == "GET":
            return self._handle_location(query)
        if path == "/api/location/reload" and method == "POST":
            return self._handle_location_reload(query)
        if path == "/api/agent" and method == "GET":
            return self._handle_agents(query)
        if path.startswith("/api/agent/") and method == "GET":
            return self._handle_agent_get(unquote(path[len("/api/agent/"):]), query)
        if path == "/api/provider" and method == "GET":
            return self._handle_providers(query)
        if path.startswith("/api/provider/") and method == "GET":
            return self._handle_provider_get(unquote(path[len("/api/provider/"):]), query)
        if path == "/api/skill" and method == "GET":
            return self._handle_skills(query)
        skill_file_match = re.match(r"^/api/experimental/skill/([^/]+)/file/(.+)$", path)
        if skill_file_match and method == "GET":
            return self._handle_skill_file(
                unquote(skill_file_match.group(1)),
                unquote(skill_file_match.group(2)),
            )
        if path == "/api/config":
            if method == "GET":
                return self._handle_config()
            if method == "PATCH":
                return self._handle_config_update()
        if path == "/api/config/shell" and method == "GET":
            return self._handle_shells()
        if path == "/api/experimental/config":
            if method == "GET":
                return self._handle_experimental_config_get()
            if method == "PATCH":
                return self._handle_experimental_config_patch()
        if path == "/api/experimental/config/file" and method == "GET":
            return self._handle_experimental_config_file()
        if path == "/api/experimental/flag" and method == "GET":
            return self._handle_flags(query)
        if path == "/api/experimental/usage/limits" and method == "GET":
            return self._handle_usage_limits(query)
        if path == "/api/experimental/secret":
            if method == "GET":
                return self._handle_secret_list(query)
            if method == "PUT":
                return self._handle_secret_set(query)
            if method == "DELETE":
                return self._handle_secret_remove(query)
        if path == "/api/form" and method == "GET":
            return self._handle_forms(query)
        if path == "/api/model" and method == "GET":
            return self._handle_models(query)
        if path == "/api/model/default" and method == "GET":
            return self._handle_default_model(query)
        if path == "/api/command" and method == "GET":
            return self._handle_commands(query)
        if path == "/api/shell":
            if method == "GET":
                return self._handle_shell_list(query)
            if method == "POST":
                return self._handle_shell_start(query)
        shell_match = re.match(r"^/api/shell/([^/]+)(?:/(output))?$", path)
        if shell_match:
            sid = unquote(shell_match.group(1))
            sub = shell_match.group(2)
            if sub == "output" and method == "GET":
                return self._handle_shell_output(sid)
            if sub is None and method == "GET":
                return self._handle_shell_get(sid)
            if sub is None and method == "DELETE":
                return self._handle_shell_kill(sid)
        if path == "/api/plugin" and method == "GET":
            return self._handle_plugin_list(query)
        if path == "/api/plugin/reload" and method == "POST":
            return self._handle_plugin_reload(query)
        if path == "/api/plugin/state" and method == "GET":
            return self._handle_plugin_state(query)
        if path == "/api/integration" and method == "GET":
            return self._handle_integrations(query)
        if path.startswith("/api/integration/") and method == "POST":
            return self._handle_integration_action(path[len("/api/integration/"):])
        if path == "/api/reference" and method == "GET":
            return self._handle_reference(query)
        if path in ("/api/websearch", "/api/websearch/fetch") and method == "POST":
            return self._handle_websearch(path)
        if path == "/api/pty":
            if method == "GET":
                return self._location_wrapped(query, [])
            if method == "POST":
                return self._error("InvalidRequestError", "Persistent PTYs are not supported by connector", 400)
        if path.startswith("/api/pty/"):
            return self._error("NotFoundError", "PTY session not found", 404)
        if path == "/api/experimental/job" and method == "GET":
            return self._handle_jobs(query)
        if path == "/api/experimental/session/stats" and method == "GET":
            return self._handle_session_stats(query)
        if path == "/api/experimental/session/import" and method == "POST":
            return self._handle_session_import(query)
        exp_ses_match = re.match(
            r"^/api/experimental/session/([^/]+)/(wait|export|log|context(?:/files|/file/.*)?|terminal(?:/read)?|instructions(?:/load|/file|/entry(?:/[^/]+)?)?)$",
            path,
        )
        if exp_ses_match:
            sid = unquote(exp_ses_match.group(1))
            exp_tail = exp_ses_match.group(2)
            if exp_tail == "wait" and method == "POST":
                return self._handle_session_wait(sid)
            if exp_tail == "export" and method == "GET":
                return self._handle_session_export(sid)
            if exp_tail == "log" and method == "POST":
                return self._handle_noop_authorized(204)
            if exp_tail.startswith("context") and method == "GET":
                return self._handle_experimental_context(sid, exp_tail, query)
            if exp_tail.startswith("terminal") and method == "GET":
                return self._handle_experimental_terminal(sid, exp_tail)
            if exp_tail.startswith("instructions"):
                return self._handle_experimental_instructions(method, sid, exp_tail)
        if path == "/api/experimental/migration/v1" and method == "POST":
            return self._handle_noop_authorized(204)
        if path == "/api/experimental/automation":
            if method == "GET":
                return self._handle_authorized_empty_list(query)
            if method == "POST":
                return self._error("InvalidRequestError", "Automations are not supported here", 400)
        if path.startswith("/api/experimental/automation/"):
            return self._error("NotFoundError", "Automation not found", 404)
        if path == "/api/experimental/blob" or path.startswith("/api/experimental/blob/"):
            return self._error("NotFoundError", "Blob not found", 404)
        if path == "/api/experimental/media" or path.startswith("/api/experimental/media/"):
            return self._handle_experimental_media(path[len("/api/experimental/media/"):], method)
        if path == "/api/experimental/artifacts":
            return self._handle_authorized_empty_list(query, wrapped=False)
        if path.startswith("/api/experimental/artifacts/"):
            return self._error("NotFoundError", "Artifact not found", 404)
        if path.startswith("/api/rpc/") and method == "POST":
            return self._handle_rpc(path[len("/api/rpc/"):])
        if path.startswith("/api/fs/read/") and method in ("GET", "HEAD"):
            return self._handle_fs_read(path[len("/api/fs/read/"):], query)
        if path == "/api/fs/list" and method == "GET":
            return self._handle_fs_list(query)
        if path == "/api/fs/find" and method == "GET":
            return self._handle_fs_find(query)
        if path == "/api/experimental/fs/write" and method == "POST":
            return self._handle_fs_write(query)
        if path == "/api/experimental/fs/watch":
            if method == "POST":
                return self._handle_fs_watch(query, stop=False)
            if method == "DELETE":
                return self._handle_fs_watch(query, stop=True)
        if path == "/api/mcp":
            if method == "GET":
                return self._handle_mcp(query)
            if method == "PUT":
                return self._handle_mcp_add(query)
        mcp_match = re.match(r"^/api/mcp/([^/]+)/(enable|disable|connect|disconnect|auth(?:/callback)?)$", path)
        if mcp_match:
            return self._handle_mcp_action(method, unquote(mcp_match.group(1)), mcp_match.group(2), query)
        if path == "/api/vcs" and method == "GET":
            return self._handle_vcs_info(query)
        if path == "/api/vcs/status" and method == "GET":
            return self._handle_vcs_status(query)
        if path == "/api/vcs/branch" and method == "GET":
            return self._handle_vcs_branch(query)
        if path == "/api/vcs/diff" and method == "GET":
            return self._handle_vcs_diff(query)
        if path == "/api/vcs/init" and method == "POST":
            return self._handle_vcs_init(query)
        if path == "/api/vcs/base" and method == "GET":
            return self._handle_vcs_base(query)
        if path == "/api/credential":
            if method == "GET":
                return self._handle_credential_list()
            if method == "POST":
                return self._handle_credential_create()
        if path.startswith("/api/credential/"):
            return self._handle_credential_item(method, path[len("/api/credential/"):])
        if path == "/api/permission/request" and method == "GET":
            return self._handle_permission_requests(query)
        if path == "/api/permission/saved":
            if method == "GET":
                return self._handle_saved_permissions_list(query)
            if method == "POST":
                return self._handle_saved_permission_create(query)
        if path.startswith("/api/permission/saved/") and method == "DELETE":
            return self._handle_saved_permission_delete(unquote(path[len("/api/permission/saved/"):]))
        if path in ("/api/session/active", "/api/session/status") and method == "GET":
            return self._handle_active()
        if path in ("/api/session", "/api/experimental/session/search"):
            if method == "GET":
                return self._handle_session_list(query)
            if method == "POST" and path == "/api/session":
                return self._handle_session_create(query)
        if path == "/api/event" and method == "GET":
            return self._handle_events(query)
        if path == "/api/pair" and method == "POST":
            return self._handle_pair()

        match = re.match(
            r"^/api/session/([^/]+)(?:/(message|prompt|synthetic|command|skill|shell|inbox|interrupt"
            r"|background|compact|generate|view|fork|diff|permission|form|context|environment"
            r"|agent|model|move|revert/stage|revert/commit|revert)(?:/([^/]+))?(?:/([^/]+))?)?$",
            path,
        )
        if match:
            session_id_value = unquote(match.group(1))
            tail = match.group(2)
            extra = unquote(match.group(3)) if match.group(3) else None
            sub_action = unquote(match.group(4)) if match.group(4) else None
            if tail is None:
                if method == "GET":
                    return self._handle_session_get(session_id_value)
                if method == "PATCH":
                    return self._handle_session_update(session_id_value)
                if method == "DELETE":
                    return self._handle_session_remove(session_id_value)
            if tail == "message" and method == "GET":
                if extra:
                    return self._handle_message_get(session_id_value, extra)
                return self._handle_messages(session_id_value, query)
            if tail == "prompt" and method == "POST":
                return self._handle_prompt(session_id_value)
            if tail in ("synthetic", "command", "skill") and method == "POST":
                return self._handle_session_text_action(session_id_value, tail)
            if tail == "shell" and method == "POST":
                return self._handle_session_shell(session_id_value)
            if tail == "fork" and method == "POST":
                return self._handle_session_fork(session_id_value)
            if tail == "inbox":
                if method == "GET":
                    return self._handle_inbox_list(session_id_value)
                if method == "POST" and not extra:
                    return self._handle_prompt(session_id_value)
                if method == "DELETE" and extra:
                    return self._handle_inbox_cancel(session_id_value, extra)
                if method == "POST" and extra and sub_action in ("steer", "queue"):
                    return self._handle_inbox_delivery(session_id_value, extra, sub_action)
                if method == "PATCH" and extra and not sub_action:
                    body = self._read_json(allow_empty=True) or {}
                    mode = body.get("delivery") if body.get("delivery") in ("steer", "queue") else "steer"
                    return self._handle_inbox_delivery(session_id_value, extra, mode)
            if tail == "interrupt" and method == "POST":
                return self._handle_interrupt(session_id_value)
            if tail == "background" and method == "POST":
                return self._handle_noop(204)
            if tail == "compact" and method == "POST":
                return self._handle_session_compact(session_id_value)
            if tail == "generate" and method == "POST":
                return self._handle_session_generate(session_id_value)
            if tail == "view" and method == "POST":
                return self._handle_session_view(session_id_value)
            if tail == "diff" and method == "GET":
                return self._handle_session_diff(session_id_value)
            if tail == "context" and method == "GET":
                return self._handle_session_context(session_id_value)
            if tail == "environment":
                if method == "GET":
                    return self._handle_session_env_get(session_id_value)
                if method in ("PUT", "PATCH"):
                    return self._handle_session_env_set(session_id_value, replace=(method == "PUT"))
                if method == "DELETE":
                    return self._handle_session_env_delete(session_id_value)
            if tail == "permission":
                if method == "GET":
                    if extra:
                        return self._handle_session_permission_get(session_id_value, extra)
                    return self._handle_session_permissions(session_id_value)
                if method == "POST":
                    if extra:
                        return self._handle_session_permission_reply(session_id_value, extra)
                    return self._handle_session_permission_create(session_id_value)
            if tail == "form":
                if method == "GET":
                    return self._handle_session_forms(session_id_value)
                if method == "POST" and extra:
                    return self._handle_session_form_reply(session_id_value, extra)
            if tail == "revert/stage" and method == "POST":
                return self._handle_revert_stage(session_id_value)
            if tail == "revert/commit" and method == "POST":
                return self._handle_revert_commit(session_id_value)
            if tail == "revert" and method == "DELETE":
                return self._handle_revert_clear(session_id_value)
            if tail == "agent" and method == "POST":
                return self._handle_session_agent(session_id_value)
            if tail == "model" and method == "POST":
                return self._handle_session_model(session_id_value)
            if tail == "move" and method == "POST":
                return self._handle_session_move(session_id_value)

        # Anything else: an explicit 404 rather than a silent hang.
        self._error("NotFoundError", f"No route for {method} {path}", 404)

    # -- endpoints --------------------------------------------------------
    def _handle_info(self) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        host = self.headers.get("host") or f"127.0.0.1:{self.server.server_address[1]}"
        urls = [f"http://{host}"]
        payload = schema.server_info(
            version=self.state.version,
            urls=urls,
            tmp=self.state.tmp_dir,
            hostname=self.state.hostname,
            pid=os.getpid(),
        )
        self._json(payload)

    def _handle_pair(self) -> None:
        """`POST /api/pair` — a single-use code, valid for five minutes.

        Returning the password here (as an earlier version did) made the App
        store the long-lived secret in place of a token, and left the
        `/auth/connect/<code>` link that `opencode pair` prints dead.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if not self.state.password:
            return self._error("ForbiddenError",
                               "Pairing needs a password; start with --password", 403)
        self._json(self.state.pairing.issue())

    def _handle_connect(self, code: str) -> None:
        """`GET /auth/connect/<code>` — redeem a code for a session token.

        Browsers get a cookie and a redirect to the app; a JSON client gets
        `{token}`. Either way the code is spent, so a leaked link cannot be
        replayed. The wording of the failure matches opencode's, which the App
        shows verbatim.
        """
        password = self.state.password
        if not password:
            return self._error("ForbiddenError",
                               "Pairing needs a password; start with --password", 403)
        if not self.state.pairing.consume(code):
            return self._error(
                "UnauthorizedError",
                "This pairing link expired or was already used. "
                "Run agy-connector pair to get a new one.",
                401,
            )

        token = issue_session(password)
        if not token:
            return self._error("UnauthorizedError", "Cannot issue a session token", 401)

        accept = self.headers.get("accept", "")
        if "text/html" in accept:
            cookie = (f"{SESSION_COOKIE}={quote(token)}; Path=/; HttpOnly; "
                      f"SameSite=Lax; Max-Age={SESSION_TTL_SECONDS}")
            self.send_response(HTTPStatus.FOUND)
            self.send_header("Location", "/")
            self.send_header("Set-Cookie", cookie)
            self.send_header("Content-Length", "0")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            return
        self._json({"token": token})

    def _handle_peers_list(self) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._json({"data": self.state.peer_store.list()})

    def _handle_peer_invite(self) -> None:
        """Issue a one-time code another connector can redeem to pair back."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._drain_body()
        self._json(self.state.peer_invites.issue())

    def _handle_peer_claim(self) -> None:
        """Redeem a peer invite; authenticated by the one-time code itself."""
        body = self._read_json()
        if body is None:
            return
        code = str(body.get("code") or "").strip()
        if not code or not self.state.peer_invites.consume(code):
            return self._error("UnauthorizedError", "Invalid or expired peer invite", 401)
        url = str(body.get("url") or "").strip()
        name = str(body.get("name") or "").strip() or None
        if not url:
            return self._error("InvalidRequestError", "url is required", 400)
        peer_token = body.get("token")
        self.state.peer_store.add(url, name, peer_token if isinstance(peer_token, str) else None)
        self.state.reload_peers()
        password = self.state.password
        issued = issue_session(password) if password else ""
        self._json({"data": {
            "name": name or URL_HOST(url),
            "url": url,
            "token": issued,
        }})

    def _handle_peer_reload(self) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._drain_body()
        self.state.reload_peers()
        self._json({}, 204)

    def _read_raw_body(self, max_bytes: int = 4 * 1024 * 1024) -> Optional[bytes]:
        try:
            length = int(self.headers.get("content-length") or 0)
        except ValueError:
            length = 0
        if length <= 0:
            self._body_consumed = True
            return b""
        if length > max_bytes:
            self._body_consumed = True
            self.close_connection = True
            self._error("InvalidRequestError", "Body too large", 413)
            return None
        raw = self.rfile.read(length)
        self._body_consumed = True
        return raw

    def _send_raw_response(self, status: int, payload: bytes,
                           content_type: str = "") -> None:
        self.send_response(status)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "authorization,content-type,x-opencode-ticket")
        self.send_header("Access-Control-Allow-Methods", "GET,POST,PUT,PATCH,DELETE,OPTIONS")
        if status in (204, 304):
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_header("Content-Type", content_type or "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        try:
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _maybe_proxy_peer_session(self, method: str, path: str,
                                  raw_query: str) -> bool:
        match = re.match(
            r"^/(api|api/experimental)/session/([^/]+)(/.*)?$", path
        )
        if not match:
            return False
        sid = unquote(match.group(2))
        if "~" not in sid:
            return False
        if not self._authorized():
            self._error("UnauthorizedError", "Authentication required", 401)
            return True
        # Never bounce a peer-forwarded request into another peer (A<->B loop).
        if self.headers.get(PEER_HOP_HEADER):
            self._error("SessionNotFoundError", "Session not found", 404)
            return True
        peer = self.state.peer_for_session(sid)
        if peer is None:
            self._error("SessionNotFoundError", "Session not found", 404)
            return True
        body = self._read_raw_body(max_bytes=MAX_PROMPT_BODY_BYTES)
        if body is None:
            return True
        local_id = peer.unqualify(sid)
        prefix = "/api/experimental/session" if match.group(1) == "api/experimental" else "/api/session"
        rest = match.group(3) or ""
        remote_path = f"{prefix}/{quote(local_id, safe='')}{rest}"
        forward_timeout = max(float(getattr(peer, "timeout", 2.5) or 2.5), 60.0) if body else None
        status, raw, content_type = peer.forward(
            method,
            remote_path,
            query_string=raw_query,
            body=body if method in ("POST", "PUT", "PATCH", "DELETE") else None,
            content_type=self.headers.get("content-type"),
            timeout=forward_timeout,
        )
        if status == 0:
            self._error("BadGatewayError", f"Peer {peer.name} is unreachable", 502)
            return True
        if status == 200 and method == "GET" and not rest and raw:
            try:
                payload = json.loads(raw.decode("utf-8"))
                if isinstance(payload, dict) and isinstance(payload.get("data"), dict):
                    payload["data"]["id"] = peer.qualify(payload["data"].get("id", local_id))
                    metadata = dict(payload["data"].get("metadata") or {})
                    metadata["peer"] = peer.name
                    metadata["peerURL"] = peer.url
                    payload["data"]["metadata"] = metadata
                    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            except (UnicodeDecodeError, json.JSONDecodeError):
                pass
        self._send_raw_response(status, raw, content_type)
        return True

    def _default_workspace_dir(self) -> str:
        newest = self.state.source.list_conversations(limit=1)
        return (_first_directory(newest[0].workspace) if newest else "") or os.path.expanduser("~")

    def _location_dir(self, query: Dict[str, List[str]]) -> str:
        return _query_directory(query) or self._default_workspace_dir()

    def _location_wrapped(self, query: Dict[str, List[str]], data: Any) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._json({"location": {"directory": self._location_dir(query)}, "data": data})

    def _git_vcs_root(self, directory: str) -> Tuple[str, Optional[str]]:
        if directory and os.path.isdir(directory):
            top = self._git(directory, "rev-parse", "--show-toplevel")
            if top and top.strip():
                return top.strip(), "git"
        return directory, None

    def _all_projects_dict(self) -> Dict[str, Dict[str, Any]]:
        projects: Dict[str, Dict[str, Any]] = {}
        for meta in self.state.source.list_conversations(limit=500):
            sid = self.state.session_id_for_conversation(meta.conversation_id)
            if self.state.meta_store.is_deleted(sid):
                continue
            ov = self.state.meta_store.get_session(sid)
            directory = ov.get("directory") or _first_directory(meta.workspace)
            if not directory:
                continue
            project_id = _canonical_project_id(directory, ov.get("project_id"), meta.project_id)
            if project_id in projects:
                if meta.last_modified_ms > projects[project_id]["time"]["updated"]:
                    projects[project_id]["time"]["updated"] = meta.last_modified_ms
                continue
            projects[project_id] = schema.project_info(
                project_id=project_id,
                canonical=directory,
                created=meta.last_modified_ms,
                updated=meta.last_modified_ms,
                name=os.path.basename(directory.rstrip("/")) or directory,
            )
        for sid in self.state.session_ids():
            local = self.state.lookup_session(sid)
            if not local:
                continue
            directory = (local.get("location") or {}).get("directory")
            if not directory:
                continue
            pid = _canonical_project_id(directory, local.get("projectID"))
            t = local.get("time") or {}
            created = int(t.get("created") or schema.now_ms())
            updated = int(t.get("updated") or created)
            if pid not in projects:
                projects[pid] = schema.project_info(
                    project_id=pid,
                    canonical=directory,
                    created=created,
                    updated=updated,
                    name=os.path.basename(directory.rstrip("/")) or directory,
                )
        for stored in self.state.meta_store.list_projects():
            pid = stored["id"]
            if pid in projects:
                merged = dict(projects[pid])
                for key in ("name", "icon", "commands", "vcs", "sandboxes"):
                    if key in stored and stored[key] is not None:
                        merged[key] = stored[key]
                stored_time = stored.get("time") or {}
                if stored_time.get("updated", 0) > merged["time"].get("updated", 0):
                    merged["time"] = dict(merged["time"])
                    merged["time"]["updated"] = stored_time["updated"]
                if stored_time.get("archived") is not None:
                    merged["time"] = dict(merged["time"])
                    merged["time"]["archived"] = stored_time["archived"]
                projects[pid] = merged
            else:
                projects[pid] = stored
        return projects

    def _session_exists(self, session_id_value: str) -> Optional[Tuple[Optional[str], Optional[Dict[str, Any]]]]:
        """Return ``(conversation_uuid, local_info)`` if session exists and isn't deleted."""
        if self.state.meta_store.is_deleted(session_id_value):
            return None
        local = self.state.lookup_session(session_id_value)
        conv = schema.conversation_id(session_id_value)
        if local is not None:
            return self.state.conversation_for_session(session_id_value) or conv, local
        if conv is not None and self.state.source.exists(conv):
            return conv, None
        return None

    def _handle_projects(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/project` — the App's project switcher."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        archived_raw = (query.get("archived") or [None])[0]
        items = list(self._all_projects_dict().values())
        if archived_raw == "true":
            items = [p for p in items if (p.get("time") or {}).get("archived") is not None]
        elif archived_raw == "false":
            items = [p for p in items if (p.get("time") or {}).get("archived") is None]
        items.sort(key=lambda p: (p.get("time") or {}).get("updated", 0), reverse=True)
        self._json(items)

    def _handle_location(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/location` — resolve & register the requested project directory."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        requested = _query_directory(query)
        directory = requested or self._default_workspace_dir()
        root, vcs = self._git_vcs_root(directory)
        pid = _project_id_for(root)
        if requested and os.path.isdir(directory):
            self.state.meta_store.register_project(
                directory,
                worktree=root,
                vcs=vcs,
                sandbox=(directory if os.path.abspath(directory) != os.path.abspath(root) else None),
                project_id=pid,
            )
        self._json(schema.location_info(directory, pid, canonical=root))

    def _handle_agents(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/agent` — wrapped as `{location, data}` per Location.response."""
        self._location_wrapped(query, self.state.catalog.list_agents())

    def _handle_agent_get(self, agent_id: str, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        agents = self.state.catalog.list_agents()
        canon_req = accounts_catalog.canonical_agent_id(agent_id)
        agent = next(
            (
                a
                for a in agents
                if a["id"] == agent_id
                or a["name"] == agent_id
                or accounts_catalog.canonical_agent_id(a["id"]) == canon_req
            ),
            None,
        )
        if agent is None and agent_id == "antigravity" and agents:
            agent = agents[0]
        if agent is None:
            return self._error("AgentNotFoundError", f"Agent not found: {agent_id}", 404)
        self._json({"location": {"directory": self._location_dir(query)}, "data": agent})

    def _handle_providers(self, query: Dict[str, List[str]]) -> None:
        self._location_wrapped(query, self.state.catalog.list_providers())

    def _handle_provider_get(self, provider_id: str, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        providers = self.state.catalog.list_providers()
        provider = next((p for p in providers if p["id"] == provider_id), None)
        if provider is None and provider_id == "antigravity":
            provider = schema.provider_info("antigravity", "Antigravity")
        if provider is None:
            return self._error("ProviderNotFoundError", f"Provider not found: {provider_id}", 404)
        self._json({"location": {"directory": self._location_dir(query)}, "data": provider})

    def _handle_skills(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = self._location_dir(query)
        dirs = list(self.state.skill_dirs)
        ws_skills = os.path.join(directory, ".agents", "skills")
        if self.state.skill_dirs and os.path.isdir(ws_skills) and ws_skills not in dirs:
            dirs.insert(0, ws_skills)
        self._json({"location": {"directory": directory}, "data": discover_skills(dirs)})

    def _handle_skill_file(self, skill_id: str, rel_path: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        content = read_skill_file(self.state.skill_dirs, skill_id, rel_path)
        if content is None:
            return self._error("FileNotFoundError", f"File not found: {rel_path}", 404)
        self._json({"content": content})

    def _handle_config(self) -> None:
        """`GET /api/config` — return stored config entries."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        cfg = self.state.meta_store.get_config()
        self._json([{"data": cfg}] if cfg else [])

    def _handle_config_update(self) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json(allow_empty=True)
        if body is None:
            return
        updated = self.state.meta_store.update_config(body)
        self._json(updated)

    def _handle_experimental_config_get(self) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._json({"data": self.state.meta_store.get_config()})

    def _handle_experimental_config_patch(self) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json(allow_empty=True)
        if body is None:
            return
        self._json({"data": self.state.meta_store.update_config(body)})

    def _handle_experimental_config_file(self) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        path = str(self.state.meta_store.meta_path)
        self._json({"path": path, "exists": os.path.isfile(path)})

    def _handle_flags(self, query: Dict[str, List[str]]) -> None:
        self._location_wrapped(query, self.state.meta_store.flags())

    def _handle_usage_limits(self, query: Dict[str, List[str]]) -> None:
        self._location_wrapped(query, None)

    def _require_secrets_enabled(self) -> bool:
        if not self.state.meta_store.flags().get("env_secrets", True):
            self._error("ForbiddenError", "Environment secrets are disabled; enable experimental.env_secrets.", 403)
            return False
        return True

    def _handle_secret_list(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if not self._require_secrets_enabled():
            return
        scope = (query.get("scope") or [None])[0]
        project_id = (query.get("projectID") or [None])[0]
        self._json({"data": self.state.meta_store.list_secrets(scope=scope, project_id=project_id)})

    def _handle_secret_set(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if not self._require_secrets_enabled():
            return
        body = self._read_json()
        if body is None:
            return
        try:
            summary = self.state.meta_store.set_secret(
                name=str(body.get("name") or ""),
                value=str(body.get("value") or ""),
                scope=str(body.get("scope") or "global"),
                project_id=body.get("projectID"),
            )
        except ValueError as exc:
            return self._error("InvalidRequestError", str(exc), 400)
        self.state.events.publish("env_secret.updated", {
            "name": summary["name"],
            "scope": summary["scope"],
            **({"projectID": summary["projectID"]} if summary.get("projectID") else {}),
        })
        self._json({"data": summary})

    def _handle_secret_remove(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if not self._require_secrets_enabled():
            return
        name = (query.get("name") or [""])[0]
        scope = (query.get("scope") or ["global"])[0]
        project_id = (query.get("projectID") or [None])[0]
        if not name:
            return self._error("InvalidRequestError", "name is required", 400)
        self.state.meta_store.remove_secret(name=name, scope=scope, project_id=project_id)
        self._json({}, 204)

    def _handle_debug_bootstrap(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = self._location_dir(query)
        self._json({
            "info": schema.server_info(
                version=self.state.version,
                urls=[f"http://{self.headers.get('Host') or '127.0.0.1'}"],
                tmp=self.state.tmp_dir,
                hostname=self.state.hostname,
                pid=os.getpid(),
            ),
            "location": schema.location_info(directory, _project_id_for(directory)),
            "projects": list(self._all_projects_dict().values()),
            "flags": self.state.meta_store.flags(),
        })

    def _handle_debug_logs(self) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._drain_body()
        self._json({}, 204)

    def _handle_noop_authorized(self, status: int = 204) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._drain_body()
        self._json({}, status)

    def _handle_authorized_empty_list(self, query: Dict[str, List[str]], wrapped: bool = True) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if wrapped:
            return self._json({"location": {"directory": self._location_dir(query)}, "data": []})
        self._json({"data": []})

    def _handle_active(self) -> None:
        """`GET /api/session/active` — sessions whose agent is running."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._json(schema.active_sessions(self.state.active_session_ids()))

    def _handle_session_wait(self, session_id_value: str) -> None:
        """`POST /api/experimental/session/<id>/wait` — block until idle, then 204."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._read_json(allow_empty=True) is None:
            return
        conv = self.state.conversation_for_session(session_id_value) or schema.conversation_id(session_id_value)
        if conv is None:
            if self._from_peer(session_id_value) is not None:
                return self._json({}, HTTPStatus.NO_CONTENT)
            return self._error("InvalidRequestError", "Malformed session id", 400)
        if (self.state.lookup_session(session_id_value) is None
                and not self.state.source.exists(conv)):
            return self._error("SessionNotFoundError", "Session not found", 404)
        self.state.wait_session(session_id_value)
        self._json({}, HTTPStatus.NO_CONTENT)

    # -- endpoints the App calls beyond listing ------------------------------
    def _handle_noop(self, status: int = 204) -> None:
        """A mutation the connector has no state for, answered honestly.

        The App validates every response against a schema, so a wrong shape is
        worse than an empty one. 204 means "accepted, nothing to report",
        which is true: there is no agent loop here to interrupt, no revert
        boundary to stage, no model to switch.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._json({}, status)

    def _handle_session_update(self, session_id_value: str) -> None:
        """`PATCH /api/session/<id>` — persist rename/archive/metadata/permissions."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        conv = schema.conversation_id(session_id_value)
        if conv is None and self.state.lookup_session(session_id_value) is None:
            return self._error("InvalidRequestError", "Malformed session id", 400)
        found = self._session_exists(session_id_value)
        if found is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        body = self._read_json(allow_empty=True)
        if body is None:
            return
        updates: Dict[str, Any] = {}
        new_title: Optional[str] = None
        if "title" in body and isinstance(body["title"], str):
            stripped = body["title"].strip()
            if not stripped:
                resolved_conv = (self.state.conversation_for_session(session_id_value)
                                 or conv)
                if resolved_conv:
                    stripped = (self.state.source.first_user_message(
                        resolved_conv
                    ) or "").strip()[:120]
            if stripped:
                new_title = stripped
                updates["title"] = stripped
        archive_event: Optional[str] = None
        if "archived" in body:
            if body["archived"] is True:
                updates["archived"] = schema.now_ms()
                archive_event = "session.archived"
            elif isinstance(body["archived"], int) and body["archived"] > 0:
                updates["archived"] = int(body["archived"])
                archive_event = "session.archived"
            elif body["archived"] in (False, None):
                updates["archived"] = None
                archive_event = "session.unarchived"
        new_meta: Optional[Dict[str, Any]] = None
        if "metadata" in body and isinstance(body["metadata"], dict):
            new_meta = body["metadata"]
            updates["metadata"] = new_meta
        has_permissions = "permissions" in body
        if has_permissions:
            updates["permissions"] = body["permissions"]

        if updates:
            self.state.meta_store.set_session_fields(session_id_value, updates)
        local = self.state.lookup_session(session_id_value)
        if local is not None:
            with self.state._lock:
                self.state._sessions[session_id_value] = local

        if new_title is not None:
            resolved_conv = (self.state.conversation_for_session(session_id_value)
                             or conv)
            if resolved_conv:
                self.state.source.sync_conversation_title(resolved_conv, new_title)
            self.state.events.publish("session.renamed", {
                "sessionID": session_id_value,
                "title": new_title,
            })
        if archive_event is not None:
            self.state.events.publish(archive_event, {"sessionID": session_id_value})
        if new_meta is not None:
            self.state.events.publish("session.metadata.updated", {
                "sessionID": session_id_value,
                "metadata": new_meta,
            })
        if has_permissions:
            self.state.events.publish("session.permissions", {
                "sessionID": session_id_value,
                "permissions": body["permissions"],
            })
        self._json({}, 204)

    def _handle_session_remove(self, session_id_value: str) -> None:
        """`DELETE /api/session/<id>` — soft-delete locally or remove local session."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        conv = schema.conversation_id(session_id_value)
        if conv is None and self.state.lookup_session(session_id_value) is None:
            return self._error("InvalidRequestError", "Malformed session id", 400)
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        with self.state._lock:
            self.state._sessions.pop(session_id_value, None)
        self.state.meta_store.mark_deleted(session_id_value)
        self.state.drop_headless_session(session_id_value)
        self.state.events.publish("session.deleted", {"sessionID": session_id_value})
        self._json({}, 204)

    def _hydrate_fallback_messages(self, session_id_value: str) -> List[Dict[str, Any]]:
        """Copy fallback transcript and attach prompt-record files/metadata."""
        raw = self.state.meta_store.get_session(session_id_value).get("fallback_messages") or []
        out = copy.deepcopy(raw)
        for message in out:
            if not isinstance(message, dict) or message.get("type") != "user":
                continue
            fields = self.state.attachments.user_message_fields(str(message.get("id") or ""))
            if fields is None:
                continue
            text, metadata, files = fields
            message["text"] = text
            if metadata:
                message["metadata"] = metadata
            if files:
                message["files"] = files
        return out

    @staticmethod
    def _strip_message_files(messages: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Keep connector-meta.json small; prompt records hold the blobs."""
        cleaned: List[Dict[str, Any]] = []
        for message in messages:
            if isinstance(message, dict) and "files" in message:
                entry = copy.deepcopy(message)
                entry.pop("files", None)
                cleaned.append(entry)
            else:
                cleaned.append(message)
        return cleaned

    def _handle_message_get(self, session_id_value: str, message_id: str) -> None:
        """`GET /api/session/<id>/message/<msgID>` — one message by ID."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        conversation = self.state.conversation_for_session(session_id_value)
        local = self.state.lookup_session(session_id_value)
        if conversation is None or (local is None and not self.state.source.exists(conversation)):
            return self._error("SessionNotFoundError", "Session not found", 404)
        if self.state.source.exists(conversation):
            messages = self._conversation_messages(conversation)
        else:
            messages = self._hydrate_fallback_messages(session_id_value)
        for message in messages:
            if message["id"] == message_id:
                return self._json({"data": message})
        self._error("MessageNotFoundError", "Message not found", 404)

    @staticmethod
    def _message_cursor_info(message: Dict[str, Any],
                             messages: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Semantic anchor metadata so cursors survive client-ID rebinding."""
        kind = str(message.get("type") or "")
        created = int(((message.get("time") or {}).get("created")) or 0)
        ordinal = 0
        for candidate in messages:
            if candidate is message:
                break
            if str(candidate.get("type") or "") == kind and int(
                ((candidate.get("time") or {}).get("created")) or 0
            ) == created:
                ordinal += 1
        return {"kind": kind, "created": created, "ordinal": ordinal}

    def _resolve_message_anchor(self, messages: List[Dict[str, Any]],
                                decoded: Dict[str, Any]) -> Optional[int]:
        for position, message in enumerate(messages):
            if message["id"] == decoded["id"]:
                return position
        if "kind" not in decoded or "created" not in decoded:
            return None
        kind = decoded.get("kind")
        created = int(decoded.get("created", 0))
        ordinal = int(decoded.get("ordinal", 0))
        seen = 0
        for position, message in enumerate(messages):
            if str(message.get("type") or "") != kind:
                continue
            if int(((message.get("time") or {}).get("created")) or 0) != created:
                continue
            if seen == ordinal:
                return position
            seen += 1
        # Fall back to the closest same-kind timestamp if exact ordinal shifted.
        best: Optional[int] = None
        best_delta = None
        for position, message in enumerate(messages):
            if str(message.get("type") or "") != kind:
                continue
            delta = abs(int(((message.get("time") or {}).get("created")) or 0) - created)
            if best_delta is None or delta < best_delta:
                best_delta = delta
                best = position
        if best is not None and best_delta is not None and best_delta <= 2000:
            return best
        return None

    def _conversation_messages(self, conversation: str) -> List[Dict[str, Any]]:
        """The whole transcript, oldest first, idle marker last.

        `time_ms` comes from each step's metadata. Using `now_ms()` here gave
        every message the same `time.created` (the request time), which left
        the App unable to order the transcript at all.

        The idle marker is part of this list rather than something the page
        handler tacks on: the App pages through the transcript by cursor, and a
        message that only exists on page one would vanish the moment the user
        scrolled back.
        """
        source = self.state.source
        conv_session_id = self.state.session_id_for_conversation(conversation)
        # Resolve the session's agent/model once per transcript, not once per
        # assistant/tool message: a long conversation has thousands of turns
        # and each lookup rebuilds the account/quota catalog.
        agent_id, model_ref = self.state.session_agent_and_model(conv_session_id)

        # Signatursgebundener Transkript-Cache: Die App pollt die neueste Seite
        # bei jedem Watch-Tick. Solange DB-Signatur, Client-Bindungen, offene
        # Inbox-Prompts und Agent/Modell-Auswahl unverändert sind, ist das
        # fertig gebaute Transkript identisch und muss nicht neu geparst werden.
        signature_fn = getattr(source, "signature", None)
        signature = signature_fn(conversation) if callable(signature_fn) else None
        cache_key: Optional[Tuple[Any, ...]] = None
        if signature is not None:
            with self.state._lock:
                bindings = tuple(sorted(
                    (idx, msg_id)
                    for (conv, idx), msg_id in self.state._user_idx_ids.items()
                    if conv == conversation
                ))
                has_unbound_pending = any(
                    entry.get("conversation") == conversation
                    and entry.get("bound_idx") is None
                    for entries in self.state._pending_inbox.values()
                    for entry in entries
                )
            if not has_unbound_pending:
                cache_key = (
                    signature,
                    conv_session_id,
                    bindings,
                    agent_id,
                    model_ref.get("id"),
                    model_ref.get("providerID"),
                    self.state.attachments.revision,
                )
                with self.state._transcript_lock:
                    cached = self.state._transcript_cache.get(conversation)
                if cached is not None and cached[0] == cache_key:
                    return cached[1]

        turns = source.turns(conversation, include_tools=True)
        self.state.reconcile_user_turns(conversation, turns)
        unbound = self.state.delivered_unbound_prompts(conversation)
        unbound_pos = 0
        messages: List[Dict[str, Any]] = []

        def _append_unbound(entry: Dict[str, Any], upper_bound: Optional[int] = None) -> None:
            prev_ts = messages[-1]["time"]["created"] if messages else None
            ts = int(entry["created"])
            if prev_ts is not None and ts <= prev_ts:
                ts = prev_ts + 1
            if upper_bound is not None and ts >= upper_bound and (prev_ts is None or upper_bound - 1 > prev_ts):
                ts = upper_bound - 1
            messages.append(schema.user_message(
                entry["id"], ts, entry["text"],
                metadata=entry.get("metadata"), files=entry.get("files"),
            ))

        for turn in turns:
            created = turn.get("time_ms")
            if created is None:
                created = turn["idx"]
            while unbound_pos < len(unbound) and turn["idx"] > unbound[unbound_pos]["min_idx"]:
                _append_unbound(unbound[unbound_pos], upper_bound=created)
                unbound_pos += 1
            role = turn["role"]
            if role == "user":
                uid = self.state.user_message_id(conversation, turn["idx"], created)
                fields = self.state.attachments.user_message_fields(uid)
                if fields is not None:
                    ui_text, metadata, files = fields
                    messages.append(schema.user_message(
                        uid, created, ui_text, metadata=metadata, files=files,
                    ))
                else:
                    messages.append(schema.user_message(
                        uid,
                        created,
                        turn["text"],
                    ))
            elif role == "tool":
                tool = turn["tool"]
                completed = created if tool["state_status"] != "running" else None
                messages.append(schema.assistant_message(
                    schema.message_id(conversation, turn["idx"], "t", created),
                    created,
                    [schema.tool_part(
                        tool["id"],
                        tool["name"],
                        tool["input"],
                        tool["state_status"],
                        created,
                        output=tool["output"],
                        error_message=tool["error_message"],
                        metadata=tool.get("metadata"),
                    )],
                    completed=completed,
                    agent=agent_id,
                    model_id=model_ref["id"],
                    provider_id=model_ref["providerID"],
                ))
            else:
                completed = created if int(turn.get("status", 3)) >= 3 else None
                messages.append(schema.assistant_message(
                    schema.message_id(conversation, turn["idx"], "a", created),
                    created,
                    [schema.text_part(turn["text"])],
                    completed=completed,
                    agent=agent_id,
                    model_id=model_ref["id"],
                    provider_id=model_ref["providerID"],
                ))
        if turns:
            last = turns[-1]
            last_time = last.get("time_ms")
            if last_time is None:
                last_time = last["idx"]
            messages.append(schema.idle_message(
                schema.message_id(conversation, last["idx"], "i", last_time),
                last_time,
                "failed" if last.get("error") else "succeeded",
            ))
        while unbound_pos < len(unbound):
            _append_unbound(unbound[unbound_pos])
            unbound_pos += 1
        if cache_key is not None:
            with self.state._transcript_lock:
                self.state._transcript_cache[conversation] = (cache_key, messages)
                if conversation in self.state._transcript_order:
                    self.state._transcript_order.remove(conversation)
                self.state._transcript_order.append(conversation)
                while len(self.state._transcript_order) > self.state._transcript_max_entries:
                    evicted = self.state._transcript_order.pop(0)
                    self.state._transcript_cache.pop(evicted, None)
        return messages

    def _handle_inbox_list(self, session_id_value: str) -> None:
        """`GET /api/session/<id>/inbox` — return queued undelivered prompts."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if schema.conversation_id(session_id_value) is None \
                and self.state.lookup_session(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        self._json({"data": self.state.pending_inbox(session_id_value)})

    def _handle_interrupt(self, session_id_value: str) -> None:
        """`POST /api/session/<id>/interrupt` — stop an active execution if running."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._drain_body()
        if schema.conversation_id(session_id_value) is None \
                and self.state.lookup_session(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        interrupted = self.state.interrupt_session(session_id_value)
        self._json({"interrupted": interrupted})

    def _handle_session_diff(self, session_id_value: str) -> None:
        """`GET /api/session/<id>/diff` — `{data: []}`.

        Antigravity does not record per-turn file snapshots the way opencode
        does, so there is no diff to report. An empty list decodes cleanly.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if schema.conversation_id(session_id_value) is None \
                and self.state.lookup_session(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        self._json({"data": []})

    def _handle_session_permissions(self, session_id_value: str) -> None:
        """`GET /api/session/<id>/permission` — pending permission requests."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None and schema.conversation_id(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        self._json({"data": self.state.meta_store.list_permissions(session_id=session_id_value)})

    def _handle_session_permission_create(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        body = self._read_json()
        if body is None:
            return
        if body.get("id") and self.state.meta_store.get_permission(str(body["id"])) is not None:
            return self._error("ConflictError", f"Permission request already pending: {body['id']}", 409)
        record = self.state.meta_store.create_permission({
            **body,
            "sessionID": session_id_value,
        })
        self.state.events.publish("permission.asked", record)
        self._json({"data": record})

    def _handle_session_permission_get(self, session_id_value: str, request_id: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        item = self.state.meta_store.get_permission(request_id)
        if item is None or item.get("sessionID") != session_id_value:
            return self._error("PermissionNotFoundError", f"Permission request not found: {request_id}", 404)
        self._json({"data": item})

    def _handle_session_permission_reply(self, session_id_value: str, request_id: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        item = self.state.meta_store.get_permission(request_id)
        if item is None or item.get("sessionID") != session_id_value:
            return self._error("PermissionNotFoundError", f"Permission request not found: {request_id}", 404)
        body = self._read_json(allow_empty=True)
        if body is None:
            return
        self.state.meta_store.remove_permission(request_id)
        decision = body.get("decision") or body.get("reply") or "once"
        if decision == "always":
            self.state.meta_store.add_saved_permission({
                "action": item.get("action"),
                "resources": item.get("resources") or [],
                "decision": "allow",
                "metadata": item.get("metadata") or {},
            })
        self.state.events.publish("permission.replied", {
            "sessionID": session_id_value,
            "requestID": request_id,
            "reply": decision,
        })
        self._json({}, 204)

    def _handle_saved_permissions_list(self, query: Dict[str, List[str]]) -> None:
        self._location_wrapped(query, self.state.meta_store.list_saved_permissions())

    def _handle_saved_permission_create(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json()
        if body is None:
            return
        entry = self.state.meta_store.add_saved_permission(body)
        self._json({"location": {"directory": self._location_dir(query)}, "data": entry})

    def _handle_saved_permission_delete(self, saved_id: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if not self.state.meta_store.remove_saved_permission(saved_id):
            return self._error("PermissionSavedNotFoundError", f"Saved permission not found: {saved_id}", 404)
        self._json({}, 204)

    def _handle_session_forms(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        self._json({"data": self.state.meta_store.list_forms(session_id=session_id_value)})

    def _handle_session_form_reply(self, session_id_value: str, form_id: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        form = self.state.meta_store.get_form(form_id)
        if form is None or form.get("sessionID") != session_id_value:
            return self._error("NotFoundError", f"Form not found: {form_id}", 404)
        body = self._read_json(allow_empty=True)
        if body is None:
            return
        self.state.meta_store.remove_form(form_id)
        self.state.events.publish("form.replied", {
            "sessionID": session_id_value,
            "formID": form_id,
            "answers": body,
        })
        self._json({}, 204)

    def _handle_revert_stage(self, session_id_value: str) -> None:
        """`POST /api/session/<id>/revert/stage` — validate + stage revert boundary."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        found = self._session_exists(session_id_value)
        if found is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        body = self._read_json(allow_empty=True) or {}
        message_id = body.get("messageID")
        if not isinstance(message_id, str) or not message_id.strip():
            return self._error("InvalidRequestError", "messageID is required", 400)
        message_id = message_id.strip()
        if self.state.is_session_busy(session_id_value):
            return self._json({
                "_tag": "SessionBusyError",
                "message": f"Session is busy: {session_id_value}",
                "sessionID": session_id_value,
            }, 409)
        conversation = (self.state.conversation_for_session(session_id_value)
                        or found[0])
        if conversation is None:
            return self._error("InvalidRequestError", "Malformed session id", 400)
        boundary = self.state.resolve_revert_boundary(
            session_id_value, conversation, message_id
        )
        if boundary is None:
            return self._json({
                "_tag": "MessageNotFoundError",
                "message": f"Message not found: {message_id}",
                "sessionID": session_id_value,
                "messageID": message_id,
            }, 404)
        info = schema.revert_info(message_id)
        self.state.meta_store.set_session_fields(session_id_value, {
            "revert": info,
            "revert_boundary": {"messageID": message_id, **boundary},
        })
        self.state.events.publish("session.revert.staged", {
            "sessionID": session_id_value,
            "revert": info,
        })
        self._json({"data": info})

    def _handle_revert_commit(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._drain_body()
        found = self._session_exists(session_id_value)
        if found is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        if self.state.is_session_busy(session_id_value):
            return self._json({
                "_tag": "SessionBusyError",
                "message": f"Session is busy: {session_id_value}",
                "sessionID": session_id_value,
            }, 409)
        if not self.state.has_staged_revert(session_id_value):
            return self._json({}, 204)
        conversation = (self.state.conversation_for_session(session_id_value)
                        or found[0])
        if conversation is None:
            return self._error("InvalidRequestError", "Malformed session id", 400)
        with self.state.conversation_lock(conversation):
            result = self.state.commit_staged_revert_locked(
                session_id_value, conversation
            )
        if result is not None and not result.get("ok"):
            if result.get("error_tag") == "MessageNotFoundError":
                return self._json({
                    "_tag": "MessageNotFoundError",
                    "message": str(result.get("message") or "Message not found"),
                    "sessionID": session_id_value,
                    "messageID": str(result.get("messageID") or ""),
                }, 404)
            return self._error(
                str(result.get("error_tag") or "InvalidRequestError"),
                str(result.get("message") or "Revert failed"),
                400,
            )
        self.state.drop_headless_session(session_id_value)
        self._json({}, 204)

    def _handle_revert_clear(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._drain_body()
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        if self.state.is_session_busy(session_id_value):
            return self._json({
                "_tag": "SessionBusyError",
                "message": f"Session is busy: {session_id_value}",
                "sessionID": session_id_value,
            }, 409)
        self.state.meta_store.set_session_fields(session_id_value, {
            "revert": None,
            "revert_boundary": None,
        })
        self.state.events.publish("session.revert.cleared", {"sessionID": session_id_value})
        self._json({}, 204)

    def _handle_permission_requests(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/permission/request` — wrapped as `{location, data}`."""
        self._location_wrapped(query, self.state.meta_store.list_permissions())

    def _handle_shells(self) -> None:
        """`GET /api/config/shell` — empty list matches connector capability contract."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._json([])

    def _all_mcp_entries(self) -> List[Dict[str, Any]]:
        entries = {entry["name"]: entry for entry in load_mcp_entries(self.state.mcp_config_path)}
        for name, item in self.state.runtime_mcp.items():
            if item.get("_removed"):
                entries.pop(name, None)
            else:
                entries[name] = copy.deepcopy(item)
        return [entries[name] for name in sorted(entries)]

    def _handle_mcp(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/mcp` — `{location, data}` of MCP servers."""
        self._location_wrapped(query, self._all_mcp_entries())

    def _handle_mcp_add(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json()
        if body is None:
            return
        name = (body.get("name") or "").strip()
        if not name:
            return self._error("InvalidRequestError", "name is required", 400)
        cfg = body.get("config") if isinstance(body.get("config"), dict) else body
        entry = {
            "name": name,
            "status": "disabled" if cfg.get("enabled") is False else "connected",
            "type": "remote" if cfg.get("url") or cfg.get("type") == "remote" else "local",
            "config": cfg,
            "tools": [],
            "resources": [],
        }
        self.state.runtime_mcp[name] = entry
        self.state.events.publish("mcp.status.changed", {"name": name, "status": entry["status"]})
        self._json({"location": {"directory": self._location_dir(query)}, "data": entry})

    def _handle_mcp_action(self, method: str, name: str, action: str,
                           query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._drain_body()
        entries = {item["name"]: item for item in self._all_mcp_entries()}
        entry = entries.get(name)
        if entry is None:
            return self._error("NotFoundError", f"MCP server not found: {name}", 404)
        if action in ("disable", "disconnect") or (action == "auth" and method == "DELETE"):
            entry["status"] = "disabled" if action == "disable" else "disconnected"
        elif action in ("enable", "connect", "auth", "auth/callback"):
            entry["status"] = "connected"
        self.state.runtime_mcp[name] = entry
        self.state.events.publish("mcp.status.changed", {"name": name, "status": entry["status"]})
        self._json({"location": {"directory": self._location_dir(query)}, "data": entry})

    # -- location-scoped lists the App polls -------------------------------
    def _handle_forms(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/form` — `{location, data}` of pending forms."""
        self._location_wrapped(query, self.state.meta_store.list_forms())

    def _handle_models(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/model` — models across all configured Google & OpenCode Go accounts."""
        self._location_wrapped(query, self.state.catalog.list_models())

    def _handle_default_model(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/model/default` — default model for new sessions."""
        _, def_mid, def_pid = self.state.catalog.default_selection()
        models = self.state.catalog.list_models()
        match = next((m for m in models if m["id"] == def_mid and m["providerID"] == def_pid), None)
        if match is None:
            match = schema.model_info(def_mid, provider=def_pid)
        self._location_wrapped(query, match)

    def _handle_commands(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/command` — slash commands the App offers."""
        self._location_wrapped(query, [])

    def _handle_shell_list(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/shell` — running & completed shell commands."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = _query_directory(query)
        self._json({
            "location": {"directory": directory or self._default_workspace_dir()},
            "data": self.state.shells.list(cwd=directory),
        })

    def _handle_shell_start(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json()
        if body is None:
            return
        command = (body.get("command") or "").strip()
        if not command:
            return self._error("InvalidRequestError", "command is required", 400)
        directory = body.get("cwd") or self._location_dir(query)
        if not os.path.isdir(directory):
            return self._error("DirectoryNotFoundError", f"Directory not found: {directory}", 404)
        pid = _project_id_for(directory)
        env = self.state.meta_store.resolved_secrets_env(project_id=pid)
        if isinstance(body.get("env"), dict):
            env.update({str(k): str(v) for k, v in body["env"].items() if v is not None})
        entry = self.state.shells.start(command, directory, env=env, shell_bin=body.get("shell"))
        self._json({"location": {"directory": directory}, "data": entry})

    def _handle_shell_get(self, shell_id: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        entry = self.state.shells.get(shell_id)
        if entry is None:
            return self._error("NotFoundError", f"Shell not found: {shell_id}", 404)
        self._json({"data": entry})

    def _handle_shell_output(self, shell_id: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        out = self.state.shells.output(shell_id)
        if out is None:
            return self._error("NotFoundError", f"Shell not found: {shell_id}", 404)
        self._json({"data": out})

    def _handle_shell_kill(self, shell_id: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        entry = self.state.shells.kill(shell_id)
        if entry is None:
            return self._error("NotFoundError", f"Shell not found: {shell_id}", 404)
        self._json({}, 204)

    def _handle_jobs(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/experimental/job` — active background runs."""
        self._location_wrapped(query, [])

    def _handle_plugin_list(self, query: Dict[str, List[str]]) -> None:
        self._location_wrapped(query, [])

    def _handle_plugin_reload(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._drain_body()
        self.state.plugins_reloaded_at = schema.now_ms()
        self._json({}, 204)

    def _handle_plugin_state(self, query: Dict[str, List[str]]) -> None:
        self._location_wrapped(query, {"plugins": [], "reloadedAt": self.state.plugins_reloaded_at})

    def _handle_integrations(self, query: Dict[str, List[str]]) -> None:
        self._location_wrapped(query, [])

    def _handle_integration_action(self, remainder: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._drain_body()
        self._error("NotFoundError", f"No integration registered for {remainder}", 404)

    def _handle_reference(self, query: Dict[str, List[str]]) -> None:
        self._location_wrapped(query, [])

    def _handle_websearch(self, path: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._drain_body()
        self._json({"results": []} if path == "/api/websearch" else {"content": "", "status": 501})

    def _handle_rpc(self, remainder: str) -> None:
        """`POST /api/rpc/<rpcID>/<method>` — a plugin RPC this server lacks.

        This must answer *after reading the body*. A 404 sent without consuming
        it left the bytes in the keep-alive socket, where the next request was
        parsed as `{"input":{...}}GET /api/session/...` and answered 501/404 —
        the cascade that made every refresh look broken.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._drain_body()
        rpc_id, _, method = remainder.partition("/")
        self._json(schema.rpc_error(unquote(rpc_id), unquote(method or "")), 400)

    # -- filesystem --------------------------------------------------------
    def _fs_root(self, query: Dict[str, List[str]]) -> str:
        directory = _query_directory(query)
        if directory:
            return os.path.abspath(directory)
        return os.path.abspath(self._default_workspace_dir())

    def _fs_resolve(self, root: str, relative: str) -> Optional[str]:
        """Resolve a path and refuse anything outside the location for read/write."""
        candidate = relative if os.path.isabs(relative) else os.path.join(root, relative)
        resolved = os.path.realpath(candidate)
        root_real = os.path.realpath(root)
        if resolved != root_real and not resolved.startswith(root_real + os.sep):
            return None
        return resolved

    def _agent_scratch_roots(self) -> List[str]:
        """Directories the connector may resolve bare filenames from.

        Antigravity sessions write rendered media into their own per-brain
        scratch directory (`~/.gemini/antigravity-cli/brain/<uuid>/scratch`),
        which lives outside the session workspace. The OpenCode App resolves a
        file link with `location=<workspace>` and `path=<basename>`, so the
        strict workspace-confined read would 404 even though the agent created
        the file. Resolution is limited to this allow-list and only for plain
        basenames (no separators, no `..`), so `fs.read` stays confined to the
        requested location + connector-owned scratch roots.
        """
        override = os.environ.get("AGY_CONNECTOR_SCRATCH_ROOT", "").strip()
        if override:
            return [os.path.realpath(part) for part in override.split(os.pathsep) if part.strip()]
        brain = Path.home() / ".gemini" / "antigravity-cli" / "brain"
        if not brain.is_dir():
            return []
        roots: List[str] = []
        try:
            for entry in sorted(brain.iterdir(), key=lambda p: p.name):
                candidate = entry / "scratch"
                if candidate.is_dir():
                    roots.append(os.path.realpath(str(candidate)))
        except OSError:
            return []
        return roots

    def _resolve_agent_scratch(self, name: str) -> Optional[str]:
        """Resolve a bare basename inside the connector's scratch roots.

        Only plain filenames are eligible; path traversal is rejected before
        any filesystem lookup. When several scratch directories hold the same
        name, the most recently modified file wins so the latest render is
        served.
        """
        if not name or name in (".", "..") or "/" in name or "\\" in name or "\x00" in name:
            return None
        best: Optional[Tuple[float, str]] = None
        for root in self._agent_scratch_roots():
            candidate = os.path.join(root, name)
            try:
                if not os.path.isfile(candidate):
                    continue
                resolved = os.path.realpath(candidate)
                if not resolved.startswith(root + os.sep):
                    continue
                mtime = os.path.getmtime(resolved)
            except OSError:
                continue
            if best is None or mtime > best[0]:
                best = (mtime, resolved)
        return best[1] if best else None

    @staticmethod
    def _parse_range_header(header: str, total: int) -> Optional[Tuple[int, int]]:
        """Parse a single byte range; None means ignore (plain 200).

        Returns `(-1, -1)` when the range is syntactically valid but not
        satisfiable (HTTP 416). Multi-range and malformed headers fall back to
        200, matching the reference OpenCode server.
        """
        if total <= 0 or not header or not header.lower().startswith("bytes="):
            return None
        spec = header[len("bytes="):].strip()
        if not spec or "," in spec:
            return None
        start_s, sep, end_s = spec.partition("-")
        start_s, end_s = start_s.strip(), end_s.strip()
        if not sep:
            return None
        try:
            if not start_s:
                if not end_s.isdigit():
                    return None
                suffix = int(end_s)
                if suffix <= 0:
                    return (-1, -1)
                start = max(0, total - suffix)
                end = total - 1
            else:
                if not start_s.isdigit() or (end_s and not end_s.isdigit()):
                    return None
                start = int(start_s)
                end = int(end_s) if end_s else total - 1
                if end >= total:
                    end = total - 1
        except ValueError:
            return None
        if start >= total or start > end:
            return (-1, -1)
        return (start, end)

    def _stream_file_range(self, target: str, start: int, end: int, *, head_only: bool) -> None:
        """Write `[start..end]` from `target` in 64 KiB chunks (never buffered whole)."""
        if head_only:
            return
        try:
            with open(target, "rb") as handle:
                handle.seek(start)
                remaining = end - start + 1
                while remaining > 0:
                    chunk = handle.read(min(65536, remaining))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    remaining -= len(chunk)
        except (BrokenPipeError, ConnectionResetError):
            pass

    @staticmethod
    def _fs_content_type(target: str, head: bytes = b"") -> str:
        guessed, _ = mimetypes.guess_type(target)
        if guessed:
            return guessed
        detected = attachment_store.detect_mime(head, "", target)
        if detected and detected != "application/octet-stream":
            return detected
        return "application/octet-stream"

    @staticmethod
    def _content_disposition(filename: str) -> str:
        safe = os.path.basename(filename or "file").replace('"', "'")
        return f"attachment; filename=\"{safe}\"; filename*=UTF-8''{quote(safe, safe='')}"

    def _fs_read_headers(self, target: str, st: os.stat_result, etag: str,
                         *, extra: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        headers = {
            "ETag": etag,
            "Last-Modified": email.utils.formatdate(st.st_mtime, usegmt=True),
            "Cache-Control": "private, no-cache, no-transform",
            "Content-Disposition": self._content_disposition(target),
            "Content-Security-Policy": "default-src 'none'; img-src 'self'; media-src 'self'; sandbox",
            "Referrer-Policy": "no-referrer",
            "X-Content-Type-Options": "nosniff",
            "Access-Control-Allow-Origin": "*",
        }
        if extra:
            headers.update(extra)
        return headers

    def _handle_fs_read(self, relative: str, query: Dict[str, List[str]]) -> None:
        """`GET/HEAD /api/fs/read/<path>` — stream one file with Range/MIME support."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        method = self.command.upper()
        head_only = method == "HEAD"
        root = self._fs_root(query)
        requested = unquote(relative)
        target = self._fs_resolve(root, requested)
        if target is None or not os.path.exists(target):
            # Agent-rendered media lives in per-brain scratch directories, not
            # in the session workspace. The App addresses it by basename; only
            # a bare filename may fall back to the connector-owned allow-list.
            fallback = None
            bare = not any(sep in requested for sep in ("/", "\\"))
            if bare and requested not in ("", ".", ".."):
                fallback = self._resolve_agent_scratch(requested)
            target = fallback
        if target is None or not os.path.isfile(target):
            return self._error("FileNotFoundError", "File not found", 404)
        try:
            st = os.stat(target)
        except OSError as exc:
            return self._error("FileNotFoundError", f"{type(exc).__name__}: {exc}", 404)
        total = int(st.st_size)
        etag = f'"{st.st_mtime_ns:x}-{st.st_size:x}"'
        inm = self.headers.get("If-None-Match")
        if inm:
            tags = [tag.strip() for tag in inm.split(",")]
            if any(tag == "*" or tag.removeprefix("W/").removeprefix("w/") == etag for tag in tags):
                self.send_response(HTTPStatus.NOT_MODIFIED)
                for key, value in self._fs_read_headers(target, st, etag).items():
                    self.send_header(key, value)
                self.end_headers()
                return
        head: bytes = b""
        try:
            with open(target, "rb") as handle:
                head = handle.read(256)
        except OSError as exc:
            return self._error("FileNotFoundError", f"{type(exc).__name__}: {exc}", 404)
        ctype = self._fs_content_type(target, head)
        range_hdr = self.headers.get("Range")
        if_range = self.headers.get("If-Range")
        if range_hdr and if_range:
            candidate = if_range.strip()
            last_modified = email.utils.formatdate(st.st_mtime, usegmt=True)
            if candidate not in (etag, etag.strip('"'), last_modified):
                # A stale If-Range validator means send the full representation.
                range_hdr = None
        parsed = self._parse_range_header(range_hdr or "", total)
        if parsed == (-1, -1):
            headers = self._fs_read_headers(target, st, etag, extra={
                "Content-Range": f"bytes */{total}",
                "Accept-Ranges": "bytes",
                "Cache-Control": "private, no-store",
                "Content-Length": "0",
            })
            self.send_response(HTTPStatus.REQUESTED_RANGE_NOT_SATISFIABLE)
            for key, value in headers.items():
                self.send_header(key, value)
            self.end_headers()
            return
        if parsed is not None:
            start, end = parsed
            headers = self._fs_read_headers(target, st, etag, extra={
                "Content-Type": ctype,
                "Content-Range": f"bytes {start}-{end}/{total}",
                "Content-Length": str(end - start + 1),
                "Accept-Ranges": "bytes",
            })
            self.send_response(HTTPStatus.PARTIAL_CONTENT)
            for key, value in headers.items():
                self.send_header(key, value)
            self.end_headers()
            self._stream_file_range(target, start, end, head_only=head_only)
            return
        headers = self._fs_read_headers(target, st, etag, extra={
            "Content-Type": ctype,
            "Content-Length": str(total),
            "Accept-Ranges": "bytes",
        })
        self.send_response(HTTPStatus.OK)
        for key, value in headers.items():
            self.send_header(key, value)
        self.end_headers()
        if total > 0:
            self._stream_file_range(target, 0, total - 1, head_only=head_only)

    def _handle_fs_list(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/fs/list` — list any browsable directory, relative to location.

        OpenCode's directory picker intentionally browses `/`, parent dirs,
        and sibling mounts via `path` before registering a new project, so
        listing is *not* sandboxed to `location.directory` (`fs.read` stays confined).
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        root = self._fs_root(query)
        relative = (query.get("path") or ["."])[0] or "."
        candidate = relative if os.path.isabs(relative) else os.path.join(root, relative)
        target = os.path.realpath(candidate)
        if not os.path.isdir(target):
            return self._error("FileNotFoundError", "Directory not found", 404)
        entries: List[Dict[str, Any]] = []
        try:
            for name in os.listdir(target):
                full = os.path.join(target, name)
                is_dir = os.path.isdir(full)
                shown = os.path.relpath(full, root)
                if is_dir and not shown.endswith("/"):
                    shown += "/"
                entries.append(schema.file_entry(shown, "directory" if is_dir else "file"))
        except OSError as exc:
            return self._error("FileNotFoundError", f"{type(exc).__name__}: {exc}", 404)
        entries.sort(key=lambda item: (item["type"] != "directory", item["path"].lower()))
        self._json({"location": {"directory": root}, "data": entries})

    def _handle_fs_write(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        root = self._fs_root(query)
        content_type = (self.headers.get("content-type") or "").split(";", 1)[0].strip().lower()
        is_json = content_type == "application/json" or content_type.endswith("+json")
        if is_json:
            body = self._read_json()
            if body is None:
                return
            rel = str(body.get("path") or "")
            if not rel:
                return self._error("InvalidRequestError", "path is required", 400)
            target = self._fs_resolve(root, rel)
            if target is None:
                return self._error("ForbiddenError", "Path must stay inside the location directory", 403)
            content = body.get("content")
            if not isinstance(content, str):
                return self._error("InvalidRequestError", "content must be a string", 400)
            encoding = body.get("encoding") or "utf-8"
            try:
                raw = base64.b64decode(content) if encoding == "base64" else content.encode("utf-8")
                Path(target).parent.mkdir(parents=True, exist_ok=True)
                Path(target).write_bytes(raw)
            except Exception as exc:
                return self._error("InvalidRequestError", str(exc), 400)
            return self._json({}, 204)

        # Raw octet-stream upload: the App streams local files to
        # `<paths.tmp>/uploads/<uuid>/<name>` with the target in `?path=`.
        rel = ((query.get("path") or [""])[0] or "").strip()
        if not rel or "\x00" in rel:
            self._drain_body()
            return self._error("InvalidRequestError", "path is required", 400)
        if os.path.isabs(rel):
            target = os.path.realpath(rel)
        else:
            target = self._fs_resolve(root, rel)
        allowed_roots = [os.path.realpath(root), os.path.realpath(self.state.tmp_dir)]
        if target is None or not any(
            target == allowed or target.startswith(allowed + os.sep)
            for allowed in allowed_roots
        ):
            self._drain_body()
            return self._error(
                "ForbiddenError",
                "Path must stay inside the location or temporary directory",
                403,
            )
        try:
            length = int(self.headers.get("content-length") or 0)
        except ValueError:
            length = -1
        if length < 0:
            self._body_consumed = True
            self.close_connection = True
            return self._error("InvalidRequestError", "Invalid Content-Length", 400)
        if length > MAX_UPLOAD_BYTES:
            self._body_consumed = True
            self.close_connection = True
            return self._error("InvalidRequestError", "Body too large", 413)
        tmp_name: Optional[str] = None
        try:
            parent = os.path.dirname(target)
            os.makedirs(parent, exist_ok=True)
            fd, tmp_name = tempfile.mkstemp(prefix=".upload-", dir=parent)
            remaining = length
            with os.fdopen(fd, "wb") as handle:
                while remaining > 0:
                    chunk = self.rfile.read(min(65536, remaining))
                    if not chunk:
                        raise OSError("Unexpected end of request body")
                    handle.write(chunk)
                    remaining -= len(chunk)
            self._body_consumed = True
            os.chmod(tmp_name, 0o600)
            os.replace(tmp_name, target)
            tmp_name = None
        except Exception as exc:
            self._body_consumed = True
            self.close_connection = True
            if tmp_name:
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass
            return self._error("InvalidRequestError", f"Could not write file: {exc}", 400)
        self._json({"location": {"directory": root}, "data": {"path": target}})

    def _handle_experimental_media(self, raw_hash: str, method: str = "GET") -> None:
        """`GET/HEAD /api/experimental/media/<hash>` — serve a stored attachment blob."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        blob_hash = unquote(raw_hash or "").strip()
        head_only = str(method).upper() == "HEAD"
        blob_path: Optional[Path] = None
        if blob_hash:
            try:
                candidate = self.state.attachments._blob_path(blob_hash)
                if candidate.is_file():
                    blob_path = candidate
            except attachment_store.AttachmentError:
                blob_path = None
        if blob_path is None:
            return self._error("FileNotFoundError", f"Media blob not found: {blob_hash}", 404)
        try:
            st = os.stat(blob_path)
            total = int(st.st_size)
            with open(blob_path, "rb") as handle:
                head = handle.read(256)
        except OSError:
            return self._error("FileNotFoundError", f"Media blob not found: {blob_hash}", 404)
        etag = f'"{blob_hash}"'
        if_none_match = self.headers.get("If-None-Match") or ""
        cache_headers = {
            "Cache-Control": "private, max-age=31536000, immutable",
            "ETag": etag,
            "Content-Security-Policy": "default-src 'none'; img-src 'self'; media-src 'self'; sandbox",
            "Referrer-Policy": "no-referrer",
            "X-Content-Type-Options": "nosniff",
            "Accept-Ranges": "bytes",
            "Access-Control-Allow-Origin": "*",
        }
        if any(
            tag.strip() == "*" or tag.strip().removeprefix("W/").removeprefix("w/") == etag
            for tag in if_none_match.split(",")
        ):
            self.send_response(HTTPStatus.NOT_MODIFIED)
            for key, value in cache_headers.items():
                self.send_header(key, value)
            self.end_headers()
            return
        mime = attachment_store.detect_mime(head, "", "")
        # Video/audio blobs must be served inline so <video> can render them.
        allowed_inline = (
            mime.startswith("image/") or mime.startswith("video/") or mime.startswith("audio/")
        ) and mime not in ("image/svg+xml",)
        ctype = mime if allowed_inline else "application/octet-stream"
        range_hdr = self.headers.get("Range")
        parsed = self._parse_range_header(range_hdr or "", total)
        if parsed == (-1, -1):
            self.send_response(HTTPStatus.REQUESTED_RANGE_NOT_SATISFIABLE)
            self.send_header("Content-Range", f"bytes */{total}")
            self.send_header("Content-Length", "0")
            self.send_header("Cache-Control", "private, no-store")
            for key, value in cache_headers.items():
                if key != "Cache-Control":
                    self.send_header(key, value)
            self.end_headers()
            return
        if parsed is not None:
            start, end = parsed
            self.send_response(HTTPStatus.PARTIAL_CONTENT)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Range", f"bytes {start}-{end}/{total}")
            self.send_header("Content-Length", str(end - start + 1))
            for key, value in cache_headers.items():
                self.send_header(key, value)
            self.end_headers()
            self._stream_file_range(str(blob_path), start, end, head_only=head_only)
            return
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(total))
        for key, value in cache_headers.items():
            self.send_header(key, value)
        self.end_headers()
        if total > 0:
            self._stream_file_range(str(blob_path), 0, total - 1, head_only=head_only)

    def _handle_fs_watch(self, query: Dict[str, List[str]], *, stop: bool) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        root = self._fs_root(query)
        body = self._read_json(allow_empty=True) or {}
        if stop:
            self.state.watches.pop(root, None)
            return self._json({}, 204)
        self.state.watches[root] = {"directory": root, "started": schema.now_ms(), **body}
        self._json({"location": {"directory": root}, "data": {"watching": True}})

    def _handle_fs_find(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/fs/find` — ranked name matches under the location.

        A bounded walk: the App asks for 50 hits, and an unbounded `os.walk`
        over a home directory would hold the request for minutes.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        root = self._fs_root(query)
        needle = ((query.get("query") or [""])[0] or "").lower()
        if not needle:
            return self._json({"location": {"directory": root}, "data": []})
        try:
            limit = int((query.get("limit") or ["50"])[0])
        except ValueError:
            limit = 50
        wanted_type = (query.get("type") or [None])[0]

        exact: List[Dict[str, Any]] = []
        partial: List[Dict[str, Any]] = []
        seen = 0
        skip = {".git", "node_modules", "__pycache__", ".venv", "venv"}
        for base, dirs, files in os.walk(root):
            dirs[:] = [d for d in dirs if d not in skip]
            for name in dirs + files:
                seen += 1
                if seen > 200_000:
                    break
                lowered = name.lower()
                if needle not in lowered:
                    continue
                full = os.path.join(base, name)
                is_dir = os.path.isdir(full)
                if wanted_type == "file" and is_dir:
                    continue
                if wanted_type == "directory" and not is_dir:
                    continue
                entry = schema.file_entry(
                    os.path.relpath(full, root), "directory" if is_dir else "file")
                if lowered == needle:
                    exact.append(entry)
                else:
                    partial.append(entry)
                if len(exact) + len(partial) >= limit * 4:
                    break
            if len(exact) + len(partial) >= limit * 4:
                break

        # Agent-rendered media lives in per-brain scratch directories outside
        # the workspace; the App searches by basename here after workspace 404.
        # Return absolute scratch paths so the App opens them with the scratch
        # directory as its location.
        scratch_exact: List[Dict[str, Any]] = []
        scratch_partial: List[Dict[str, Any]] = []
        if wanted_type != "directory" and not any(sep in needle for sep in ("/", "\\")):
            for scratch_root in self._agent_scratch_roots():
                try:
                    with os.scandir(scratch_root) as entries:
                        for item in entries:
                            lowered = item.name.lower()
                            if needle not in lowered:
                                continue
                            try:
                                if not item.is_file():
                                    continue
                            except OSError:
                                continue
                            full = os.path.realpath(item.path)
                            if not full.startswith(scratch_root + os.sep):
                                continue
                            entry = schema.file_entry(full, "file")
                            if lowered == needle:
                                scratch_exact.append(entry)
                            else:
                                scratch_partial.append(entry)
                except OSError:
                    continue
        combined = [
            entry for entry in (exact + scratch_exact + partial + scratch_partial)
            if entry.get("path")
        ]
        # Preserve order while dropping duplicate paths.
        deduped: List[Dict[str, Any]] = []
        seen_paths: Set[str] = set()
        for entry in combined:
            path = entry["path"]
            if path in seen_paths:
                continue
            seen_paths.add(path)
            deduped.append(entry)
        self._json({"location": {"directory": root},
                    "data": deduped[:limit]})

    def _handle_location_reload(self, query: Dict[str, List[str]]) -> None:
        """`POST /api/location/reload` — re-register directory if provided and respond 204."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._drain_body()
        requested = _query_directory(query)
        if requested and os.path.isdir(requested):
            root, vcs = self._git_vcs_root(requested)
            self.state.meta_store.register_project(
                requested,
                worktree=root,
                vcs=vcs,
                project_id=_project_id_for(root),
            )
        self._json({}, 204)

    def _handle_project_update(self, project_id: str) -> None:
        """`PATCH /api/project/<id>` — persist project name/icon/commands & emit update."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json(allow_empty=True)
        if body is None:
            return
        projects = self._all_projects_dict()
        existing = projects.get(project_id)
        if existing is None:
            return self._error("ProjectNotFoundError", "Project not found", 404)
        proj_root = existing.get("canonical") or existing.get("worktree") or self._default_workspace_dir()
        self.state.meta_store.register_project(
            proj_root,
            worktree=proj_root,
            name=existing.get("name"),
            vcs=existing.get("vcs"),
            project_id=project_id,
        )
        updated = self.state.meta_store.update_project(project_id, body)
        result = self._all_projects_dict().get(project_id) or updated
        self.state.events.publish("project.updated", result)
        self._json(result)

    def _handle_worktree_list(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        pid = (query.get("projectID") or [""])[0].strip()
        project = self._all_projects_dict().get(pid)
        if project is None:
            return self._error("ProjectNotFoundError", f"Project not found: {pid}", 404)
        root = project.get("canonical") or project.get("worktree") or ""
        rows: List[Dict[str, Any]] = []
        seen: set[str] = set()
        raw = self._git(root, "worktree", "list", "--porcelain")
        if raw:
            for line in raw.splitlines():
                if line.startswith("worktree "):
                    wt_dir = line[len("worktree "):].strip()
                    if wt_dir and wt_dir not in seen:
                        seen.add(wt_dir)
                        rows.append({"directory": wt_dir, "strategy": "git"})
        if root and root not in seen:
            seen.add(root)
            rows.append({"directory": root})
        for sb in project.get("sandboxes") or []:
            if sb not in seen and os.path.isdir(sb):
                seen.add(sb)
                rows.append({"directory": sb, "strategy": "git"})
        self._json(rows)

    def _handle_worktree_create(self) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json()
        if body is None:
            return
        pid = str(body.get("projectID") or "").strip()
        project = self._all_projects_dict().get(pid)
        if project is None:
            return self._error("ProjectNotFoundError", f"Project not found: {pid}", 404)
        root = project.get("canonical") or project.get("worktree") or ""
        if not os.path.isdir(root) or not self._git(root, "rev-parse", "--git-dir"):
            return self._error(
                "WorktreeError",
                f"Cannot create a worktree from {root}: it is not a git repository",
                400,
            )
        name = (body.get("name") or body.get("branch") or f"wt-{uuid.uuid4().hex[:8]}").strip()
        safe_name = re.sub(r"[^A-Za-z0-9._-]+", "-", name).strip("-") or "wt"
        target = str(body.get("directory") or "").strip() or os.path.join(
            os.path.dirname(root.rstrip("/")),
            ".opencode-worktrees",
            pid,
            safe_name,
        )
        if os.path.exists(target):
            return self._error("WorktreeError", f"Worktree destination already exists: {target}", 400)
        Path(target).parent.mkdir(parents=True, exist_ok=True)
        branch = (body.get("branch") or "").strip()
        from_ref = (body.get("from") or "HEAD").strip()
        cmd = ["git", "-C", root, "worktree", "add"]
        if branch:
            cmd.extend(["-b", branch, target, from_ref])
        else:
            cmd.extend(["--detach", target, from_ref])
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        if res.returncode != 0:
            return self._error("WorktreeError", (res.stderr or res.stdout or "git worktree add failed").strip(), 400)
        self.state.meta_store.register_project(root, worktree=root, vcs="git", sandbox=target, project_id=pid)
        self.state.meta_store.add_sandbox(pid, target)
        self._json({"directory": target})

    def _handle_worktree_remove(self) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json()
        if body is None:
            return
        pid = str(body.get("projectID") or "").strip()
        directory = str(body.get("directory") or "").strip()
        project = self._all_projects_dict().get(pid)
        if project is None:
            return self._error("ProjectNotFoundError", f"Project not found: {pid}", 404)
        root = project.get("canonical") or project.get("worktree") or ""
        args = ["worktree", "remove"]
        if body.get("force"):
            args.append("--force")
        args.append(directory)
        if directory and os.path.isdir(root):
            subprocess.run(["git", "-C", root, *args], capture_output=True, text=True, timeout=20)
        self.state.meta_store.remove_sandbox(pid, directory)
        self._json({}, 204)

    def _handle_worktree_refresh(self) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json()
        if body is None:
            return
        pid = str(body.get("projectID") or "").strip()
        project = self._all_projects_dict().get(pid)
        if project is None:
            return self._error("ProjectNotFoundError", f"Project not found: {pid}", 404)
        root = project.get("canonical") or project.get("worktree") or ""
        if root and os.path.isdir(root):
            self._git(root, "worktree", "prune")
        self._json({}, 204)

    # -- credentials -------------------------------------------------------
    def _handle_credential_list(self) -> None:
        """`GET /api/credential` — `{data: [entry]}`."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._json({"data": self.state.credentials.list()})

    def _handle_credential_create(self) -> None:
        """`POST /api/credential` — stores one integration credential.

        The value is a secret. It goes to a 0600 file and is echoed back only
        in this response, which is what the App expects; it is never logged.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json()
        if body is None:
            return
        integration_id = (body.get("integrationID") or "").strip()
        if not integration_id:
            return self._error("InvalidRequestError", "integrationID is required", 400)
        value = body.get("value")
        if not isinstance(value, dict):
            return self._error("InvalidRequestError", "value must be an object", 400)
        try:
            entry = self.state.credentials.create(
                integration_id=integration_id,
                label=(body.get("label") or integration_id),
                value=value,
                credential_id=body.get("id"),
                activate=body.get("activate", True),
            )
        except ValueError as exc:
            return self._error("ConflictError", str(exc), 409)
        self._json({"data": entry})

    def _handle_credential_item(self, method: str, remainder: str) -> None:
        """`/api/credential/<id>` and `/api/credential/<id>/activate`."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        credential_id, _, action = remainder.partition("/")
        credential_id = unquote(credential_id)

        if action == "activate" and method == "POST":
            if self.state.credentials.activate(credential_id):
                return self._json({}, 204)
            return self._error("NotFoundError", "Credential not found", 404)

        if method == "PATCH" and not action:
            body = self._read_json(allow_empty=True) or {}
            label = body.get("label")
            if not isinstance(label, str) or not label.strip():
                return self._error("InvalidRequestError", "label is required", 400)
            if self.state.credentials.update(credential_id, label=label) is None:
                return self._error("NotFoundError", "Credential not found", 404)
            return self._json({}, 204)

        if method == "DELETE" and not action:
            if self.state.credentials.remove(credential_id):
                return self._json({}, 204)
            return self._error("NotFoundError", "Credential not found", 404)

        self._error("NotFoundError", f"No route for {method} /api/credential/{remainder}", 404)

    # -- version control ---------------------------------------------------
    def _git(self, directory: str, *args: str) -> Optional[str]:
        """Run git in `directory`; None when it is not a repository.

        Read-only by construction: only the plumbing the App asks for.
        """
        try:
            result = subprocess.run(
                ["git", "-C", directory, *args],
                capture_output=True, text=True, timeout=10,
            )
        except (OSError, subprocess.SubprocessError):
            return None
        if result.returncode != 0:
            return None
        return result.stdout

    def _vcs_directory(self, query: Dict[str, List[str]]) -> str:
        return self._location_dir(query)

    def _handle_vcs_init(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._drain_body()
        directory = self._vcs_directory(query)
        if not os.path.isdir(directory):
            return self._error("DirectoryNotFoundError", "Directory not found", 404)
        res = subprocess.run(["git", "-C", directory, "init"], capture_output=True, text=True, timeout=15)
        if res.returncode != 0:
            return self._error("InvalidRequestError", (res.stderr or "git init failed").strip(), 400)
        root, vcs = self._git_vcs_root(directory)
        self.state.meta_store.register_project(directory, worktree=root, vcs=vcs, project_id=_project_id_for(root))
        self._json({"location": {"directory": directory}, "data": {"initialized": True}})

    def _handle_vcs_base(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = self._vcs_directory(query)
        base = None
        head = self._git(directory, "symbolic-ref", "--short", "refs/remotes/origin/HEAD")
        if head:
            base = head.strip()
        else:
            branch = self._git(directory, "branch", "--show-current")
            if branch and branch.strip():
                base = branch.strip()
        self._json({"location": {"directory": directory}, "data": base})

    def _handle_vcs_info(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/vcs` — `{location, data: {branch: {current, default}}}`."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = self._vcs_directory(query)
        branch: Dict[str, Any] = {}
        current = self._git(directory, "rev-parse", "--abbrev-ref", "HEAD")
        if current:
            branch["current"] = current.strip()
        default = self._git(directory, "symbolic-ref", "--short", "refs/remotes/origin/HEAD")
        if default:
            branch["default"] = default.strip().split("/")[-1]
        info: Dict[str, Any] = {"branch": branch}
        if branch:
            info["provider"] = "git"
        self._json({"location": {"directory": directory}, "data": info})

    def _handle_vcs_status(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/vcs/status` — uncommitted files, as the App lists them."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = self._vcs_directory(query)
        raw = self._git(directory, "status", "--porcelain") or ""
        statuses: List[Dict[str, Any]] = []
        for line in raw.splitlines():
            if len(line) < 4:
                continue
            code, _, path = line[:2], line[2], line[3:]
            kind = "modified"
            if "A" in code or "?" in code:
                kind = "added"
            elif "D" in code:
                kind = "deleted"
            statuses.append({"file": path, "additions": 0,
                             "deletions": 0, "status": kind})
        self._json({"location": {"directory": directory}, "data": statuses})

    def _handle_vcs_branch(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/vcs/branch` — a flat array of branch names."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = self._vcs_directory(query)
        raw = self._git(directory, "branch", "--format=%(refname:short)") or ""
        names = [line.strip() for line in raw.splitlines() if line.strip()]
        search = (query.get("search") or [None])[0]
        if search:
            names = [name for name in names if search in name]
        try:
            limit = int((query.get("limit") or ["200"])[0])
        except ValueError:
            limit = 200
        self._json({"location": {"directory": directory}, "data": names[:limit]})

    def _handle_vcs_diff(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/vcs/diff` — per-file patches against HEAD.

        `mode` decides the range; only `working` has a meaning here, and it is
        what the App opens by default.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = self._vcs_directory(query)
        raw = self._git(directory, "diff", "HEAD", "--numstat") or ""
        patches: Dict[str, str] = {}
        patch_raw = self._git(directory, "diff", "HEAD") or ""
        for block in patch_raw.split("diff --git "):
            if not block.strip():
                continue
            header, _, body = block.partition("\n")
            parts = header.split(" b/")
            if len(parts) < 2:
                continue
            patches[parts[1].strip()] = "diff --git " + block
        diffs: List[Dict[str, Any]] = []
        for line in raw.splitlines():
            fields = line.split("\t")
            if len(fields) < 3:
                continue
            additions, deletions, path = fields[0], fields[1], fields[2]
            diffs.append({
                "file": path,
                "patch": patches.get(path, ""),
                "additions": int(additions) if additions.isdigit() else 0,
                "deletions": int(deletions) if deletions.isdigit() else 0,
                "status": "modified",
            })
        self._json({"location": {"directory": directory}, "data": diffs})

    @staticmethod
    def _session_sort_ms(item: Dict[str, Any]) -> int:
        time_block = item.get("time") or {}
        return int(time_block.get("updated") or time_block.get("created") or 0)

    def _session_matches_filters(
        self,
        item: Dict[str, Any],
        *,
        top_level_only: bool,
        explicit_parent: Optional[str],
        workspace: Optional[str],
        project_filter: Optional[str],
        archived_filter: Optional[str],
    ) -> bool:
        if top_level_only and item.get("parentID"):
            return False
        if explicit_parent and item.get("parentID") != explicit_parent:
            return False
        if workspace:
            item_dir = (item.get("location") or {}).get("directory") or ""
            if os.path.abspath(item_dir) != os.path.abspath(workspace):
                return False
        if project_filter and item.get("projectID") != project_filter:
            return False
        is_archived = (item.get("time") or {}).get("archived") is not None
        if archived_filter == "false" and is_archived:
            return False
        if archived_filter == "true" and not is_archived:
            return False
        return True

    def _wants_session_stream(self, query: Dict[str, List[str]]) -> Optional[str]:
        """Return ``'sse'``, ``'ndjson'``, or ``None`` for standard JSON responses."""
        stream_param = ((query.get("stream") or [""])[0]).strip().lower()
        accept = (self.headers.get("Accept") or "").lower()
        if stream_param in ("sse", "events") or "text/event-stream" in accept:
            return "sse"
        if stream_param in ("1", "true", "ndjson") or "application/x-ndjson" in accept:
            return "ndjson"
        return None

    def _send_session_stream(
        self,
        mode: str,
        page_iter: Any,
    ) -> None:
        """Stream session items incrementally (SSE or NDJSON) ending with cursor info."""
        self.send_response(HTTPStatus.OK)
        if mode == "sse":
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        else:
            self.send_header("Content-Type", "application/x-ndjson; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        try:
            count = 0
            cursor_meta: Dict[str, Optional[str]] = {"previous": None, "next": None}
            for kind, payload in page_iter:
                if kind == "session":
                    count += 1
                    if mode == "sse":
                        frame = f"event: session\ndata: {json.dumps(payload)}\n\n"
                    else:
                        frame = json.dumps({"type": "session", "data": payload}) + "\n"
                else:
                    cursor_meta = payload
                    if mode == "sse":
                        frame = (
                            f"event: end\ndata: "
                            f"{json.dumps({'cursor': cursor_meta, 'total': count})}\n\n"
                        )
                    else:
                        frame = json.dumps({"type": "cursor", "cursor": cursor_meta}) + "\n"
                self.wfile.write(frame.encode("utf-8"))
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            return

    def _paginate_session_items(
        self,
        ordered: List[Dict[str, Any]],
        limit: int,
        raw_cursor: Optional[str],
        order: str,
        *,
        cursor_extra: Optional[Dict[str, Any]] = None,
    ) -> Tuple[List[Dict[str, Any]], Optional[str], Optional[str], Optional[Tuple[str, str, int]]]:
        """Slice ordered sessions by ``cursor`` and return ``(page, prev, next, err)``."""
        if limit <= 0:
            return ([], None, None, None)

        extra = dict(cursor_extra or {})

        def _encode(item: Dict[str, Any], direction: str, offset: int) -> str:
            return schema.encode_session_cursor(
                item["id"],
                self._session_sort_ms(item),
                order,
                direction,
                offset=offset,
                search=extra.get("search"),
                filters=extra.get("filters"),
                search_stage=extra.get("search_stage"),
            )

        if not raw_cursor:
            page = ordered[:limit]
            next_cur = (
                _encode(page[-1], "next", len(page))
                if len(ordered) > limit and page
                else None
            )
            return (page, None, next_cur, None)

        decoded = schema.decode_session_cursor(raw_cursor)
        if decoded is None:
            return ([], None, None, ("InvalidCursorError", "Invalid cursor", 400))

        c_order = decoded["order"]
        direction = decoded["direction"]
        anchor_id = decoded["id"]
        anchor_time = decoded.get("time")
        anchor_offset = decoded.get("offset")

        if c_order != order:
            ordered = sorted(
                ordered,
                key=lambda s: (self._session_sort_ms(s), s.get("id") or ""),
                reverse=(c_order != "asc"),
            )
            order = c_order

        anchor_idx: Optional[int] = next(
            (idx for idx, item in enumerate(ordered) if item.get("id") == anchor_id),
            None,
        )
        if anchor_idx is None:
            if anchor_time is not None:
                desc = order != "asc"
                after_pos = len(ordered)
                for idx, item in enumerate(ordered):
                    key = (self._session_sort_ms(item), item.get("id") or "")
                    target = (anchor_time, anchor_id)
                    if (key < target) if desc else (key > target):
                        after_pos = idx
                        break
            elif anchor_offset is not None:
                after_pos = max(0, min(len(ordered), int(anchor_offset)))
            else:
                after_pos = 0
            start = after_pos if direction == "next" else max(0, after_pos - limit)
            end = min(len(ordered), start + limit)
        elif direction == "next":
            start = anchor_idx + 1
            end = min(len(ordered), start + limit)
        else:
            end = anchor_idx
            start = max(0, end - limit)

        page = ordered[start:end]
        prev_cur = (
            _encode(page[0], "previous", start)
            if start > 0 and page
            else None
        )
        next_cur = (
            _encode(page[-1], "next", end)
            if end < len(ordered) and page
            else None
        )
        return (page, prev_cur, next_cur, None)

    def _collect_filtered_sessions(
        self,
        *,
        search: Optional[str],
        workspace: Optional[str],
        project_filter: Optional[str],
        archived_filter: Optional[str],
        top_level_only: bool,
        explicit_parent: Optional[str],
        order: str,
        limit: int,
        include_peers: bool = True,
        search_stage: Optional[int] = None,
    ) -> Tuple[List[Dict[str, Any]], Optional[int]]:
        """Gather sessions matching filters across summaries, history.db, local runs, and peers."""
        by_id: Dict[str, Dict[str, Any]] = {}
        snippets: Dict[str, str] = {}
        used_stage: Optional[int] = None

        if search:
            hits, used_stage = self.state.source.search_conversations_with_stage(
                search, limit=max(limit * 4, 300),
                advance_stage=search_stage is None, stage=search_stage,
            )
            bound_map = self.state.bound_conversation_map()
            for meta, hit in hits:
                sid = bound_map.get(meta.conversation_id) or schema.session_id(meta.conversation_id)
                if self.state.meta_store.is_deleted(sid):
                    continue
                item = self.state.session_from_meta(meta, bound_map=bound_map)
                by_id[item["id"]] = item
                if hit.snippet:
                    snippets[item["id"]] = hit.snippet
        else:
            bound_map = self.state.bound_conversation_map()
            for meta in self.state.source._summaries():
                sid = bound_map.get(meta.conversation_id) or schema.session_id(meta.conversation_id)
                if self.state.meta_store.is_deleted(sid):
                    continue
                item = self.state.session_from_meta(meta, bound_map=bound_map)
                by_id[item["id"]] = item

        with self.state._lock:
            local_items = list(self.state._sessions.values())
        tokens = history_search.tokenize_query(search) if search else []
        for raw_local in local_items:
            if self.state.meta_store.is_deleted(raw_local["id"]):
                continue
            if search and raw_local["id"] in by_id:
                # A search hit (especially one with body-match snippet/title)
                # wins over a stale local created_meta copy.
                continue
            applied = self.state._apply_session_overrides(raw_local)
            if tokens:
                local_dir = (applied.get("location") or {}).get("directory") or ""
                local_hay = f"{applied.get('title') or ''} {local_dir} {applied.get('id') or ''}".lower()
                if not all(tok in local_hay for tok in tokens):
                    continue
            by_id[applied["id"]] = applied

        filtered: List[Dict[str, Any]] = []
        for item in by_id.values():
            if not self._session_matches_filters(
                item,
                top_level_only=top_level_only,
                explicit_parent=explicit_parent,
                workspace=workspace,
                project_filter=project_filter,
                archived_filter=archived_filter,
            ):
                continue
            if search:
                snip = snippets.get(item["id"], "")
                if snip:
                    directory = (item.get("location") or {}).get("directory") or ""
                    enriched_title = history_search.append_search_context_if_needed(
                        item.get("title") or "",
                        directory,
                        search,
                        snip,
                    )
                    if enriched_title != item.get("title"):
                        item = dict(item)
                        item["title"] = enriched_title
            filtered.append(item)

        if include_peers:
            raw_params: Dict[str, str] = {}
            if search:
                raw_params["search"] = search
            if workspace:
                raw_params["location[directory]"] = workspace
            if project_filter:
                raw_params["projectID"] = project_filter
            if archived_filter:
                raw_params["archived"] = archived_filter
            raw_params["order"] = order
            if explicit_parent:
                raw_params["parentID"] = explicit_parent
            else:
                raw_params["parentID"] = "null"
            for peer in self.state.peers:
                try:
                    query_fn = getattr(peer, "list_sessions_query", None)
                    if callable(query_fn) and type(peer).list_sessions_query is not Peer.list_sessions_query:
                        peer_items = peer.list_sessions_query(raw_params, limit=limit)
                    else:
                        peer_items = peer.list_sessions(limit=limit)
                except Exception:
                    continue
                for peer_item in peer_items:
                    pid = peer_item.get("id")
                    if not pid or pid in by_id:
                        continue
                    if not self._session_matches_filters(
                        peer_item,
                        top_level_only=top_level_only,
                        explicit_parent=explicit_parent,
                        workspace=workspace,
                        project_filter=project_filter,
                        archived_filter=archived_filter,
                    ):
                        continue
                    if tokens:
                        p_dir = (peer_item.get("location") or {}).get("directory") or ""
                        p_hay = f"{peer_item.get('title') or ''} {p_dir} {pid}".lower()
                        if not all(tok in p_hay for tok in tokens):
                            continue
                    filtered.append(peer_item)

        filtered.sort(
            key=lambda s: (self._session_sort_ms(s), s.get("id") or ""),
            reverse=(order != "asc"),
        )
        return filtered, used_stage

    def _handle_session_list(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        search = (query.get("search") or [None])[0]
        default_limit = "25" if search else "30"
        try:
            limit = int((query.get("limit") or [default_limit])[0])
        except ValueError:
            return self._error("InvalidRequestError", "limit must be a number", 400)
        limit = max(0, min(limit, 500))
        workspace = _query_directory(query)
        archived_filter = (query.get("archived") or [None])[0]
        raw_order = (query.get("order") or [None])[0]
        order = raw_order or "desc"
        if order not in ("asc", "desc"):
            return self._error("InvalidRequestError", "order must be asc or desc", 400)
        raw_cursor = (query.get("cursor") or [None])[0]
        project_filter = (query.get("projectID") or [None])[0]

        parent_raw = (query.get("parentID") or [None])[0]
        top_level_only = parent_raw in ("null", "", None)
        explicit_parent = None if top_level_only else parent_raw

        # The App sends only `cursor` + `limit` after the first search page.
        # Reconstruct search, filters and the progressive stage from the cursor.
        decoded_cursor: Optional[Dict[str, Any]] = None
        if raw_cursor:
            decoded_cursor = schema.decode_session_cursor(raw_cursor)
            if decoded_cursor is None:
                return self._error("InvalidCursorError", "Invalid cursor", 400)
            if not search and isinstance(decoded_cursor.get("search"), str):
                search = decoded_cursor["search"]
            filters = decoded_cursor.get("filters") if isinstance(decoded_cursor.get("filters"), dict) else {}
            if workspace is None and isinstance(filters.get("workspace"), str):
                workspace = filters["workspace"]
            if project_filter is None and isinstance(filters.get("project_filter"), str):
                project_filter = filters["project_filter"]
            if archived_filter is None and isinstance(filters.get("archived_filter"), str):
                archived_filter = filters["archived_filter"]
            if parent_raw is None and isinstance(filters.get("parent_raw"), str):
                parent_raw = filters["parent_raw"]
                top_level_only = parent_raw in ("null", "", None)
                explicit_parent = None if top_level_only else parent_raw
            if raw_order is None and isinstance(decoded_cursor.get("order"), str):
                order = decoded_cursor["order"]

        cursor_stage = decoded_cursor.get("search_stage") if decoded_cursor else None
        stream_mode = self._wants_session_stream(query)

        filtered, used_stage = self._collect_filtered_sessions(
            search=search,
            workspace=workspace,
            project_filter=project_filter,
            archived_filter=archived_filter,
            top_level_only=top_level_only,
            explicit_parent=explicit_parent,
            order=order,
            limit=max(limit, 1),
            include_peers=not bool(self.headers.get(PEER_HOP_HEADER)),
            search_stage=cursor_stage,
        )
        cursor_filters: Dict[str, Any] = {}
        if workspace is not None:
            cursor_filters["workspace"] = workspace
        if project_filter is not None:
            cursor_filters["project_filter"] = project_filter
        if archived_filter is not None:
            cursor_filters["archived_filter"] = archived_filter
        if parent_raw is not None:
            cursor_filters["parent_raw"] = parent_raw
        page, prev_cur, next_cur, cursor_err = self._paginate_session_items(
            filtered,
            limit=limit,
            raw_cursor=raw_cursor,
            order=order,
            cursor_extra={
                "search": search,
                "filters": cursor_filters,
                "search_stage": used_stage,
            },
        )
        if cursor_err is not None:
            return self._error(*cursor_err)

        if stream_mode:
            def _static_stream() -> Any:
                for entry in page:
                    yield ("session", entry)
                yield ("cursor", {"previous": prev_cur, "next": next_cur})

            self._send_session_stream(stream_mode, _static_stream())
            return

        self._json(schema.sessions_response(page, previous=prev_cur, nxt=next_cur))

    def _handle_session_get(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self.state.meta_store.is_deleted(session_id_value):
            return self._error("SessionNotFoundError", "Session not found", 404)

        local = self.state.lookup_session(session_id_value)
        if local:
            return self._json({"data": local})

        conversation = schema.conversation_id(session_id_value)
        if conversation is None:
            peer_item = self._from_peer(session_id_value)
            if peer_item is not None:
                return self._json({"data": peer_item})
            return self._error("InvalidRequestError", "Malformed session id", 400)
        conversation = self.state.conversation_for_session(session_id_value) or conversation

        meta = self.state.source.meta(conversation)
        if meta is None or self.state.source.is_empty_conversation(meta):
            return self._error("SessionNotFoundError", "Session not found", 404)
        self._json({"data": self.state.session_from_meta(meta)})

    def _handle_messages(self, session_id_value: str,
                         query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        try:
            limit = int((query.get("limit") or ["50"])[0])
        except ValueError:
            return self._error("InvalidRequestError", "limit must be a number", 400)
        if limit < 1:
            return self._error("InvalidRequestError", "limit must be positive", 400)
        if self.state.meta_store.is_deleted(session_id_value):
            return self._error("SessionNotFoundError", "Session not found", 404)

        conversation = self.state.conversation_for_session(session_id_value)
        if conversation is None:
            peer_messages = self._messages_from_peer(session_id_value, limit)
            if peer_messages is not None:
                return self._json(schema.messages_response(peer_messages))
            return self._error("InvalidRequestError", "Malformed session id", 400)

        has_db = conversation is not None and self.state.source.exists(conversation)
        local = self.state.lookup_session(session_id_value)
        if not has_db and local is None:
            return self._error("SessionNotFoundError", "Session not found", 404)

        if has_db and conversation is not None:
            self.state.watch(conversation)

        raw_cursor = (query.get("cursor") or [None])[0]
        raw_order = (query.get("order") or [None])[0]

        if raw_cursor and raw_order:
            return self._error("InvalidCursorError",
                               "Cursor cannot be combined with order", 400)

        decoded = None
        if raw_cursor:
            decoded = schema.decode_cursor(raw_cursor)
            if decoded is None:
                return self._error("InvalidCursorError", "Invalid cursor", 400)

        order = decoded["order"] if decoded else (raw_order or "desc")
        if order not in ("asc", "desc"):
            return self._error("InvalidRequestError", "order must be asc or desc", 400)
        direction = decoded["direction"] if decoded else "next"

        if has_db and conversation is not None:
            messages: List[Dict[str, Any]] = self._conversation_messages(conversation)
        else:
            messages = self._hydrate_fallback_messages(session_id_value)
        full_messages = messages

        effective = order
        if direction == "previous":
            effective = "desc" if order == "asc" else "asc"

        if decoded is not None:
            full_messages = messages
            anchor = self._resolve_message_anchor(full_messages, decoded)
            if anchor is None:
                return self._json(schema.messages_response([]))
            messages = (messages[anchor + 1:] if effective == "asc"
                        else messages[:anchor])

        if effective == "desc":
            messages = messages[::-1]
        if decoded is None and effective == "desc" and limit >= 15:
            head = messages[:limit]
            if not any(m.get("type") == "user" for m in head):
                max_scan = min(len(messages), limit + 400)
                for idx in range(limit, max_scan):
                    if messages[idx].get("type") == "user":
                        limit = idx + 1
                        break
        messages = messages[:limit]
        if direction == "previous":
            messages = messages[::-1]

        first = messages[0] if messages else None
        last = messages[-1] if messages else None
        first_meta = (self._message_cursor_info(first, full_messages)
                      if first is not None and 'full_messages' in locals() else {})
        last_meta = (self._message_cursor_info(last, full_messages)
                     if last is not None and 'full_messages' in locals() else {})
        self._json(schema.messages_response(
            messages,
            previous=(schema.encode_cursor(first["id"], order, "previous", **first_meta)
                      if first else None),
            nxt=(schema.encode_cursor(last["id"], order, "next", **last_meta)
                 if last else None),
        ))

    def _handle_session_create(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json(allow_empty=True)
        if body is None:
            return
        requested_id = (body.get("id") or "").strip() if isinstance(body.get("id"), str) else ""
        if requested_id and not re.match(r"^[A-Za-z0-9_-]{1,128}$", requested_id):
            return self._error("InvalidRequestError", "Malformed session id", 400)
        if requested_id:
            existing = self.state.lookup_session(requested_id)
            if existing is not None:
                return self._json({"data": existing})
        new_id = requested_id or schema.session_id(str(uuid.uuid4()))
        parent_id = (body.get("parentID") or "").strip() if isinstance(body.get("parentID"), str) else None
        parent_info = self.state.lookup_session(parent_id) if parent_id else None
        if parent_id and parent_info is None:
            p_conv = schema.conversation_id(parent_id)
            if p_conv:
                p_meta = self.state.source.meta(p_conv)
                if p_meta:
                    parent_info = self.state.session_from_meta(p_meta)
        body_loc = body.get("location") if isinstance(body.get("location"), dict) else {}
        directory = (
            body_loc.get("directory")
            or body.get("directory")
            or _query_directory(query)
            or ((parent_info.get("location") or {}).get("directory") if parent_info else None)
            or self._default_workspace_dir()
        )
        root, vcs = self._git_vcs_root(directory)
        project_id = _project_id_for(root)
        if os.path.isdir(directory):
            self.state.meta_store.register_project(
                directory,
                worktree=root,
                vcs=vcs,
                sandbox=(directory if os.path.abspath(directory) != os.path.abspath(root) else None),
                project_id=project_id,
            )
        title = (body.get("title") or "").strip() or "Neue Antigravity-Session"
        now = schema.now_ms()
        model_req = body.get("model") if isinstance(body.get("model"), dict) else {}
        info = schema.session_info(
            session_id_value=new_id,
            directory=directory,
            created=now,
            updated=now,
            title=title,
            project_id=project_id,
            agent=(body.get("agent") or "antigravity"),
            model_id=str(model_req.get("id") or "antigravity"),
            provider_id=str(model_req.get("providerID") or "antigravity"),
            parent_id=parent_id,
            metadata=(body.get("metadata") if isinstance(body.get("metadata"), dict) else None),
            permissions=body.get("permissions"),
            slug=f"ses-{bare_conversation_id(new_id)[:8]}",
        )
        self.state.meta_store.set_session_fields(new_id, {
            "created_meta": info,
            "directory": directory,
            "project_id": project_id,
            "title": title,
        })
        registered = self.state.register_session(info)
        created_event: Dict[str, Any] = {
            "sessionID": new_id,
            "projectID": project_id,
            "location": {"directory": directory},
            "slug": info.get("slug") or f"ses-{bare_conversation_id(new_id)[:8]}",
            "version": self.state.version,
            "title": title,
        }
        if parent_id:
            created_event["parentID"] = parent_id
        self.state.events.publish("session.created", created_event)
        self._json({"data": registered})

    def _handle_session_fork(self, session_id_value: str) -> None:
        """`POST /api/session/<id>/fork` — clone session history into a new top-level fork."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        conv = schema.conversation_id(session_id_value)
        if conv is None and self.state.lookup_session(session_id_value) is None:
            return self._error("InvalidRequestError", "Malformed session id", 400)
        found = self._session_exists(session_id_value)
        if found is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        body = self._read_json(allow_empty=True)
        if body is None:
            return
        before = body.get("before") or body.get("messageID")
        parent = found[1] or self.state._snapshot(session_id_value, found[0] or "")
        conv = (self.state.conversation_for_session(session_id_value)
                or found[0] or conv)
        has_db = bool(conv and self.state.source.exists(conv))
        msg_id_to_step: Dict[str, int] = {}
        if has_db and conv is not None:
            turns = self.state.source.turns(conv, include_tools=True)
            msgs = self._conversation_messages(conv)
            for turn in turns:
                created = turn.get("time_ms")
                if created is None:
                    created = turn["idx"]
                role = turn["role"]
                if role == "user":
                    mid = self.state.user_message_id(conv, turn["idx"], created)
                elif role == "tool":
                    mid = schema.message_id(conv, turn["idx"], "t", created)
                else:
                    mid = schema.message_id(conv, turn["idx"], "a", created)
                msg_id_to_step[mid] = int(turn["idx"])
        else:
            turns = []
            msgs = copy.deepcopy(
                self.state.meta_store.get_session(session_id_value).get("fallback_messages") or []
            )
        non_idle = [m for m in msgs if m.get("type") != "idle"]
        cutoff_step_idx: Optional[int] = None
        fallback_slice: Optional[List[Dict[str, Any]]] = None

        if isinstance(before, str) and before.strip():
            before_id = before.strip()
            match_pos: Optional[int] = None
            for idx, msg in enumerate(msgs):
                if msg["id"] == before_id:
                    match_pos = idx
                    break
            if match_pos is None:
                return self._error("MessageNotFoundError", f"Message not found: {before_id}", 404)
            if match_pos == 0 or (msgs[match_pos].get("type") != "idle" and msgs[0]["id"] == before_id):
                return self._error("InvalidRequestError", "Cannot fork before the first message", 400)
            if has_db and before_id in msg_id_to_step:
                cutoff_step_idx = msg_id_to_step[before_id]
            else:
                non_idle_before = sum(1 for m in msgs[:match_pos] if m.get("type") != "idle")
                if has_db and turns and non_idle_before < len(turns):
                    cutoff_step_idx = turns[non_idle_before]["idx"]
                else:
                    fallback_slice = [copy.deepcopy(m) for m in msgs[:match_pos] if m.get("type") != "idle"]
            boundary = {"type": "before", "messageID": before_id}
        else:
            if not non_idle:
                return self._error("InvalidRequestError", "Cannot fork an empty session", 400)
            fallback_slice = [copy.deepcopy(m) for m in non_idle]
            boundary = {"type": "through", "messageID": non_idle[-1]["id"]}

        new_cid = str(uuid.uuid4())
        new_sid = schema.session_id(new_cid)
        if has_db and conv is not None:
            self.state.source.fork_conversation_db(conv, new_cid, max_step_idx=cutoff_step_idx)
            # Clone attachment records onto the fork's user-message IDs so the
            # forked transcript renders images/files/quotes exactly like the parent.
            for turn in turns:
                if turn.get("role") != "user":
                    continue
                if cutoff_step_idx is not None and int(turn["idx"]) >= int(cutoff_step_idx):
                    continue
                created = turn.get("time_ms")
                if created is None:
                    created = turn["idx"]
                old_uid = self.state.user_message_id(conv, turn["idx"], created)
                rec = self.state.attachments.get_record(old_uid)
                if rec is None:
                    continue
                new_uid = self.state.user_message_id(new_cid, turn["idx"], created)
                copied = dict(rec)
                copied["conversation"] = new_cid
                self.state.attachments.save_record(new_uid, copied)
        now = schema.now_ms()
        directory = (parent.get("location") or {}).get("directory") or self._default_workspace_dir()
        project_id = _canonical_project_id(directory, parent.get("projectID"))
        title = _fork_title(parent.get("title")) or f"Konversation {new_cid[:8]} (fork #1)"
        if has_db and conv is not None:
            fork_steps = self.state.source.step_count(new_cid)
            if fork_steps is None:
                fork_steps = (cutoff_step_idx if cutoff_step_idx is not None
                              else len(non_idle))
            self.state.source.sync_forked_conversation_index(
                conv, new_cid, title=title, step_count=int(fork_steps),
                directory=directory, project_id=project_id, now_ms=now,
                max_step_idx=cutoff_step_idx,
            )
        fork_block = {"sessionID": session_id_value, "boundary": boundary}
        def_agent, def_model, def_prov = self.state.catalog.default_selection()
        canon_agent = accounts_catalog.canonical_agent_id(parent.get("agent")) or "auto"
        display_agent = self.state.catalog.display_agent_id(canon_agent) if canon_agent != "antigravity" else def_agent
        parent_model = parent.get("model") if isinstance(parent.get("model"), dict) else {}
        model_id_val = str(parent_model.get("id") or "").strip()
        prov_id_val = str(parent_model.get("providerID") or "").strip()
        if not model_id_val or model_id_val == "antigravity":
            model_block = {"id": def_model, "providerID": def_prov}
        else:
            model_block = {"id": model_id_val, "providerID": (prov_id_val or def_prov)}
        info = schema.session_info(
            session_id_value=new_sid,
            directory=directory,
            created=now,
            updated=now,
            title=title,
            project_id=project_id,
            agent=display_agent,
            model_id=model_block["id"],
            provider_id=model_block["providerID"],
            metadata=parent.get("metadata"),
            permissions=parent.get("permissions"),
            slug=f"ses-{new_cid[:8]}",
            fork=fork_block,
        )
        parent_env = self.state.meta_store.session_environment(session_id_value)
        store_fields: Dict[str, Any] = {
            "created_meta": info,
            "title": title,
            "directory": directory,
            "project_id": project_id,
            "fork_meta": fork_block,
            "agent": canon_agent,
            "model": model_block,
        }
        if not has_db and fallback_slice is not None:
            store_fields["fallback_messages"] = self._strip_message_files(fallback_slice)
        if parent_env:
            store_fields["environment"] = parent_env
        self.state.meta_store.set_session_fields(new_sid, store_fields)
        registered = self.state.register_session(info)
        self.state.events.publish("session.forked", {
            "sessionID": new_sid,
            "parentID": session_id_value,
            "boundary": boundary,
        })
        self._json({"data": registered})

    # -- additional session & experimental routes -------------------------
    def _handle_inbox_cancel(self, session_id_value: str, inbox_id: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None and schema.conversation_id(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        self.state.cancel_inbox_prompt(session_id_value, inbox_id)
        self.state.events.publish("session.inbox.cancelled", {
            "sessionID": session_id_value,
            "inboxID": inbox_id,
        })
        self._json({}, 204)

    def _handle_inbox_delivery(self, session_id_value: str, inbox_id: str, mode: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        self.state.update_inbox_delivery(session_id_value, inbox_id, mode)
        self.state.events.publish("session.inbox.delivery.changed", {
            "sessionID": session_id_value,
            "inboxID": inbox_id,
            "delivery": mode,
        })
        if mode == "steer":
            conversation = (self.state.conversation_for_session(session_id_value)
                            or schema.conversation_id(session_id_value))
            if conversation is not None:
                self._ensure_queue_worker(session_id_value, conversation)
        self._json({}, 204)

    def _handle_session_view(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        body = self._read_json(allow_empty=True) or {}
        idle = int(body.get("idle") or schema.now_ms())
        self.state.meta_store.set_session_fields(session_id_value, {"viewed_idle": idle})
        self.state.events.publish("session.viewed", {"sessionID": session_id_value, "idle": idle})
        self._json({}, 204)

    def _handle_session_agent(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        body = self._read_json()
        if body is None:
            return
        def_agent, def_model, def_prov = self.state.catalog.default_selection()
        raw_agent = str(body.get("agent") or def_agent).strip() or def_agent
        canon_agent = accounts_catalog.canonical_agent_id(raw_agent) or "auto"
        display_agent = self.state.catalog.display_agent_id(canon_agent)
        prev_ov = self.state.meta_store.get_session(session_id_value)
        prev = self.state.catalog.display_agent_id(prev_ov.get("agent") or def_agent)
        fields: Dict[str, Any] = {"agent": canon_agent}

        matched = next(
            (
                a
                for a in self.state.catalog.list_agents()
                if a["id"] == raw_agent
                or a["name"] == raw_agent
                or accounts_catalog.canonical_agent_id(a["id"]) == canon_agent
            ),
            None,
        )
        new_model_ref: Optional[Dict[str, str]] = None
        if matched and isinstance(matched.get("model"), dict):
            target_model = dict(matched["model"])
            cur_model = prev_ov.get("model") if isinstance(prev_ov.get("model"), dict) else None
            cur_pid = (cur_model or {}).get("providerID") or def_prov
            if cur_model is None or cur_pid != target_model["providerID"]:
                fields["model"] = target_model
                new_model_ref = target_model

        self.state.meta_store.set_session_fields(session_id_value, fields)
        self.state.drop_headless_session(session_id_value)
        self.state.events.publish("session.agent.selected", {
            "sessionID": session_id_value,
            "agent": display_agent,
            "previous": prev,
        })
        if new_model_ref is not None:
            self.state.events.publish("session.model.selected", {
                "sessionID": session_id_value,
                "model": new_model_ref,
                **({"previous": prev_ov["model"]} if isinstance(prev_ov.get("model"), dict) else {}),
            })
        self._json({}, 204)

    def _handle_session_model(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        body = self._read_json(allow_empty=True) or {}
        model = body.get("model") if isinstance(body.get("model"), dict) else body
        _, def_model, def_prov = self.state.catalog.default_selection()
        model_ref = {
            "id": str(model.get("id") or model.get("modelID") or def_model),
            "providerID": str(model.get("providerID") or def_prov),
        }
        prev = self.state.meta_store.get_session(session_id_value).get("model")
        self.state.meta_store.set_session_fields(session_id_value, {
            "model": model_ref,
        })
        self.state.drop_headless_session(session_id_value)
        payload: Dict[str, Any] = {"sessionID": session_id_value, "model": model_ref}
        if prev:
            payload["previous"] = prev
        self.state.events.publish("session.model.selected", payload)
        self._json({}, 204)

    def _handle_session_move(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        found = self._session_exists(session_id_value)
        if found is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        body = self._read_json()
        if body is None:
            return
        loc = body.get("location") if isinstance(body.get("location"), dict) else {}
        directory = str(loc.get("directory") or body.get("directory") or "").strip()
        if not directory or not os.path.isdir(directory):
            return self._error("DirectoryNotFoundError", f"Directory not found: {directory}", 404)
        root, vcs = self._git_vcs_root(directory)
        project_id = _project_id_for(root)
        self.state.meta_store.register_project(directory, worktree=root, vcs=vcs, project_id=project_id)
        self.state.meta_store.set_session_fields(session_id_value, {
            "directory": directory,
            "project_id": project_id,
        })
        self.state.drop_headless_session(session_id_value)
        self.state.events.publish("session.moved", {
            "sessionID": session_id_value,
            "projectID": project_id,
            "location": {"directory": directory},
        })
        self._json({}, 204)

    def _handle_session_text_action(self, session_id_value: str, kind: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        found = self._session_exists(session_id_value)
        if found is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        body = self._read_json()
        if body is None:
            return
        text = str(body.get("text") or body.get("command") or body.get("skill") or "").strip()
        if kind == "skill" and body.get("skill"):
            text = f"Use skill: {body['skill']}"
        if kind == "command" and body.get("command"):
            args = body.get("arguments") or ""
            text = f"/{body['command']} {args}".strip()
        if not text:
            return self._error("InvalidRequestError", f"{kind} payload must include text", 400)
        conv = (self.state.conversation_for_session(session_id_value)
                or found[0] or bare_conversation_id(session_id_value))
        if body.get("resume") is False:
            msg = schema.user_message(schema.message_id(conv, schema.now_ms() % 1000000, "u", schema.now_ms()), schema.now_ms(), text)
            msgs = list(self.state.meta_store.get_session(session_id_value).get("fallback_messages") or [])
            msgs.append(msg)
            self.state.meta_store.set_session_fields(session_id_value, {"fallback_messages": msgs})
            return self._json({"data": msg})
        msg_id = str(body.get("id") or schema.message_id(conv, int(time.time() * 1000) % 1_000_000, "p", schema.now_ms()))
        queued = schema.inbox_user(msg_id, session_id_value, schema.now_ms(), text, delivery="steer")
        baseline = self.state.source.step_snapshot(conv) if self.state.source.exists(conv) else None
        min_idx = baseline["max_idx"] if baseline else -1
        self.state.admit_inbox_prompt(session_id_value, conv, msg_id, text, queued, min_idx, hide_from_inbox=True)
        threading.Thread(
            target=self._run_prompt,
            args=(session_id_value, conv, text, msg_id),
            daemon=True,
            name=f"Connector-{kind}",
        ).start()
        self._json({"data": queued})

    def _handle_session_shell(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        found = self._session_exists(session_id_value)
        if found is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        body = self._read_json()
        if body is None:
            return
        command = str(body.get("command") or "").strip()
        if not command:
            return self._error("InvalidRequestError", "command is required", 400)
        info = found[1] or self.state._snapshot(session_id_value, found[0] or "")
        cwd = (info.get("location") or {}).get("directory") or self._default_workspace_dir()
        pid = info.get("projectID") or _project_id_for(cwd)
        env = self.state.meta_store.resolved_secrets_env(project_id=pid)
        env.update(self.state.meta_store.session_environment(session_id_value))
        shell_entry = self.state.shells.start(command, cwd, env=env)
        self.state.events.publish("session.shell.started", {"sessionID": session_id_value, "shell": shell_entry})
        self._json({}, 204)

    def _handle_session_compact(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        self._drain_body()
        self._json({}, 204)

    def _handle_session_generate(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        found = self._session_exists(session_id_value)
        if found is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        body = self._read_json(allow_empty=True) or {}
        conv = self.state.conversation_for_session(session_id_value) or found[0]
        if body.get("kind") == "title" or not body:
            title = (self.state.source.first_user_message(conv) if conv else "") or "Konversation"
            title = title.strip()[:120]
            self.state.meta_store.set_session_fields(session_id_value, {"title": title})
            if conv:
                self.state.source.sync_conversation_title(conv, title)
            self.state.events.publish("session.renamed", {"sessionID": session_id_value, "title": title})
        self._json({}, 204)

    def _handle_session_context(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        found = self._session_exists(session_id_value)
        if found is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        info = found[1] or self.state._snapshot(session_id_value, found[0] or "")
        self._json({
            "data": {
                "sessionID": session_id_value,
                "used": 0,
                "limit": 1_000_000,
                "model": info.get("model"),
                "tokens": info.get("tokens") or schema.tokens(),
            }
        })

    def _handle_session_env_get(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        self._json({"data": self.state.meta_store.session_environment(session_id_value)})

    def _handle_session_env_set(self, session_id_value: str, *, replace: bool) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        body = self._read_json(allow_empty=True) or {}
        variables = body.get("environment") if isinstance(body.get("environment"), dict) else body.get("variables")
        if not isinstance(variables, dict):
            variables = body if isinstance(body, dict) else {}
        env = self.state.meta_store.update_environment(
            session_id_value,
            replace=(variables if replace else None),
            set_vars=(None if replace else variables),
        )
        self.state.drop_headless_session(session_id_value)
        self._json({"data": env})

    def _handle_session_env_delete(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        body = self._read_json(allow_empty=True) or {}
        keys = body.get("keys") if isinstance(body.get("keys"), list) else None
        if keys:
            env = self.state.meta_store.update_environment(session_id_value, unset_keys=[str(k) for k in keys])
        else:
            env = self.state.meta_store.update_environment(session_id_value, replace={})
        self.state.drop_headless_session(session_id_value)
        self._json({"data": env})

    def _handle_session_export(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        found = self._session_exists(session_id_value)
        if found is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        conv = self.state.conversation_for_session(session_id_value) or found[0]
        info = found[1] or self.state._snapshot(session_id_value, conv or "")
        if conv and self.state.source.exists(conv):
            msgs = self._conversation_messages(conv)
        else:
            msgs = self._hydrate_fallback_messages(session_id_value)
        self._json({"data": {"info": info, "messages": msgs}})

    def _handle_session_import(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json()
        if body is None:
            return
        raw_info = body.get("info") if isinstance(body.get("info"), dict) else body
        raw_msgs = body.get("messages") if isinstance(body.get("messages"), list) else []
        new_cid = str(uuid.uuid4())
        new_sid = schema.session_id(new_cid)
        now = schema.now_ms()
        directory = (raw_info.get("location") or {}).get("directory") or self._location_dir(query)
        for message in raw_msgs:
            if not isinstance(message, dict) or message.get("type") != "user":
                continue
            msg_id = str(message.get("id") or "")
            if not msg_id:
                continue
            raw_files = message.get("files") if isinstance(message.get("files"), list) else []
            message_meta = message.get("metadata") if isinstance(message.get("metadata"), dict) else None
            if not raw_files and not message_meta:
                continue
            prompt_body: Dict[str, Any] = {
                "text": str(message.get("text") or ""),
                "metadata": message_meta,
                "files": [
                    {
                        "uri": f"data:{f.get('mime') or 'application/octet-stream'};base64,{f.get('data') or ''}",
                        "name": f.get("name") or "attachment",
                        **({"mention": f["mention"]} if "mention" in f else {}),
                    }
                    for f in raw_files
                    if isinstance(f, dict) and isinstance(f.get("data"), str)
                ],
            }
            try:
                prepared = self.state.attachments.prepare_prompt(
                    prompt_body, msg_id=msg_id, conversation=new_cid,
                    workspace_dir=directory,
                )
                message.pop("files", None)
            except AttachmentError:
                # Keep the inline payload rather than losing it on import.
                pass
        root, vcs = self._git_vcs_root(directory)
        project_id = _project_id_for(root)
        if os.path.isdir(directory):
            self.state.meta_store.register_project(directory, worktree=root, vcs=vcs, project_id=project_id)
        title = str(raw_info.get("title") or "Importierte Konversation").strip()
        info = schema.session_info(
            session_id_value=new_sid,
            directory=directory,
            created=int((raw_info.get("time") or {}).get("created") or now),
            updated=now,
            title=title,
            project_id=project_id,
            slug=f"ses-{new_cid[:8]}",
        )
        self.state.meta_store.set_session_fields(new_sid, {
            "created_meta": info,
            "directory": directory,
            "project_id": project_id,
            "title": title,
            "fallback_messages": raw_msgs,
        })
        registered = self.state.register_session(info)
        self.state.events.publish("session.created", {
            "sessionID": new_sid,
            "projectID": project_id,
            "location": {"directory": directory},
            "slug": info["slug"],
            "version": self.state.version,
            "title": title,
        })
        self._json({"data": registered})

    def _handle_session_stats(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        since_raw = (query.get("from") or [None])[0]
        until_raw = (query.get("to") or [None])[0]
        since_ms = int(since_raw) if (since_raw and since_raw.isdigit()) else None
        until_ms = int(until_raw) if (until_raw and until_raw.isdigit()) else None
        metas = self.state.source.list_conversations(limit=500)
        sessions_count = len(metas)
        steps_count = sum(max(0, int(m.step_count or 0)) for m in metas)
        prompts_count = max(sessions_count, steps_count // 4)
        days = {time.strftime("%Y-%m-%d", time.gmtime(m.last_modified_ms / 1000)) for m in metas if m.last_modified_ms}
        stats = schema.session_stats(
            sessions_count=sessions_count,
            prompts_count=prompts_count,
            steps_count=steps_count,
            active_days=len(days),
            streak=1 if days else 0,
            since_ms=since_ms,
            until_ms=until_ms,
        )
        self._json({"data": stats})

    def _handle_experimental_context(self, session_id_value: str, tail: str, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        if tail == "context":
            return self._handle_session_context(session_id_value)
        if tail == "context/files":
            return self._json({"data": []})
        return self._error("FileNotFoundError", "Context file not found", 404)

    def _handle_experimental_terminal(self, session_id_value: str, tail: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        if tail == "terminal":
            return self._json({"data": self.state.shells.list()})
        return self._json({"data": {"output": "", "lines": []}})

    def _handle_experimental_instructions(self, method: str, session_id_value: str, tail: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if self._session_exists(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        if tail == "instructions" and method == "GET":
            entries = self.state.meta_store.get_session(session_id_value).get("instruction_entries") or []
            return self._json({"data": {"entries": entries}})
        if tail == "instructions/load" and method == "POST":
            self._drain_body()
            return self._json({}, 204)
        if tail.startswith("instructions/entry"):
            entries = list(self.state.meta_store.get_session(session_id_value).get("instruction_entries") or [])
            if method == "GET":
                return self._json({"data": entries})
            if method == "PUT":
                body = self._read_json()
                if body is None:
                    return
                entry_id = tail.split("/", 2)[2] if tail.count("/") >= 2 else str(body.get("id") or f"ins_{uuid.uuid4().hex[:12]}")
                updated_entry = {**body, "id": entry_id}
                entries = [e for e in entries if e.get("id") != entry_id] + [updated_entry]
                self.state.meta_store.set_session_fields(session_id_value, {"instruction_entries": entries})
                return self._json({"data": updated_entry})
            if method == "DELETE":
                self._drain_body()
                if tail.count("/") >= 2:
                    entry_id = tail.split("/", 2)[2]
                    entries = [e for e in entries if e.get("id") != entry_id]
                    self.state.meta_store.set_session_fields(session_id_value, {"instruction_entries": entries})
                else:
                    self.state.meta_store.set_session_fields(session_id_value, {"instruction_entries": []})
                return self._json({}, 204)
        return self._error("NotFoundError", f"No instructions resource at {tail}", 404)

    def _handle_prompt(self, session_id_value: str) -> None:
        """`POST /api/session/<id>/prompt` — send a message into a session.

        The message goes into the *existing* Antigravity conversation
        (`agy --conversation <id> --print`), not into a new one: a prompt typed
        in the App belongs to the conversation the user is looking at.

        Returns as soon as the message is queued, exactly as the App expects;
        the reply streams over `/api/event`.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json(max_bytes=MAX_PROMPT_BODY_BYTES)
        if body is None:
            return

        conversation = self.state.conversation_for_session(session_id_value)
        if conversation is None:
            return self._error("InvalidRequestError", "Malformed session id", 400)

        local = self.state.lookup_session(session_id_value)
        if local is None and not self.state.source.exists(conversation):
            return self._error("SessionNotFoundError", "Session not found", 404)

        raw_id = body.get("id")
        msg_id = (
            raw_id.strip()
            if isinstance(raw_id, str) and raw_id.strip()
            else schema.message_id(
                conversation, int(time.time() * 1000) % 1_000_000, "p", schema.now_ms()
            )
        )
        delivery = body.get("delivery") if body.get("delivery") in ("steer", "queue") else "steer"

        # Idempotent retries must not re-parse / re-materialize a large body.
        existing = self.state.get_admitted_prompt(session_id_value, msg_id)
        if existing is not None:
            return self._json({"data": existing})

        snapshot = self.state._snapshot(session_id_value, conversation)
        workspace_dir = (snapshot.get("location") or {}).get("directory") or ""
        try:
            prepared = self.state.attachments.prepare_prompt(
                body,
                msg_id=msg_id,
                conversation=conversation,
                workspace_dir=workspace_dir or None,
            )
        except AttachmentError as exc:
            return self._error("InvalidRequestError", str(exc), 400)
        if not prepared.has_content:
            return self._error("InvalidRequestError", "text is required", 400)
        text = prepared.text
        model_text = prepared.model_text
        transcript_files = prepared.files_payload
        metadata = prepared.metadata
        # `prepare_prompt` already persisted the prompt record (text, metadata,
        # file descriptors); nothing to write here.

        # A staged revert settles before admitting new work (OpenCode
        # `Session.prompt` commits the revert right before admission).
        if self.state.has_staged_revert(session_id_value) and not self.state.is_session_busy(session_id_value):
            with self.state.conversation_lock(conversation):
                if (self.state.has_staged_revert(session_id_value)
                        and not self.state.is_session_busy(session_id_value)):
                    result = self.state.commit_staged_revert_locked(
                        session_id_value, conversation
                    )
                    if result is not None and not result.get("ok"):
                        # A stale boundary that no longer exists must not block
                        # the prompt forever; drop it and continue normally.
                        self.state.meta_store.set_session_fields(session_id_value, {
                            "revert": None, "revert_boundary": None,
                        })

        # Persist inline agent/model selection when supplied directly on prompt
        override_fields: Dict[str, Any] = {}
        if isinstance(body.get("agent"), str) and body["agent"].strip():
            override_fields["agent"] = body["agent"].strip()
        raw_model = body.get("model")
        if isinstance(raw_model, dict) and (raw_model.get("id") or raw_model.get("modelID")):
            _, def_model, def_prov = self.state.catalog.default_selection()
            override_fields["model"] = {
                "id": str(raw_model.get("id") or raw_model.get("modelID") or def_model),
                "providerID": str(raw_model.get("providerID") or def_prov),
            }
        if override_fields:
            self.state.meta_store.set_session_fields(session_id_value, override_fields)

        if self.state.was_inbox_admitted(conversation, msg_id):
            return self._json({"data": schema.inbox_user(
                msg_id, session_id_value, schema.now_ms(), text, delivery=delivery,
                metadata=metadata, files=transcript_files,
            )})
        queued = schema.inbox_user(
            msg_id, session_id_value, schema.now_ms(), text, delivery=delivery,
            metadata=metadata, files=transcript_files,
        )
        # `resume: false` means "queue it, do not run" — honoured by not
        # starting the worker, so the item really does wait.
        resume = body.get("resume", True) is not False
        busy = self.state.is_session_busy(session_id_value) or bool(self.state.pending_inbox(session_id_value))
        hide_from_inbox = resume and not busy
        baseline = self.state.source.step_snapshot(conversation)
        min_idx = baseline["max_idx"] if baseline else -1
        self.state.admit_inbox_prompt(
            session_id_value, conversation, msg_id, text, queued, min_idx,
            hide_from_inbox=hide_from_inbox,
            auto_run=resume,
            model_text=model_text,
            files=transcript_files,
            metadata=metadata,
        )
        # Publish `enqueued` before launching the worker so `delivered` never races ahead.
        self._json({"data": queued})
        enqueued_payload: Dict[str, Any] = {"text": text}
        if metadata:
            enqueued_payload["metadata"] = metadata
        if transcript_files:
            enqueued_payload["files"] = transcript_files
        self.state.events.publish("session.inbox.enqueued", {
            "sessionID": session_id_value,
            "inboxID": msg_id,
            "item": {
                "type": "user",
                "delivery": delivery,
                "payload": enqueued_payload,
            },
        })
        if resume:
            self._ensure_queue_worker(session_id_value, conversation)

    def _emit_step_start(self, session_id_value: str, assistant_id: str,
                         with_text: bool = True) -> None:
        agent_id, model_ref = self.state.session_agent_and_model(session_id_value)
        self.state.events.publish("session.step.started", {
            "sessionID": session_id_value,
            "assistantMessageID": assistant_id,
            "agent": agent_id,
            "model": model_ref,
            "started": schema.now_ms(),
        })
        if with_text:
            self.state.events.publish("session.text.started", {
                "sessionID": session_id_value,
                "assistantMessageID": assistant_id,
                "ordinal": 0,
            })

    def _emit_step_finish(self, session_id_value: str, assistant_id: str,
                          full_text: str, error: Optional[str] = None,
                          with_text: bool = True) -> None:
        if with_text:
            self.state.events.publish("session.text.ended", {
                "sessionID": session_id_value,
                "assistantMessageID": assistant_id,
                "ordinal": 0,
                "text": full_text,
            })
        if error:
            self.state.events.publish("session.step.failed", {
                "sessionID": session_id_value,
                "assistantMessageID": assistant_id,
                "error": schema.session_error(error),
            })
        else:
            self.state.events.publish("session.step.ended", {
                "sessionID": session_id_value,
                "assistantMessageID": assistant_id,
                "finish": "stop",
                "cost": 0,
                "tokens": schema.tokens(),
            })

    def _run_prompt_tui(self, session_id_value: str, conversation: str,
                        text: str, run: _ActiveRun) -> Tuple[Optional[str], bool]:
        """Inject prompt into an active `agy-full` TUI and stream SQLite turn updates.

        Returns `(error_message, handled_by_tui)`. When `handled_by_tui` is False,
        the caller falls back cleanly to headless `agy --print`.
        """
        baseline = self.state.source.step_snapshot(conversation)
        base_max_idx = baseline["max_idx"] if baseline else -1

        ok, err = tui_bridge.send_tui_prompt(
            conversation, text, directory=self.state.tui_dir
        )
        if not ok:
            return err, False

        poll_interval = max(0.05, self.state._tui_poll_interval)
        settle_seconds = max(0.2, self.state._tui_settle_seconds)
        deadline = time.monotonic() + 1800.0
        last_sig = baseline["signature"] if baseline else None
        last_change_at = time.monotonic()
        saw_activity = False
        seen_asst: Dict[int, Dict[str, Any]] = {}
        seen_tools: Dict[int, Dict[str, Any]] = {}
        open_asst_idx: Optional[int] = None

        def _close_open_asst(err_msg: Optional[str] = None) -> None:
            nonlocal open_asst_idx
            if open_asst_idx is None:
                return
            entry = seen_asst.get(open_asst_idx)
            if entry and not entry["closed"]:
                self._emit_step_finish(
                    session_id_value, entry["id"], entry["text"], error=err_msg
                )
                entry["closed"] = True
            open_asst_idx = None

        while time.monotonic() < deadline:
            if run.interrupted:
                _close_open_asst()
                return None, True

            time.sleep(poll_interval)
            snap = self.state.source.step_snapshot(conversation)
            if snap is None:
                continue

            now = time.monotonic()
            sig = snap["signature"]
            if sig != last_sig:
                last_sig = sig
                last_change_at = now
            if snap["max_idx"] > base_max_idx:
                saw_activity = True

            items = snap.get("items") or snap["turns"]
            self.state.reconcile_user_turns(conversation, items)
            new_items = [item for item in items if item["idx"] > base_max_idx]

            for item in new_items:
                t_idx = item["idx"]
                role = item["role"]
                created = item.get("time_ms") or t_idx
                if role == "tool":
                    _close_open_asst()
                    tool = item["tool"]
                    t_state = seen_tools.get(t_idx)
                    if t_state is None:
                        asst_id = schema.message_id(conversation, t_idx, "t", created)
                        self.state.publish_tool_started(session_id_value, asst_id, tool)
                        status_now = "running"
                        if tool["state_status"] != "running":
                            self.state.publish_tool_finished(session_id_value, asst_id, tool)
                            status_now = tool["state_status"]
                        seen_tools[t_idx] = {"id": asst_id, "state": status_now}
                        last_change_at = now
                    elif t_state["state"] == "running" and tool["state_status"] != "running":
                        self.state.publish_tool_finished(session_id_value, t_state["id"], tool)
                        t_state["state"] = tool["state_status"]
                        last_change_at = now
                    continue

                if role != "assistant":
                    continue

                t_text = item["text"]
                entry = seen_asst.get(t_idx)
                if entry is None:
                    _close_open_asst()
                    asst_id = schema.message_id(conversation, t_idx, "a", created)
                    self._emit_step_start(session_id_value, asst_id)
                    if t_text:
                        self.state.events.publish("session.text.delta", {
                            "sessionID": session_id_value,
                            "assistantMessageID": asst_id,
                            "ordinal": 0,
                            "delta": t_text,
                        })
                    seen_asst[t_idx] = {"id": asst_id, "text": t_text, "closed": False}
                    open_asst_idx = t_idx
                    last_change_at = now
                elif t_text != entry["text"]:
                    if len(t_text) > len(entry["text"]) and t_text.startswith(entry["text"]):
                        delta = t_text[len(entry["text"]):]
                        self.state.events.publish("session.text.delta", {
                            "sessionID": session_id_value,
                            "assistantMessageID": entry["id"],
                            "ordinal": 0,
                            "delta": delta,
                        })
                    entry["text"] = t_text
                    last_change_at = now

            if not saw_activity:
                if not tui_bridge.has_live_tui(conversation, directory=self.state.tui_dir):
                    return "TUI exited before accepting prompt", True
                continue

            if snap["active_steps"] > 0 or any(t["state"] == "running" for t in seen_tools.values()):
                continue

            expects_followup = bool(snap.get("expects_followup"))
            has_assistant_turn = any(t["role"] == "assistant" for t in new_items)
            # Keep Stop active across intermediate subturns (`expects_followup`:
            # tool call completed or `step_type=15` contains `call_<id>`) and
            # while live TUI PTY output is actively redrawing spinners/tokens.
            if not has_assistant_turn or expects_followup:
                required_quiet = max(settle_seconds, self.state._tui_followup_seconds)
                tui_info = tui_bridge.ping_tui(conversation, directory=self.state.tui_dir)
                if tui_info is None:
                    _close_open_asst()
                    return None, True
                if tui_info.get("pty_busy") and (now - last_change_at) < max(required_quiet * 2.5, 45.0):
                    continue
            else:
                required_quiet = settle_seconds

            if (now - last_change_at) >= required_quiet:
                last_err = next((t.get("error") for t in reversed(new_items) if t["role"] == "assistant"), False)
                err_msg = "Antigravity TUI reported an error" if last_err else None
                _close_open_asst(err_msg=err_msg)
                return err_msg, True

            if not tui_bridge.has_live_tui(conversation, directory=self.state.tui_dir):
                _close_open_asst()
                return None, True

        _close_open_asst()
        return "Timed out waiting for TUI turn", True

    @staticmethod
    def _capture_conversation_id_from(source: Any,
                                      current: Optional[str]) -> Optional[str]:
        if current or not isinstance(source, dict):
            return current
        for key in ("conversation_id", "conversationID", "conversationId"):
            raw = source.get(key)
            if isinstance(raw, str):
                parsed = schema.conversation_id(raw.strip())
                if parsed:
                    return parsed
        conv = source.get("conversation")
        if isinstance(conv, dict):
            return ConnectorHandler._capture_conversation_id_from(conv, current)
        return None

    def _consume_headless_event(
        self,
        event: Dict[str, Any],
        *,
        session_id_value: str,
        conversation: str,
        assistant_id: str,
        step_open: List[bool],
        collected: List[str],
        discovered: List[Optional[str]],
    ) -> Tuple[Optional[str], bool]:
        """Fold one NDJSON event from `agy --input-format stream-json` into state.

        Returns `(result_error, is_result_event)`.
        """
        raw_line = event.get("_raw")
        if isinstance(raw_line, str):
            if not step_open[0]:
                step_open[0] = True
                self._emit_step_start(session_id_value, assistant_id)
            collected.append(raw_line)
            self.state.events.publish("session.text.delta", {
                "sessionID": session_id_value,
                "assistantMessageID": assistant_id,
                "ordinal": 0,
                "delta": raw_line,
            })
            return None, False

        kind = event.get("event")
        if kind == "init":
            init_payload = event.get("init") if isinstance(event.get("init"), dict) else event
            discovered[0] = self._capture_conversation_id_from(init_payload, discovered[0])
            discovered[0] = self._capture_conversation_id_from(event, discovered[0])

        result_payload = event.get("result") if isinstance(event.get("result"), dict) else None
        if result_payload is None and isinstance(event.get("status"), str):
            # Some older/fake `agy` outputs emit a flat top-level result
            # (no `event`/`result` wrapper); treat that as a completed turn.
            result_payload = event

        if result_payload is not None:
            discovered[0] = self._capture_conversation_id_from(result_payload, discovered[0])
            discovered[0] = self._capture_conversation_id_from(event, discovered[0])
            status = result_payload.get("status")
            result_error: Optional[str] = None
            if status == "ERROR":
                result_error = str(result_payload.get("error") or "agy reported an error")[:2000]
            else:
                response = str(result_payload.get("response") or "").strip()
                if response and not collected:
                    collected.append(response)
            return result_error, True

        if kind == "init":
            return None, False

        payload = event.get("step_update")
        if not isinstance(payload, dict):
            payload = {}
        step_type = payload.get("step_type")
        if step_type in ("agent_response", "agent_text"):
            chunk = (
                payload.get("text_delta")
                or payload.get("text")
                or payload.get("delta")
                or ""
            )
            if chunk:
                if not step_open[0]:
                    step_open[0] = True
                    self._emit_step_start(session_id_value, assistant_id)
                collected.append(chunk)
                self.state.events.publish("session.text.delta", {
                    "sessionID": session_id_value,
                    "assistantMessageID": assistant_id,
                    "ordinal": 0,
                    "delta": chunk,
                })
        return None, False

    def _run_prompt_print(self, session_id_value: str, conversation: str,
                          text: str, run: _ActiveRun,
                          msg_id: Optional[str] = None) -> Tuple[str, Optional[str]]:
        """Run headless `agy` (`--input-format stream-json` or one-shot `--print`).

        Persistently driving one `stream-json` process per session lets
        detached/headless conversation keep more than a single turn alive
        without an open TUI, including autonomous timers and background tasks.
        Existing Antigravity conversations are continued with `--conversation`.
        A brand-new App session has no Antigravity SQLite database yet; the
        first turn starts a fresh conversation and binds its real UUID to the
        stable App session ID afterwards.
        """
        agent_id, model_ref = self.state.session_agent_and_model(session_id_value)
        settings_dir = os.path.join(str(self.state.meta_store.directory), "go-settings")
        collected: List[str] = []
        error: Optional[str] = None
        conv_exists_at_start = self.state.source.exists(conversation)
        has_bound_conversation = bool(self.state._bound_conversation_id(session_id_value))
        continue_existing = conv_exists_at_start or has_bound_conversation
        conv_before = set()
        conv_dir = getattr(self.state.source, "conv_dir", None)
        if not conv_exists_at_start and conv_dir and os.path.isdir(conv_dir):
            try:
                conv_before = {name for name in os.listdir(conv_dir) if name.endswith(".db")}
            except OSError:
                conv_before = set()
        discovered: List[Optional[str]] = [None]
        assistant_id = schema.message_id(
            conversation, int(time.time() * 1000) % 1_000_000, "r", schema.now_ms()
        )
        step_open = [False]
        use_stream_json = _should_use_stream_json(self.state.agy_command)

        def _proved_unavailable() -> None:
            nonlocal error
            error = (error or "agy not found in PATH") if not error else error + "\nagy not found in PATH"
            if discovered[0] and discovered[0] != conversation and not continue_existing:
                self.state.rebind_conversation(session_id_value, conversation, discovered[0])
            effective_conv = discovered[0] or conversation
            if msg_id is not None and not self.state.source.exists(effective_conv):
                self._append_fallback_turn(
                    session_id_value, effective_conv, msg_id, text, "", error
                )
            self._emit_step_start(session_id_value, assistant_id, with_text=False)
            self._emit_step_finish(
                session_id_value, assistant_id, "", error=error, with_text=False
            )
            return "", error

        stream_session: Optional[_HeadlessStreamSession] = None
        try:
            snap = self.state._snapshot(session_id_value, conversation)
            cwd = (snap.get("location") or {}).get("directory") or ""
            popen_cwd = cwd if cwd and os.path.isdir(cwd) else None
            pid = snap.get("projectID") or (_project_id_for(cwd) if cwd else None)
            merged_env = dict(os.environ)
            merged_env.update(self.state.meta_store.resolved_secrets_env(project_id=pid))
            merged_env.update(self.state.meta_store.session_environment(session_id_value))
            exec_flags, merged_env = self.state.catalog.resolve_execution(
                agent_id=agent_id,
                model_id=model_ref["id"],
                provider_id=model_ref["providerID"],
                base_env=merged_env,
                settings_dir=settings_dir,
            )

            if use_stream_json:
                add_dirs = tuple(self.state.attachments.add_dirs_for_record(msg_id))
                profile_env = tuple(sorted(
                    (k, v) for k, v in merged_env.items()
                    if k.startswith("AGY_")
                    or k.startswith("OPENCODE_GO_")
                    or k == "MODEL"
                    or k.endswith("_API_KEY")
                ))
                profile_key = (
                    tuple(self.state.agy_command),
                    tuple(exec_flags),
                    popen_cwd or "",
                    add_dirs,
                    hashlib.sha256(json.dumps(profile_env, sort_keys=True).encode("utf-8")).hexdigest(),
                )
                stream_session = self.state.get_or_start_headless_session(
                    session_id_value,
                    profile_key=profile_key,
                    bound_conversation=conversation if continue_existing else None,
                    command=self._build_headless_stream_json_command(
                        exec_flags=exec_flags,
                        continue_existing=continue_existing,
                        conversation=conversation,
                        add_dirs=add_dirs,
                    ),
                    cwd=popen_cwd,
                    env=merged_env,
                )
                prompt_line = self._encode_headless_stream_prompt(text)
                if stream_session.closed or stream_session.proc.poll() is not None:
                    # Process exited between turns (e.g. after an idle/TTL exit);
                    # restart once transparently with the same conversation.
                    self.state.drop_headless_session(session_id_value, stream_session, terminate=False)
                    stream_session = self.state.get_or_start_headless_session(
                        session_id_value,
                        profile_key=profile_key,
                        bound_conversation=conversation if continue_existing else None,
                        command=self._build_headless_stream_json_command(
                            exec_flags=exec_flags,
                            continue_existing=continue_existing,
                            conversation=conversation,
                            add_dirs=add_dirs,
                        ),
                        cwd=popen_cwd,
                        env=merged_env,
                    )
                if stream_session.turn_count > 0:
                    self.state.drain_headless_events(stream_session)
                if not self.state.write_headless_prompt(stream_session, prompt_line):
                    if run.interrupted:
                        return "", None
                    self.state.drop_headless_session(session_id_value, stream_session, terminate=True)
                    stream_session = self.state.get_or_start_headless_session(
                        session_id_value,
                        profile_key=profile_key,
                        bound_conversation=conversation if continue_existing else None,
                        command=self._build_headless_stream_json_command(
                            exec_flags=exec_flags,
                            continue_existing=continue_existing,
                            conversation=conversation,
                            add_dirs=add_dirs,
                        ),
                        cwd=popen_cwd,
                        env=merged_env,
                    )
                    if not self.state.write_headless_prompt(stream_session, prompt_line):
                        self.state.drop_headless_session(session_id_value, stream_session, terminate=True)
                        return _proved_unavailable()

                proc = stream_session.proc
                with run.lock:
                    run.proc = proc

                saw_result = False
                while True:
                    if run.interrupted:
                        break
                    try:
                        event = stream_session.events.get(timeout=0.5)
                    except queue.Empty:
                        if stream_session.eof.is_set() and proc.poll() is not None:
                            break
                        continue
                    if event is None:
                        # stdout EOF: one final drain happens naturally because
                        # the reader puts EOF after every parsed event.
                        break
                    result_error, is_result = self._consume_headless_event(
                        event,
                        session_id_value=session_id_value,
                        conversation=conversation,
                        assistant_id=assistant_id,
                        step_open=step_open,
                        collected=collected,
                        discovered=discovered,
                    )
                    self.state.touch_headless_session(stream_session)
                    if result_error:
                        error = result_error
                    if is_result:
                        saw_result = True
                        break

                if run.interrupted:
                    # The process may still be in the middle of a tool call;
                    # drop it so the next prompt starts cleanly in the same
                    # conversation instead of queueing behind the killed turn.
                    self.state.drop_headless_session(session_id_value, stream_session, terminate=True)
                elif not saw_result and (proc.poll() is not None or stream_session.eof.is_set()):
                    # Process died mid-turn without a result event; discard it
                    # so the next prompt starts a fresh process.
                    err_tail = self.state.stderr_tail_for(stream_session)
                    self.state.drop_headless_session(session_id_value, stream_session, terminate=False)
                    if not error:
                        rc = proc.poll()
                        if rc not in (0, None):
                            error = (err_tail or "").strip()[:2000] or f"exit {rc}"
                        elif "AGY_ERROR" in err_tail:
                            error = err_tail.strip()[:2000]
                        else:
                            error = "agy stream-json process exited before result"
            else:
                command = list(self.state.agy_command) + list(exec_flags)
                if (
                    os.environ.get("AGY_CONNECTOR_SKIP_PERMISSIONS", "1") != "0"
                    and "--dangerously-skip-permissions" not in command
                ):
                    command.append("--dangerously-skip-permissions")
                if continue_existing:
                    command += ["--conversation", conversation]
                for add_dir in self.state.attachments.add_dirs_for_record(msg_id):
                    command += ["--add-dir", add_dir]
                command += [
                    "--print", text,
                    "--output-format", "stream-json",
                ]
                proc = subprocess.Popen(
                    command,
                    cwd=popen_cwd,
                    env=merged_env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    bufsize=1,
                    start_new_session=True,
                )
                with run.lock:
                    run.proc = proc
                assert proc.stdout is not None
                for line in proc.stdout:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        event = json.loads(line)
                    except json.JSONDecodeError:
                        self._consume_headless_event(
                            {"_raw": line},
                            session_id_value=session_id_value,
                            conversation=conversation,
                            assistant_id=assistant_id,
                            step_open=step_open,
                            collected=collected,
                            discovered=discovered,
                        )
                        continue
                    if not isinstance(event, dict):
                        continue
                    result_error, _ = self._consume_headless_event(
                        event,
                        session_id_value=session_id_value,
                        conversation=conversation,
                        assistant_id=assistant_id,
                        step_open=step_open,
                        collected=collected,
                        discovered=discovered,
                    )
                    if result_error:
                        error = result_error

                stderr = proc.stderr.read() if proc.stderr else ""
                try:
                    proc.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    try:
                        if hasattr(os, "killpg"):
                            os.killpg(proc.pid, signal.SIGKILL)
                    except OSError:
                        pass
                    try:
                        proc.wait(timeout=1)
                    except subprocess.TimeoutExpired:
                        pass
                for pipe in (proc.stdout, proc.stderr):
                    if pipe is not None:
                        pipe.close()
                if run.interrupted:
                    pass
                elif proc.returncode not in (0, None) and not error:
                    error = (stderr or "").strip()[:2000] or f"exit {proc.returncode}"
                elif not error and "AGY_ERROR" in (stderr or ""):
                    # The quota path writes the reason to stderr and still exits 0.
                    error = stderr.strip()[:2000]
        except FileNotFoundError:
            return _proved_unavailable()
        except Exception as exc:  # pragma: no cover - defensive
            error = f"{type(exc).__name__}: {exc}"

        reply = "".join(collected).strip()
        discovered_conversation = discovered[0]
        if not conv_exists_at_start and not discovered_conversation and conv_dir and os.path.isdir(conv_dir):
            try:
                after = {name for name in os.listdir(conv_dir) if name.endswith(".db")}
                new_dbs = sorted(after - conv_before)
                if len(new_dbs) == 1:
                    discovered_conversation = schema.conversation_id(new_dbs[0][:-3])
            except OSError:
                pass
        if discovered_conversation and discovered_conversation != conversation:
            # Rebind only a brand-new App session whose placeholder conversation
            # did not exist yet. An existing conversation (especially a fork) must
            # never be re-pointed at another UUID if the CLI reports a parent id.
            if not continue_existing:
                self.state.rebind_conversation(session_id_value, conversation, discovered_conversation)
            else:
                discovered_conversation = conversation
        if use_stream_json and stream_session is not None:
            bound_for_session = discovered_conversation or (conversation if continue_existing else None)
            if bound_for_session:
                self.state.bind_headless_conversation(session_id_value, stream_session, bound_for_session)

        effective_conv = discovered_conversation or conversation
        if not self.state.source.exists(effective_conv):
            # Standalone fallback when `agy` produced no conversation DB (e.g.
            # fake/older CLI or failed turn): keep the transcript in the App so
            # the conversation remains visible and forkable.
            if msg_id is not None:
                self._append_fallback_turn(
                    session_id_value, effective_conv, msg_id, text, reply, error
                )

        if run.interrupted:
            if step_open[0]:
                self._emit_step_finish(session_id_value, assistant_id, reply)
            return reply, None

        if error:
            had_text = step_open[0]
            if not step_open[0]:
                step_open[0] = True
                self._emit_step_start(session_id_value, assistant_id, with_text=False)
            self._emit_step_finish(
                session_id_value, assistant_id, reply, error=error, with_text=had_text
            )
            return reply, error

        if reply:
            if not step_open[0]:
                step_open[0] = True
                self._emit_step_start(session_id_value, assistant_id)
                self.state.events.publish("session.text.delta", {
                    "sessionID": session_id_value,
                    "assistantMessageID": assistant_id,
                    "ordinal": 0,
                    "delta": reply,
                })
            self._emit_step_finish(session_id_value, assistant_id, reply)
        return reply, None

    def _build_headless_stream_json_command(self, *, exec_flags: List[str],
                                            continue_existing: bool, conversation: str,
                                            add_dirs: Tuple[str, ...]) -> List[str]:
        command = list(self.state.agy_command) + list(exec_flags)
        if (
            os.environ.get("AGY_CONNECTOR_SKIP_PERMISSIONS", "1") != "0"
            and "--dangerously-skip-permissions" not in command
        ):
            command.append("--dangerously-skip-permissions")
        if continue_existing:
            command += ["--conversation", conversation]
        for add_dir in add_dirs:
            command += ["--add-dir", add_dir]
        command += ["--input-format", "stream-json", "--output-format", "stream-json"]
        return command

    @staticmethod
    def _encode_headless_stream_prompt(text: str) -> str:
        return json.dumps({
            "event": "user",
            "message": {"content": text},
        }, ensure_ascii=False) + "\n"

    def _append_fallback_turn(self, session_id_value: str, conversation: str,
                              msg_id: str, text: str, reply: str,
                              error: Optional[str]) -> None:
        """Persist a standalone transcript turn when no Antigravity DB exists."""
        now = schema.now_ms()
        stored = self.state.meta_store.get_session(session_id_value)
        msgs = [m for m in (stored.get("fallback_messages") or [])
                if m.get("type") != "idle"]
        fields = self.state.attachments.user_message_fields(msg_id)
        if fields is not None:
            ui_text, metadata, _files = fields
            msgs.append(schema.user_message(msg_id, now, ui_text, metadata=metadata))
        else:
            msgs.append(schema.user_message(msg_id, now, text))
        if reply:
            agent_id, model_ref = self.state.session_agent_and_model(session_id_value)
            msgs.append(schema.assistant_message(
                schema.message_id(conversation, now % 1_000_000, "a", now + 1),
                now + 1,
                [schema.text_part(reply)],
                completed=now + 1,
                agent=agent_id,
                model_id=model_ref["id"],
                provider_id=model_ref["providerID"],
            ))
        if error:
            msgs.append(schema.idle_message(
                schema.message_id(conversation, now % 1_000_000, "i", now + 2),
                now + 2,
                "failed",
            ))
        else:
            msgs.append(schema.idle_message(
                schema.message_id(conversation, now % 1_000_000, "i", now + 2),
                now + 2,
                "succeeded",
            ))
        self.state.meta_store.set_session_fields(session_id_value, {
            "fallback_messages": msgs,
        })

    def _ensure_queue_worker(self, session_id_value: str, conversation: str) -> None:
        with self.state._lock:
            existing = self.state._queue_workers.get(session_id_value)
            if existing is not None and existing.is_alive():
                return
            worker = threading.Thread(
                target=self._drain_session_queue,
                args=(session_id_value, conversation),
                daemon=True,
                name=f"ConnectorQueue-{session_id_value[-8:]}",
            )
            self.state._queue_workers[session_id_value] = worker
            worker.start()

    def _drain_session_queue(self, session_id_value: str, conversation: str) -> None:
        me = threading.current_thread()
        try:
            while True:
                entry = self.state.pop_next_inbox_prompt(session_id_value)
                if entry is None:
                    break
                interrupted = self._run_prompt(
                    session_id_value,
                    conversation,
                    entry.get("model_text") or entry["text"],
                    entry["item"]["id"],
                )
                if interrupted:
                    break
        finally:
            with self.state._lock:
                if self.state._queue_workers.get(session_id_value) is me:
                    del self.state._queue_workers[session_id_value]

    def _run_prompt(self, session_id_value: str, conversation: str,
                    text: str, msg_id: str) -> bool:
        """Execute a prompt against either the live `agy-full` TUI or `agy --print`.

        Serialized per conversation so a live TUI and a headless subprocess never
        write to the same SQLite WAL concurrently (`TRAJ_STORAGE_V1_INVARIANT`).
        Returns True if the run was interrupted by the user.
        """
        conversation = self.state.conversation_for_session(session_id_value) or conversation
        conv_lock = self.state.conversation_lock(conversation)
        with conv_lock:
            conversation = self.state.conversation_for_session(session_id_value) or conversation
            if self.state.has_staged_revert(session_id_value):
                revert_result = self.state.commit_staged_revert_locked(
                    session_id_value, conversation
                )
                if revert_result is not None and not revert_result.get("ok"):
                    self.state.meta_store.set_session_fields(session_id_value, {
                        "revert": None, "revert_boundary": None,
                    })
            use_tui = tui_bridge.has_live_tui(conversation, directory=self.state.tui_dir)
            run = self.state.begin_run(
                session_id_value, conversation, msg_id, mode="tui" if use_tui else "print"
            )
            error: Optional[str] = None
            reply = ""
            try:
                self.state.mark_inbox_delivered(session_id_value, msg_id)
                self.state.events.publish("session.inbox.delivered", {
                    "sessionID": session_id_value,
                    "inboxID": msg_id,
                })
                self.state.events.publish("session.execution.started", {
                    "sessionID": session_id_value,
                })
                self.state.events.publish("session.status", {
                    "sessionID": session_id_value,
                    "status": {"type": "busy"},
                })

                handled = False
                if use_tui:
                    error, handled = self._run_prompt_tui(
                        session_id_value, conversation, text, run
                    )
                if not handled:
                    reply, error = self._run_prompt_print(
                        session_id_value, conversation, text, run, msg_id=msg_id
                    )

                if os.environ.get("AGY_CONNECTOR_QUIET", "0") != "1":
                    outcome = "interrupted" if run.interrupted else ("error" if error else ("reply" if (reply or handled) else "empty"))
                    detail = (error or "")[:160].replace("\n", " ")
                    sys.stderr.write(
                        f"[connector] prompt {session_id_value} ({'tui' if handled else 'print'}) {outcome}"
                        + (f": {detail}" if detail else "") + "\n"
                    )

                if run.interrupted:
                    self.state.events.publish("session.execution.interrupted", {
                        "sessionID": session_id_value,
                        "reason": "user",
                    })
                elif error:
                    self.state.events.publish("session.execution.failed", {
                        "sessionID": session_id_value,
                        "error": schema.session_error(error),
                    })
                else:
                    self.state.events.publish("session.execution.succeeded", {
                        "sessionID": session_id_value,
                    })

                self.state.events.publish("session.status", {
                    "sessionID": session_id_value,
                    "status": {"type": "idle"},
                })
                current_conv = self.state.conversation_for_session(session_id_value) or conversation
                self.state.refresh_watched(conversation)
                if current_conv != conversation:
                    self.state.refresh_watched(current_conv)
                # Persist the client msg_id -> step idx binding right away so
                # it survives a service restart even without a later transcript read.
                try:
                    self.state.reconcile_user_turns(
                        current_conv,
                        self.state.source.turns(current_conv, include_tools=True),
                    )
                except Exception:
                    pass
                return bool(run.interrupted)
            finally:
                self.state.finish_run(session_id_value, run)

    def _session_snapshot(self, session_id_value: str, conversation: str) -> Dict[str, Any]:
        """The session as it is now, after the conversation grew."""
        return self.state._snapshot(session_id_value, conversation)

    def _handle_events(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)

        types = query.get("types") or query.get("type") or []
        channel = self.state.events.subscribe(types or None)

        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()

        try:
            # The App aborts immediately unless frame 1 is
            # `{"type": "server.connected", "data": {"stream": ...}}`.
            frame = schema.sse_frame(
                EVENT_CONNECTED,
                {"stream": uuid.uuid4().hex},
                event_id="evt_0",
            )
            self.wfile.write(frame.encode("utf-8"))
            self.wfile.flush()
            while True:
                try:
                    frame = channel.get(timeout=15.0)
                except queue.Empty:
                    # A comment keeps proxies and the App's reader alive.
                    self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
                    continue
                self.wfile.write(frame.encode("utf-8"))
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            self.state.events.unsubscribe(channel)

    # -- helpers ----------------------------------------------------------
    def _read_json(self, allow_empty: bool = False,
                   max_bytes: int = 4 * 1024 * 1024) -> Optional[Dict[str, Any]]:
        try:
            length = int(self.headers.get("content-length") or 0)
        except ValueError:
            length = 0
        if length <= 0:
            self._body_consumed = True
            if allow_empty:
                return {}
            self._error("InvalidRequestError", "Body required", 400)
            return None
        if length > max_bytes:
            self._body_consumed = True
            self.close_connection = True
            self._error("InvalidRequestError", "Body too large", 413)
            return None
        raw = self.rfile.read(length)
        self._body_consumed = True
        try:
            payload = json.loads(raw.decode("utf-8"))
        except Exception:
            self._error("InvalidRequestError", "Body is not JSON", 400)
            return None
        if not isinstance(payload, dict):
            self._error("InvalidRequestError", "Body must be an object", 400)
            return None
        return payload

    def _from_peer(self, session_id_value: str) -> Optional[Dict[str, Any]]:
        for peer in self.state.peers:
            try:
                found = peer.get_session(session_id_value)
            except Exception:
                continue
            if found:
                return found
        return None

    def _messages_from_peer(self, session_id_value: str,
                            limit: int) -> Optional[List[Dict[str, Any]]]:
        for peer in self.state.peers:
            try:
                found = peer.get_messages(session_id_value, limit=limit)
            except Exception:
                continue
            if found is not None:
                return found
        return None


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def is_loopback(host: str) -> bool:
    return host in ("127.0.0.1", "localhost", "::1", "")


class _ConnectorHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer that can adopt a systemd-activated listening socket."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address: Tuple[str, int],
                 RequestHandlerClass: Any,
                 inherited_socket: Optional[socket.socket] = None) -> None:
        if inherited_socket is not None:
            super().__init__(server_address, RequestHandlerClass, bind_and_activate=False)
            self.socket = inherited_socket
            self.server_address = inherited_socket.getsockname()
        else:
            super().__init__(server_address, RequestHandlerClass)

    def server_close(self) -> None:
        state = getattr(self, "connector_state", None)
        if state is not None:
            try:
                # Close stdin so each headless `agy` process finishes its
                # current turn cleanly before exiting (same as `--print` EOF).
                state.shutdown_headless(terminate=False)
            except Exception:
                pass
        super().server_close()


def _adopt_systemd_socket() -> Optional[socket.socket]:
    """Adopt fd 3 when launched via systemd socket activation (`LISTEN_FDS`)."""
    listen_pid = os.environ.get("LISTEN_PID", "").strip()
    listen_fds = os.environ.get("LISTEN_FDS", "").strip()
    if not listen_pid or not listen_fds:
        return None
    try:
        if int(listen_pid) != os.getpid() or int(listen_fds) < 1:
            return None
    except ValueError:
        return None
    for key in ("LISTEN_PID", "LISTEN_FDS", "LISTEN_FDNAMES"):
        os.environ.pop(key, None)
    try:
        sock = socket.socket(fileno=3)
        sock.set_inheritable(False)
        return sock
    except OSError:
        return None


def serve(host: str = "127.0.0.1", port: int = DEFAULT_PORT,
          password: Optional[str] = None, conv_dir: Optional[str] = None,
          summaries_db: Optional[str] = None,
          agy_command: Optional[List[str]] = None,
          version: Optional[str] = None,
          peers: Optional[List[Any]] = None,
          state_dir: Optional[str] = None,
          mcp_config_path: Optional[str] = None,
          skill_dirs: Optional[List[str]] = None,
          accounts_path: Optional[str] = None,
          settings_path: Optional[str] = None,
          enable_live_probes: Optional[bool] = None,
          history_db_path: Optional[str] = None,
          brain_dirs: Optional[List[str]] = None) -> ThreadingHTTPServer:
    """Build (but do not start) the connector server."""
    if not password and not is_loopback(host):
        raise ValueError(
            "Refusing to bind a non-loopback address without a password; "
            "the connector exposes your conversation history."
        )

    is_isolated_test = (
        conv_dir is not None and Path(conv_dir).resolve() != DEFAULT_CONV_DIR.resolve()
    )
    resolved_mcp = (
        mcp_config_path
        if mcp_config_path is not None
        else ("" if is_isolated_test else os.path.expanduser("~/.gemini/config/mcp_config.json"))
    )
    resolved_skills = (
        skill_dirs
        if skill_dirs is not None
        else ([] if is_isolated_test else [
            os.path.expanduser("~/.claude/skills"),
            os.path.expanduser("~/.gemini/antigravity-cli/skills"),
        ])
    )
    resolved_accounts = accounts_path if accounts_path is not None else ("" if is_isolated_test else None)
    resolved_settings = settings_path if settings_path is not None else ("" if is_isolated_test else None)
    resolved_probes = enable_live_probes if enable_live_probes is not None else (False if is_isolated_test else None)
    source = AntigravitySource(
        conv_dir=conv_dir,
        summaries_db=summaries_db,
        history_db_path=history_db_path,
        brain_dirs=brain_dirs,
    )
    state = ConnectorState(
        source,
        password=password,
        version=version,
        agy_command=agy_command,
        state_dir=state_dir,
        mcp_config_path=resolved_mcp,
        skill_dirs=resolved_skills,
        accounts_path=resolved_accounts,
        settings_path=resolved_settings,
        enable_live_probes=resolved_probes,
        peers=peers,
    )

    handler = type("BoundConnectorHandler", (ConnectorHandler,), {"state": state})
    inherited = _adopt_systemd_socket()
    server = _ConnectorHTTPServer((host, port), handler, inherited_socket=inherited)
    server.connector_state = state  # type: ignore[attr-defined]
    return server


def _print_pairing(host: str, port: int, password: str,
                   state_dir: Optional[str] = None) -> int:
    """`agy-connector pair` — issue a code and print the links to open.

    The same shape `opencode pair` prints, because the App's scanner and its
    paste field both expect `/auth/connect/<code>`. Links work once.
    """
    from .pairing import PairingStore

    store = PairingStore(directory=state_dir)
    issued = store.issue()
    code = issued["code"]
    minutes = max(1, int(issued["expires_in"] / 60))

    addresses: List[str] = []
    if is_loopback(host):
        addresses.append(f"http://127.0.0.1:{port}")
    else:
        # The LAN address is what the phone can actually reach; the bind
        # address may be 0.0.0.0, which is not routable and would be the first
        # link a user taps.
        if host not in ("0.0.0.0", "::"):
            addresses.append(f"http://{host}:{port}")
        try:
            probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            probe.connect(("192.168.255.255", 1))
            local = probe.getsockname()[0]
            probe.close()
            if local and local != "0.0.0.0":
                addresses.append(f"http://{local}:{port}")
        except OSError:
            pass
        if not addresses:
            addresses.append(f"http://{host}:{port}")

    print("")
    print(f"  Open a link to connect. Links work once and expire in {minutes} minutes.")
    print("")
    for address in addresses:
        print(f"  {address}/auth/connect/{code}")
    print("")
    print(f"  Password (if the App asks instead): {password}")
    print("")
    return 0


def _service_command(action: str, host: str, port: int) -> int:
    """`agy-connector service install|uninstall|status|restart`."""
    from . import service as svc

    if action == "install":
        try:
            info = svc.install(host=host, port=port)
        except FileNotFoundError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
        print(f"mode: {info['mode']}")
        if info.get("unit"):
            print(f"unit: {info['unit']}")
        print(f"started: {'yes' if info.get('started') else 'no'}")
        if info.get("detail"):
            print(f"detail: {info['detail']}")
        print(f"listening: http://{info['host']}:{info['port']}")
        print(f"password: {info['password']}")
        print("")
        print("Connect the App with `agy-connector pair`, or type that password.")
        return 0 if info.get("started") else 1

    if action == "uninstall":
        info = svc.uninstall()
        print(f"stopped: {'yes' if info['stopped'] else 'nothing was running'}")
        for path in info["removed"]:
            print(f"removed: {path}")
        return 0

    if action == "restart":
        info = svc.restart(host=host, port=port)
        print(f"mode: {info['mode']}")
        print(f"ok: {'yes' if info.get('ok', info.get('started')) else 'no'}")
        if info.get("detail"):
            print(f"detail: {info['detail']}")
        return 0 if info.get("ok", info.get("started")) else 1

    info = svc.status()
    print(f"mode: {info['mode']}")
    print(f"running: {'yes' if info['running'] else 'no'}")
    for key in ("unit", "pid", "log", "detail"):
        if info.get(key) not in (None, ""):
            print(f"{key}: {info[key]}")
    return 0 if info["running"] else 1


def main(argv: Optional[List[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        prog="agy-connector",
        description="Serve Antigravity sessions to the OpenCode App (no OpenCode needed).",
    )
    parser.add_argument("--host", default=None,
                        help="bind address (non-loopback requires --password)")
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--password", default=os.environ.get("AGY_CONNECTOR_PASSWORD"),
                        help="shared password; also read from AGY_CONNECTOR_PASSWORD")
    parser.add_argument("--state-dir", default=None,
                        help="where pairing codes, credentials and the password live")
    parser.add_argument("--conv-dir", help="Antigravity conversations directory")
    parser.add_argument("--summaries-db", help="conversation_summaries.db path")
    parser.add_argument("--peer", action="append", default=[],
                        metavar="URL[#NAME]",
                        help="another connector on the LAN, repeatable")
    parser.add_argument("--token", action="append", default=[],
                        metavar="URL=TOKEN",
                        help="password for a peer, repeatable")
    parser.add_argument("--quiet", action="store_true")
    parser.add_argument("--print-password", action="store_true",
                        help="generate a password, print it, and use it")
    parser.add_argument("--probe", action="store_true",
                        help="print readiness and exit (launcher validation)")
    parser.add_argument("--status", action="store_true",
                        help="print what would be served and exit")
    parser.add_argument("command", nargs="?", choices=["serve", "pair", "service"],
                        help="pair: print a pairing link; service: install|status|restart")
    parser.add_argument("action", nargs="?",
                        help="service action: install, uninstall, status, restart")
    args = parser.parse_args(argv)

    stored = resolve_password(state_dir=args.state_dir)
    if stored and not args.password:
        args.password = stored
    stored_host, stored_port = stored_endpoint(args.state_dir)

    host = args.host or stored_host or ("0.0.0.0" if args.password else "127.0.0.1")
    port = args.port or stored_port or DEFAULT_PORT

    if args.probe or args.status:
        source = AntigravitySource(conv_dir=args.conv_dir,
                                   summaries_db=args.summaries_db)
        peers = PeerRegistry.from_environment()
        total = source.count()
        if args.probe:
            print(f"CONNECTOR: conversations={total} peers={len(peers)} "
                  f"transport={'http' if args.password else 'http(local)'} ok=1")
            return 0
        print(f"version: {default_version()}")
        print(f"conversations: {total}")
        print(f"conversations dir: {source.conv_dir}")
        print(f"summaries db: {source.summaries_db}")
        for entry in peers.health():
            name, reachable, version = entry
            print(f"peer {name}: {'reachable' if reachable else 'unreachable'}"
                  + (f" (v{version})" if version else ""))
        return 0

    if args.command == "pair":
        if not args.password:
            print("error: pairing needs a password; start the server with "
                  "--password or install the service", file=sys.stderr)
            return 2
        return _print_pairing(host, port, args.password, args.state_dir)

    if args.command == "service":
        action = args.action or "status"
        if action not in ("install", "uninstall", "status", "restart"):
            print(f"error: unknown service action {action!r}", file=sys.stderr)
            return 2
        return _service_command(action, host, port)

    if args.print_password and not args.password:
        import secrets

        args.password = secrets.token_urlsafe(32)
        print(args.password, flush=True)

    if args.quiet:
        os.environ["AGY_CONNECTOR_QUIET"] = "1"

    peers: List[Any] = []
    if args.peer or args.token:
        tokens: Dict[str, str] = {}
        for entry in args.token:
            url, _, token = entry.partition("=")
            tokens[url.strip().rstrip("/")] = token.strip()
        peers = PeerRegistry.from_specs(args.peer, tokens).peers
    for env_peer in PeerRegistry.from_environment().peers:
        if not any(
            getattr(p, "name", None) == env_peer.name
            or getattr(p, "url", None) == env_peer.url
            for p in peers
        ):
            peers.append(env_peer)

    try:
        server = serve(
            host=host,
            port=port,
            password=args.password,
            conv_dir=args.conv_dir,
            summaries_db=args.summaries_db,
            peers=peers,
            state_dir=args.state_dir,
        )
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    bound_host, bound_port = server.server_address[:2]
    print(f"connector listening on http://{bound_host}:{bound_port}", flush=True)
    print(f"version: {default_version()}", flush=True)
    if args.password:
        print("password: configured (not echoed; use `agy-connector pair`)", flush=True)
    else:
        print("no password (loopback only)", flush=True)

    def _graceful_shutdown(_signum: int, _frame: Any) -> None:
        threading.Thread(target=server.shutdown, daemon=True).start()

    prev_sigterm = signal.getsignal(signal.SIGTERM)
    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGTERM, _graceful_shutdown)

    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    finally:
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGTERM, prev_sigterm)
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
