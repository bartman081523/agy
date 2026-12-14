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

Writes
------
`POST /api/session/<id>/prompt` is the only endpoint that changes state, and it
does so by launching `agy --print` as a *new* conversation — it never writes to
an existing conversation database. Antigravity's own store stays append-only
from agy's side, which is what makes this safe to run next to a live session.
"""
from __future__ import annotations

import base64
import hmac
import json
import os
import queue
import re
import socket
import subprocess
import sys
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, quote, unquote, urlparse

from . import schema
from .lan import PeerRegistry
from .pairing import (
    CredentialStore,
    PairingStore,
    SESSION_TTL_SECONDS,
    issue_session,
    resolve_password,
    stored_endpoint,
    verify_session,
)
from .sources import AntigravitySource, ConversationMeta

DEFAULT_PORT = 47800

# Event names the App subscribes to; a subscription filter arrives as
# ?types=server.connected&types=session.* in the query string.
EVENT_CONNECTED = "server.connected"

# The App reads this cookie name from the pairing redirect. It is the one
# opencode derives from the host, kept fixed here because the connector
# serves one address per process.
SESSION_COOKIE = "opencode_session"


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

    OpenCode derives a project id from the repository root; the connector has no
    git metadata to read and no reason to invent one, so the path is hashed.
    Stable across restarts, which is what the App keys its project state on.
    """
    import hashlib

    digest = hashlib.sha1(directory.encode("utf-8")).hexdigest()
    return digest[:16]


class ConnectorState:
    """Everything a request handler needs, built once."""

    def __init__(self, source: AntigravitySource, password: Optional[str] = None,
                 version: Optional[str] = None, tmp_dir: Optional[str] = None,
                 agy_command: Optional[List[str]] = None,
                 hostname: Optional[str] = None,
                 state_dir: Optional[str] = None) -> None:
        self.source = source
        self.password = password
        self.version = version or default_version()
        self.tmp_dir = tmp_dir or "/tmp"
        self.agy_command = agy_command or ["agy"]
        self.hostname = hostname or socket.gethostname()
        self.events = EventBus()
        self.peers: List[Any] = []
        self.pairing = PairingStore(directory=state_dir)
        self.credentials = CredentialStore(directory=state_dir)
        self._sessions: Dict[str, Dict[str, Any]] = {}
        self._lock = threading.Lock()
        # Conversations the App is currently looking at, with the fingerprint
        # each one had when it was last read. A revert happens in `agy-full`,
        # i.e. in another process, so nothing in this server observes it: the
        # App would keep showing the old path until it was reopened.
        self._watched: Dict[str, Tuple[int, int, str]] = {}
        self._watcher: Optional[threading.Thread] = None
        self._watch_interval = 2.0

    # -- change watcher ---------------------------------------------------
    def watch(self, conversation: str) -> None:
        """Start watching a conversation for rewrites (a revert in `agy-full`)."""
        with self._lock:
            if conversation in self._watched:
                return
            signature = self.source.signature(conversation)
            if signature is None:
                return
            self._watched[conversation] = signature
        self.start_watcher()

    def watch_quietly(self, conversation: str) -> None:
        """Record a conversation without starting the loop (tests)."""
        with self._lock:
            signature = self.source.signature(conversation)
            if signature is not None:
                self._watched[conversation] = signature

    def start_watcher(self) -> None:
        with self._lock:
            if self._watcher is not None and self._watcher.is_alive():
                return
            thread = threading.Thread(target=self._watch_loop, daemon=True,
                                      name="ConnectorWatch")
            self._watcher = thread
        thread.start()

    def _watch_loop(self) -> None:
        """Publish `session.updated` when a watched conversation is rewritten.

        Polling rather than inotify: the store is a SQLite file that `agy`
        writes in WAL mode, so a filesystem event fires on the journal rather
        than on the content and says nothing about whether the *transcript*
        changed. A cheap `COUNT(*), MAX(idx)` plus a digest of the newest
        payloads answers that exactly.
        """
        while True:
            time.sleep(self._watch_interval)
            with self._lock:
                watched = list(self._watched.items())
            for conversation, previous in watched:
                current = self.source.signature(conversation)
                if current is None or current == previous:
                    continue
                with self._lock:
                    # Re-read under the lock: a concurrent read may have
                    # refreshed it, and then there is nothing to announce.
                    if self._watched.get(conversation) != previous:
                        continue
                    self._watched[conversation] = current
                session_id_value = schema.session_id(conversation)
                self.events.publish("session.updated", {
                    "session": self._snapshot(session_id_value, conversation),
                })

    # -- sessions ---------------------------------------------------------
    def session_ids(self) -> List[str]:
        return list(self._sessions)

    def register_session(self, info: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            self._sessions[info["id"]] = info
        return info

    def lookup_session(self, session_id_value: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            return self._sessions.get(session_id_value)

    def session_from_meta(self, meta: ConversationMeta) -> Dict[str, Any]:
        directory = _first_directory(meta.workspace) or os.path.expanduser("~")
        created = meta.last_modified_ms or schema.now_ms()
        return schema.session_info(
            session_id_value=schema.session_id(meta.conversation_id),
            directory=directory,
            created=created,
            updated=meta.last_modified_ms or created,
            title=meta.display_title,
            project_id=meta.project_id or "antigravity",
            parent_id=(schema.session_id(meta.parent_id) if meta.parent_id else None),
        )

    def _snapshot(self, session_id_value: str, conversation: str) -> Dict[str, Any]:
        """The session as it is now — used when announcing a change."""
        meta = self.source.meta(conversation)
        if meta is not None:
            return self.session_from_meta(meta)
        local = self.lookup_session(session_id_value)
        if local is not None:
            return local
        return schema.session_info(
            session_id_value=session_id_value,
            directory=os.path.expanduser("~"),
            created=schema.now_ms(),
            updated=schema.now_ms(),
        )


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
            self.send_header("Access-Control-Allow-Headers", "authorization,content-type")
            self.send_header("Access-Control-Allow-Methods", "GET,POST,PATCH,DELETE,OPTIONS")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "authorization,content-type")
        self.send_header("Access-Control-Allow-Methods", "GET,POST,PATCH,DELETE,OPTIONS")
        self.end_headers()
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

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")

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

        if path in ("/api/info", "/api/server/info") and method == "GET":
            return self._handle_info()
        if path == "/api/project" and method == "GET":
            return self._handle_projects(query)
        if path.startswith("/api/project/") and method == "PATCH":
            return self._handle_project_update(path[len("/api/project/"):])
        if path == "/api/location" and method == "GET":
            return self._handle_location(query)
        if path == "/api/location/reload" and method == "POST":
            return self._handle_location_reload(query)
        if path == "/api/agent" and method == "GET":
            return self._handle_agents(query)
        if path == "/api/config" and method == "GET":
            return self._handle_config()
        if path == "/api/config/shell" and method == "GET":
            return self._handle_shells()
        if path == "/api/form" and method == "GET":
            return self._handle_forms(query)
        if path == "/api/model" and method == "GET":
            return self._handle_models(query)
        if path == "/api/model/default" and method == "GET":
            return self._handle_default_model(query)
        if path == "/api/command" and method == "GET":
            return self._handle_commands(query)
        if path == "/api/shell" and method == "GET":
            return self._handle_shell_list(query)
        if path == "/api/experimental/job" and method == "GET":
            return self._handle_jobs(query)
        if path.startswith("/api/rpc/") and method == "POST":
            return self._handle_rpc(path[len("/api/rpc/"):])
        if path.startswith("/api/fs/read/") and method == "GET":
            return self._handle_fs_read(path[len("/api/fs/read/"):], query)
        if path == "/api/fs/list" and method == "GET":
            return self._handle_fs_list(query)
        if path == "/api/fs/find" and method == "GET":
            return self._handle_fs_find(query)
        if path == "/api/mcp" and method == "GET":
            return self._handle_mcp(query)
        if path == "/api/vcs" and method == "GET":
            return self._handle_vcs_info(query)
        if path == "/api/vcs/status" and method == "GET":
            return self._handle_vcs_status(query)
        if path == "/api/vcs/branch" and method == "GET":
            return self._handle_vcs_branch(query)
        if path == "/api/vcs/diff" and method == "GET":
            return self._handle_vcs_diff(query)
        if path == "/api/credential":
            if method == "GET":
                return self._handle_credential_list()
            if method == "POST":
                return self._handle_credential_create()
        if path.startswith("/api/credential/"):
            return self._handle_credential_item(method, path[len("/api/credential/"):])
        if path == "/api/permission/request" and method == "GET":
            return self._handle_permission_requests(query)
        if path == "/api/session/active" and method == "GET":
            return self._handle_active()
        if path == "/api/session":
            if method == "GET":
                return self._handle_session_list(query)
            if method == "POST":
                return self._handle_session_create()
        if path == "/api/event" and method == "GET":
            return self._handle_events(query)
        if path == "/api/pair" and method == "POST":
            return self._handle_pair()

        match = re.match(
            r"^/api/session/([^/]+)(?:/(message|prompt|inbox|interrupt|background"
            r"|diff|permission|view|revert/stage|revert/commit|revert|model"
            r"|move)(?:/([^/]+))?)?$",
            path,
        )
        if match:
            session_id_value = unquote(match.group(1))
            tail = match.group(2)
            extra = unquote(match.group(3)) if match.group(3) else None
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
            if tail == "inbox" and method == "GET":
                return self._handle_inbox_list(session_id_value)
            if tail == "inbox" and method == "DELETE":
                return self._handle_noop(204)
            if tail == "interrupt" and method == "POST":
                return self._handle_interrupt(session_id_value)
            if tail == "background" and method == "POST":
                return self._handle_noop(204)
            if tail == "diff" and method == "GET":
                return self._handle_session_diff(session_id_value)
            if tail == "permission" and method == "GET":
                return self._handle_session_permissions(session_id_value)
            if tail == "view" and method == "POST":
                return self._handle_noop(204)
            if tail == "revert/stage" and method == "POST":
                return self._handle_revert_stage(session_id_value)
            if tail == "revert/commit" and method == "POST":
                return self._handle_noop(204)
            if tail == "revert" and method == "DELETE":
                return self._handle_noop(204)
            if tail == "model" and method == "POST":
                return self._handle_noop(204)
            if tail == "move" and method == "POST":
                return self._handle_noop(204)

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

    def _handle_projects(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/project` — the App's project switcher.

        Called on every connect. One project per workspace that has sessions,
        because that is what a project *is* here: a directory Antigravity
        worked in. A 404 left the switcher empty while sessions loaded.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        projects: Dict[str, Dict[str, Any]] = {}
        for meta in self.state.source.list_conversations(limit=500):
            directory = _first_directory(meta.workspace)
            if not directory:
                continue
            project_id = meta.project_id or _project_id_for(directory)
            if project_id in projects:
                continue
            projects[project_id] = schema.project_info(
                project_id=project_id,
                canonical=directory,
                created=meta.last_modified_ms,
                updated=meta.last_modified_ms,
                name=os.path.basename(directory.rstrip("/")) or None,
            )
        self._json(list(projects.values()))

    def _handle_location(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/location` — which directory the App is talking to."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = (query.get("directory") or [None])[0]
        if not directory:
            newest = self.state.source.list_conversations(limit=1)
            directory = (_first_directory(newest[0].workspace) if newest else "") \
                or os.path.expanduser("~")
        self._json(schema.location_info(directory, _project_id_for(directory)))

    def _handle_agents(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/agent` — wrapped as `{location, data}` per Location.response."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = (query.get("directory") or [None])[0] or os.path.expanduser("~")
        self._json({
            "location": {"directory": directory},
            "data": [schema.agent_info()],
        })

    def _handle_config(self) -> None:
        """`GET /api/config` — an empty document list is a valid answer.

        The App merges these to learn settings; with none, its defaults apply,
        which is correct: the connector has no OpenCode config to report.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._json([])

    def _handle_active(self) -> None:
        """`GET /api/session/active` — sessions whose agent is running.

        Empty is the honest answer: the connector hosts no live agent loop.
        Returning 400 made the App treat the whole server as broken.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._json(schema.active_sessions([]))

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
        """`PATCH /api/session/<id>` — title/archived are not persisted here.

        Antigravity's own database is append-only from this side, so accepting
        the change and reporting nothing is the honest answer; a 404 would
        make the App drop the session from its list.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if schema.conversation_id(session_id_value) is None \
                and self.state.lookup_session(session_id_value) is None:
            return self._error("InvalidRequestError", "Malformed session id", 400)
        body = self._read_json(allow_empty=True) or {}
        local = self.state.lookup_session(session_id_value)
        if local is not None:
            if isinstance(body.get("title"), str) and body["title"].strip():
                local["title"] = body["title"].strip()
                local["time"]["updated"] = schema.now_ms()
                self.state.events.publish("session.updated", {"session": local})
        self._json({}, 204)

    def _handle_session_remove(self, session_id_value: str) -> None:
        """`DELETE /api/session/<id>` — only locally created sessions go."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        with self.state._lock:
            existed = self.state._sessions.pop(session_id_value, None) is not None
        if existed:
            self.state.events.publish("session.deleted", {"sessionID": session_id_value})
            return self._json({}, 204)
        if schema.conversation_id(session_id_value) is not None:
            return self._error("ForbiddenError",
                               "Antigravity conversations are read-only here", 403)
        self._error("SessionNotFoundError", "Session not found", 404)

    def _handle_message_get(self, session_id_value: str, message_id: str) -> None:
        """`GET /api/session/<id>/message/<msgID>` — one message by ID."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        conversation = schema.conversation_id(session_id_value)
        if conversation is None or not self.state.source.exists(conversation):
            return self._error("SessionNotFoundError", "Session not found", 404)
        for message in self._conversation_messages(conversation):
            if message["id"] == message_id:
                return self._json({"data": message})
        self._error("MessageNotFoundError", "Message not found", 404)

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
        turns = self.state.source.turns(conversation)
        messages: List[Dict[str, Any]] = []
        for turn in turns:
            # `turns()` always supplies `time_ms`; when the metadata carried no
            # readable timestamp it falls back to the step index. Never use
            # `now_ms()` here: the ID is derived from this value, so a
            # per-request time gives the same turn a different ID on every call
            # and `GET /message/<id>` stops finding it.
            created = turn.get("time_ms")
            if created is None:
                created = turn["idx"]
            if turn["role"] == "user":
                messages.append(schema.user_message(
                    schema.message_id(conversation, turn["idx"], "u", created),
                    created,
                    turn["text"],
                ))
            else:
                messages.append(schema.assistant_message(
                    schema.message_id(conversation, turn["idx"], "a", created),
                    created,
                    [schema.text_part(turn["text"])],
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
        return messages

    def _handle_inbox_list(self, session_id_value: str) -> None:
        """`GET /api/session/<id>/inbox` — nothing is queued for delivery.

        True by construction: a prompt runs as its own agy process, so there is
        no queue between the App and an agent.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if schema.conversation_id(session_id_value) is None \
                and self.state.lookup_session(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        self._json({"data": []})

    def _handle_interrupt(self, session_id_value: str) -> None:
        """`POST /api/session/<id>/interrupt` — `{interrupted: false}`.

        The schema requires the field, and `false` is the truth: no execution
        is owned by this process.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        if schema.conversation_id(session_id_value) is None \
                and self.state.lookup_session(session_id_value) is None:
            return self._error("SessionNotFoundError", "Session not found", 404)
        self._json({"interrupted": False})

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
        """`GET /api/session/<id>/permission` — no pending requests."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._json({"data": []})

    def _handle_revert_stage(self, session_id_value: str) -> None:
        """`POST /api/session/<id>/revert/stage` — no revert boundary.

        The response must carry `data.messageID`, so the requested one is
        echoed back with no files attached. Staging is a no-op because nothing
        was ever snapshotted.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json(allow_empty=True) or {}
        message_id = body.get("messageID") or schema.message_id(
            schema.conversation_id(session_id_value) or "0" * 32, 0, "u")
        self._json({"data": schema.revert_info(message_id)})

    def _handle_permission_requests(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/permission/request` — wrapped as `{location, data}`."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = (query.get("directory") or [None])[0] or os.path.expanduser("~")
        self._json({"location": {"directory": directory}, "data": []})

    def _handle_shells(self) -> None:
        """`GET /api/config/shell` — the shells the connector can offer.

        Empty is honest: prompts run through `agy`, not through a terminal the
        App drives. A wrong option shape would break its settings screen.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._json([])

    def _handle_mcp(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/mcp` — `{location, data}` of MCP servers.

        The connector's own peer tools are exposed over MCP to *agents*, not to
        the App, so the App sees none. Empty is the correct answer.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = (query.get("directory") or [None])[0] or os.path.expanduser("~")
        self._json({"location": {"directory": directory}, "data": []})

    # -- location-scoped lists the App polls -------------------------------
    def _handle_forms(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/form` — `{location, data}` of pending forms.

        The App polls this every two seconds. A 404 there was one of the two
        loudest errors in the journal, and no form can be pending here: forms
        are raised by an agent loop this process does not run.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = (query.get("directory") or [None])[0] or os.path.expanduser("~")
        self._json({"location": {"directory": directory}, "data": []})

    def _handle_models(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/model` — the model the App may pick for a prompt.

        One entry, named after the provider: `agy` decides the real model from
        its own settings, so offering a list here would be a lie.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = (query.get("directory") or [None])[0] or os.path.expanduser("~")
        self._json({
            "location": {"directory": directory},
            "data": [schema.model_info()],
        })

    def _handle_default_model(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/model/default` — the same single model."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = (query.get("directory") or [None])[0] or os.path.expanduser("~")
        self._json({
            "location": {"directory": directory},
            "data": schema.model_info(),
        })

    def _handle_commands(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/command` — slash commands the App offers.

        Empty: the connector has no command registry, and inventing names would
        make the App send prompts that never resolve.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = (query.get("directory") or [None])[0] or os.path.expanduser("~")
        self._json({"location": {"directory": directory}, "data": []})

    def _handle_shell_list(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/shell` — running shell commands. There are none."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = (query.get("directory") or [None])[0] or os.path.expanduser("~")
        self._json({"location": {"directory": directory}, "data": []})

    def _handle_jobs(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/experimental/job` — background jobs. There are none.

        The App asks for running jobs per session when a session looks busy.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        directory = (query.get("directory") or [None])[0] or os.path.expanduser("~")
        self._json({"location": {"directory": directory}, "data": []})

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
        directory = (query.get("directory") or [None])[0]
        if directory:
            return os.path.abspath(directory)
        newest = self.state.source.list_conversations(limit=1)
        return os.path.abspath(
            (_first_directory(newest[0].workspace) if newest else "")
            or os.path.expanduser("~"))

    def _fs_resolve(self, root: str, relative: str) -> Optional[str]:
        """Resolve a path and refuse anything outside the location.

        The App sends paths relative to the location, sometimes absolute ones
        inside it. Escaping the root would turn a read into an exfiltration
        primitive, so `..` past the root is a 404, not a read.
        """
        candidate = relative if os.path.isabs(relative) else os.path.join(root, relative)
        resolved = os.path.realpath(candidate)
        root_real = os.path.realpath(root)
        if resolved != root_real and not resolved.startswith(root_real + os.sep):
            return None
        return resolved

    def _handle_fs_read(self, relative: str, query: Dict[str, List[str]]) -> None:
        """`GET /api/fs/read/<path>` — one file, as bytes."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        root = self._fs_root(query)
        target = self._fs_resolve(root, unquote(relative))
        if target is None or not os.path.isfile(target):
            return self._error("FileNotFoundError", "File not found", 404)
        try:
            with open(target, "rb") as handle:
                body = handle.read(8 * 1024 * 1024)
        except OSError as exc:
            return self._error("FileNotFoundError", f"{type(exc).__name__}: {exc}", 404)
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _handle_fs_list(self, query: Dict[str, List[str]]) -> None:
        """`GET /api/fs/list` — direct children, relative to the location."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        root = self._fs_root(query)
        relative = (query.get("path") or [""])[0]
        target = self._fs_resolve(root, relative) if relative else root
        if target is None or not os.path.isdir(target):
            return self._error("FileNotFoundError", "Directory not found", 404)
        entries: List[Dict[str, Any]] = []
        try:
            for name in sorted(os.listdir(target)):
                full = os.path.join(target, name)
                shown = os.path.relpath(full, root)
                entries.append(schema.file_entry(
                    shown, "directory" if os.path.isdir(full) else "file"))
        except OSError as exc:
            return self._error("FileNotFoundError", f"{type(exc).__name__}: {exc}", 404)
        self._json({"location": {"directory": root}, "data": entries})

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
        self._json({"location": {"directory": root},
                    "data": (exact + partial)[:limit]})

    def _handle_location_reload(self, query: Dict[str, List[str]]) -> None:
        """`POST /api/location/reload` — nothing is cached to invalidate."""
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        self._json({}, 204)

    def _handle_project_update(self, project_id: str) -> None:
        """`PATCH /api/project/<id>` — echoes the project it knows.

        Names live in Antigravity's own store; renaming is accepted and has no
        effect here rather than failing the App's settings screen.
        """
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json(allow_empty=True) or {}
        for meta in self.state.source.list_conversations(limit=500):
            directory = _first_directory(meta.workspace)
            if not directory:
                continue
            candidate = meta.project_id or _project_id_for(directory)
            if candidate != project_id:
                continue
            return self._json(schema.project_info(
                project_id=candidate,
                canonical=directory,
                created=meta.last_modified_ms,
                updated=meta.last_modified_ms,
                name=body.get("name") or os.path.basename(directory.rstrip("/")),
            ))
        self._error("ProjectNotFoundError", "Project not found", 404)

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
        directory = (query.get("directory") or [None])[0]
        if directory:
            return directory
        newest = self.state.source.list_conversations(limit=1)
        return (_first_directory(newest[0].workspace) if newest else "") \
            or os.path.expanduser("~")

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

    def _handle_session_list(self, query: Dict[str, List[str]]) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        try:
            limit = int((query.get("limit") or ["50"])[0])
        except ValueError:
            return self._error("InvalidRequestError", "limit must be a number", 400)
        search = (query.get("search") or [None])[0]
        workspace = (query.get("directory") or [None])[0]

        # The App sends `parentID=null&archived=false&order=desc`. `parentID=null`
        # means top-level sessions only; subagent conversations carry a parent
        # and must not appear in the main list.
        parent_raw = (query.get("parentID") or [None])[0]
        top_level_only = parent_raw in ("null", "", None)

        items: List[Dict[str, Any]] = []
        for meta in self.state.source.list_conversations(
                limit=limit * 3 if top_level_only else limit,
                search=search, workspace=workspace):
            if top_level_only and meta.parent_id:
                continue
            items.append(self.state.session_from_meta(meta))
            if len(items) >= limit:
                break

        # Locally created sessions (from prompts) are newest-first on top.
        with self.state._lock:
            created = list(self.state._sessions.values())
        known = {item["id"] for item in items}
        items = [s for s in created if s["id"] not in known] + items

        # LAN peers contribute their sessions, namespaced so they stay routable.
        for peer in self.state.peers:
            try:
                items.extend(peer.list_sessions(limit=limit))
            except Exception:
                continue

        self._json(schema.sessions_response(items[:limit]))

    def _handle_session_get(self, session_id_value: str) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)

        local = self.state.lookup_session(session_id_value)
        if local:
            return self._json({"data": local})

        conversation = schema.conversation_id(session_id_value)
        if conversation is None:
            peer_item = self._from_peer(session_id_value)
            if peer_item is not None:
                return self._json({"data": peer_item})
            return self._error("InvalidRequestError", "Malformed session id", 400)

        meta = self.state.source.meta(conversation)
        if meta is None:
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

        conversation = schema.conversation_id(session_id_value)
        if conversation is None:
            peer_messages = self._messages_from_peer(session_id_value, limit)
            if peer_messages is not None:
                return self._json(schema.messages_response(peer_messages))
            return self._error("InvalidRequestError", "Malformed session id", 400)

        if not self.state.source.exists(conversation):
            return self._error("SessionNotFoundError", "Session not found", 404)

        # The App reading a conversation is what makes it worth watching for a
        # revert elsewhere. Without this the watcher would poll every
        # conversation on the machine.
        self.state.watch(conversation)

        raw_cursor = (query.get("cursor") or [None])[0]
        raw_order = (query.get("order") or [None])[0]

        # A cursor carries the order it was issued with, so combining the two
        # would let them disagree. The reference server rejects the pair.
        if raw_cursor and raw_order:
            return self._error("InvalidCursorError",
                               "Cursor cannot be combined with order", 400)

        decoded = None
        if raw_cursor:
            decoded = schema.decode_cursor(raw_cursor)
            if decoded is None:
                return self._error("InvalidCursorError", "Invalid cursor", 400)

        # `desc` is the default: the App opens a conversation with
        # `?order=desc&limit=30` and expects the *newest* messages. Assuming
        # `asc` answered with the first prompt of the previous day, so the turn
        # the user had just written was never in the response.
        order = decoded["order"] if decoded else (raw_order or "desc")
        if order not in ("asc", "desc"):
            return self._error("InvalidRequestError", "order must be asc or desc", 400)
        direction = decoded["direction"] if decoded else "next"

        messages: List[Dict[str, Any]] = self._conversation_messages(conversation)

        # `direction=previous` walks towards the newer end, i.e. against the
        # requested order; the page is flipped back before it is returned so it
        # always reads in the order the request asked for.
        effective = order
        if direction == "previous":
            effective = "desc" if order == "asc" else "asc"

        if decoded is not None:
            anchor: Optional[int] = None
            for position, message in enumerate(messages):
                if message["id"] == decoded["id"]:
                    anchor = position
                    break
            if anchor is None:
                # An anchor this conversation no longer has — after a revert it
                # can be exactly that. An empty page, not an error.
                return self._json(schema.messages_response([]))
            messages = (messages[anchor + 1:] if effective == "asc"
                        else messages[:anchor])

        if effective == "desc":
            messages = messages[::-1]
        messages = messages[:limit]
        if direction == "previous":
            messages = messages[::-1]

        first = messages[0] if messages else None
        last = messages[-1] if messages else None
        self._json(schema.messages_response(
            messages,
            previous=(schema.encode_cursor(first["id"], order, "previous")
                      if first else None),
            nxt=(schema.encode_cursor(last["id"], order, "next")
                 if last else None),
        ))

    def _handle_session_create(self) -> None:
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        body = self._read_json()
        if body is None:
            return
        title = (body.get("title") or "").strip()
        new_id = schema.session_id(str(__import__("uuid").uuid4()))
        info = schema.session_info(
            session_id_value=new_id,
            directory=os.path.expanduser("~"),
            created=schema.now_ms(),
            updated=schema.now_ms(),
            title=title or "Neue Antigravity-Session",
        )
        self.state.register_session(info)
        self.state.events.publish("session.created", {"session": info})
        self._json({"data": info})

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
        body = self._read_json()
        if body is None:
            return
        text = (body.get("text") or "").strip()
        if not text:
            return self._error("InvalidRequestError", "text is required", 400)

        conversation = schema.conversation_id(session_id_value)
        if conversation is None:
            return self._error("InvalidRequestError", "Malformed session id", 400)

        local = self.state.lookup_session(session_id_value)
        if local is None and not self.state.source.exists(conversation):
            return self._error("SessionNotFoundError", "Session not found", 404)

        msg_id = schema.message_id(conversation, int(time.time() * 1000) % 1_000_000, "p",
                                   schema.now_ms())
        queued = schema.inbox_user(msg_id, session_id_value, schema.now_ms(), text)

        # `resume: false` means "queue it, do not run" — honoured by not
        # starting the worker, so the item really does wait.
        resume = body.get("resume", True) is not False
        self._json({"data": queued})
        if not resume:
            return

        worker = threading.Thread(
            target=self._run_prompt,
            args=(session_id_value, conversation, text, msg_id),
            daemon=True,
            name="ConnectorPrompt",
        )
        worker.start()

    def _run_prompt(self, session_id_value: str, conversation: str,
                    text: str, msg_id: str) -> None:
        """Continue the conversation with `agy --conversation <id> --print`.

        Two things this must get right:

        * the turn is appended to the existing conversation, so it shows up in
          Antigravity itself and not only in the App;
        * `agy` exits 0 even when the turn failed (a quota error prints
          `status: ERROR` and still returns 0), so the *output* decides success,
          never the exit code.
        """
        self.state.events.publish("session.message", {
            "sessionID": session_id_value,
            "message": schema.user_message(msg_id, schema.now_ms(), text),
        })

        command = list(self.state.agy_command) + [
            "--conversation", conversation,
            "--print", text,
            "--output-format", "stream-json",
        ]
        collected: List[str] = []
        error: Optional[str] = None
        try:
            proc = subprocess.Popen(
                command,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1,
            )
            assert proc.stdout is not None
            for line in proc.stdout:
                line = line.strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    collected.append(line)
                    continue

                # A finished turn arrives as `{"event":"result","result":{...}}`.
                # `status` is ERROR even when the exit code is 0, and the error
                # text is the only signal a quota wall produces.
                result = event.get("result") if isinstance(event.get("result"), dict) else None
                if result is not None:
                    status = result.get("status")
                    if status == "ERROR":
                        error = (result.get("error") or "agy reported an error")[:2000]
                    else:
                        response = (result.get("response") or "").strip()
                        if response and not collected:
                            collected.append(response)
                    continue

                kind = event.get("event")
                if kind == "init":
                    continue
                payload = event.get("step_update") or {}
                if payload.get("step_type") == "agent_text":
                    chunk = payload.get("text") or payload.get("delta") or ""
                    if chunk:
                        collected.append(chunk)
                        self.state.events.publish("session.message.part", {
                            "sessionID": session_id_value,
                            "messageID": msg_id,
                            "part": schema.text_part(chunk),
                        })

            stderr = proc.stderr.read() if proc.stderr else ""
            proc.wait(timeout=1)
            for pipe in (proc.stdout, proc.stderr):
                if pipe is not None:
                    pipe.close()
            if proc.returncode not in (0, None) and not error:
                error = (stderr or "").strip()[:2000] or f"exit {proc.returncode}"
            elif not error and "AGY_ERROR" in (stderr or ""):
                # The quota path writes the reason to stderr and still exits 0.
                error = stderr.strip()[:2000]
        except FileNotFoundError:
            error = "agy not found in PATH"
        except Exception as exc:  # pragma: no cover - defensive
            error = f"{type(exc).__name__}: {exc}"

        reply = "".join(collected).strip()
        # The App only sees `session.error`; the journal is the only place where
        # an operator can see *why* a prompt produced nothing. Quota walls are
        # otherwise invisible: the service looks healthy and the App is silent.
        if os.environ.get("AGY_CONNECTOR_QUIET", "0") != "1":
            outcome = "error" if error else ("reply" if reply else "empty")
            detail = (error or "")[:160].replace("\n", " ")
            sys.stderr.write(
                f"[connector] prompt {session_id_value} {outcome}"
                + (f": {detail}" if detail else "") + "\n"
            )
        if error:
            self.state.events.publish("session.error", {
                "sessionID": session_id_value,
                "message": error,
            })
        elif reply:
            self.state.events.publish("session.message", {
                "sessionID": session_id_value,
                "message": schema.assistant_message(
                    schema.message_id(conversation,
                                      int(time.time() * 1000) % 1_000_000, "r",
                                      schema.now_ms()),
                    schema.now_ms(), [schema.text_part(reply)]),
            })

        # The conversation grew, so the App must refetch the session and its
        # messages instead of showing a stale list.
        self.state.events.publish("session.updated", {
            "session": self._session_snapshot(session_id_value, conversation),
        })
        self.state.events.publish("session.idle", {
            "sessionID": session_id_value,
            "outcome": "failed" if error else "succeeded",
        })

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
            # The App expects this first, unconditionally.
            self.wfile.write(schema.sse_frame(EVENT_CONNECTED, {}).encode("utf-8"))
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
    def _read_json(self, allow_empty: bool = False) -> Optional[Dict[str, Any]]:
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
        if length > 4 * 1024 * 1024:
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


def serve(host: str = "127.0.0.1", port: int = DEFAULT_PORT,
          password: Optional[str] = None, conv_dir: Optional[str] = None,
          summaries_db: Optional[str] = None,
          agy_command: Optional[List[str]] = None,
          version: Optional[str] = None,
          peers: Optional[List[Any]] = None,
          state_dir: Optional[str] = None) -> ThreadingHTTPServer:
    """Build (but do not start) the connector server."""
    if not password and not is_loopback(host):
        raise ValueError(
            "Refusing to bind a non-loopback address without a password; "
            "the connector exposes your conversation history."
        )

    source = AntigravitySource(conv_dir=conv_dir, summaries_db=summaries_db)
    state = ConnectorState(source, password=password, version=version,
                          agy_command=agy_command, state_dir=state_dir)
    if peers:
        state.peers = peers

    handler = type("BoundConnectorHandler", (ConnectorHandler,), {"state": state})
    server = ThreadingHTTPServer((host, port), handler)
    server.daemon_threads = True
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
    if args.peer:
        tokens: Dict[str, str] = {}
        for entry in args.token:
            url, _, token = entry.partition("=")
            tokens[url.strip().rstrip("/")] = token.strip()
        peers = PeerRegistry.from_specs(args.peer, tokens).peers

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

    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
