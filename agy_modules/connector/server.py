"""The OpenCode App wire contract, served from Antigravity.

Standard library only: `http.server` for HTTP, `ThreadingHTTPServer` so a
long-lived SSE subscriber cannot block a request. No Node, no Bun, no OpenCode.

Endpoints (see `__init__` for the verified contract):

    GET  /api/info
    GET  /api/session
    POST /api/session
    GET  /api/session/<id>
    GET  /api/session/<id>/message
    POST /api/session/<id>/prompt
    GET  /api/event

Auth
----
HTTP Basic with any username and the configured password, a bearer session
token, or a pairing code — the same three the App already sends. With no
password configured the server is open, which is only safe on loopback; the
CLI refuses to bind a non-loopback address without one.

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
from urllib.parse import parse_qs, unquote, urlparse

from . import schema
from .lan import PeerRegistry
from .sources import AntigravitySource, ConversationMeta

DEFAULT_PORT = 47800
DEFAULT_VERSION = "1.6.0"

# Event names the App subscribes to; a subscription filter arrives as
# ?types=server.connected&types=session.* in the query string.
EVENT_CONNECTED = "server.connected"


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
                 version: str = DEFAULT_VERSION, tmp_dir: Optional[str] = None,
                 agy_command: Optional[List[str]] = None,
                 hostname: Optional[str] = None) -> None:
        self.source = source
        self.password = password
        self.version = version
        self.tmp_dir = tmp_dir or "/tmp"
        self.agy_command = agy_command or ["agy"]
        self.hostname = hostname or socket.gethostname()
        self.events = EventBus()
        self.peers: List[Any] = []
        self._sessions: Dict[str, Dict[str, Any]] = {}
        self._lock = threading.Lock()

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


# ---------------------------------------------------------------------------
# Handler
# ---------------------------------------------------------------------------

class ConnectorHandler(BaseHTTPRequestHandler):
    server_version = "AntigravityConnector"
    protocol_version = "HTTP/1.1"

    state: ConnectorState  # set on the class by `serve`

    # -- plumbing ---------------------------------------------------------
    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: D102
        if os.environ.get("AGY_CONNECTOR_QUIET", "0") == "1":
            return
        sys.stderr.write(f"[connector] {self.address_string()} {fmt % args}\n")

    def _json(self, payload: Any, status: int = 200) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "authorization,content-type")
        self.send_header("Access-Control-Allow-Methods", "GET,POST,DELETE,OPTIONS")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _error(self, tag: str, message: str, status: int) -> None:
        self._json(schema.error(tag, message), status)

    def _authorized(self) -> bool:
        password = self.state.password
        if not password:
            return True
        header = self.headers.get("authorization", "")
        if not header:
            # Browsers pass a session token as a cookie after pairing.
            cookie = self.headers.get("cookie", "")
            for part in cookie.split(";"):
                name, _, value = part.strip().partition("=")
                if name in ("opencode_session", "agy_session") and value:
                    if hmac.compare_digest(value.strip(), password):
                        return True
            return False
        if header.lower().startswith("basic "):
            try:
                decoded = base64.b64decode(header.split(" ", 1)[1]).decode("utf-8")
            except Exception:
                return False
            _, _, supplied = decoded.partition(":")
            return hmac.compare_digest(supplied, password)
        if header.lower().startswith("bearer "):
            return hmac.compare_digest(header.split(" ", 1)[1].strip(), password)
        return False

    def do_OPTIONS(self) -> None:  # noqa: N802
        self._json({}, 204)

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")

    def do_DELETE(self) -> None:  # noqa: N802
        self._dispatch("DELETE")

    # -- routing ----------------------------------------------------------
    def _dispatch(self, method: str) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)

        if path in ("/api/info", "/api/server/info") and method == "GET":
            return self._handle_info()
        if path == "/api/project" and method == "GET":
            return self._handle_projects(query)
        if path == "/api/location" and method == "GET":
            return self._handle_location(query)
        if path == "/api/agent" and method == "GET":
            return self._handle_agents(query)
        if path == "/api/config" and method == "GET":
            return self._handle_config()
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

        match = re.match(r"^/api/session/([^/]+)(?:/(message|prompt))?$", path)
        if match:
            session_id_value = unquote(match.group(1))
            tail = match.group(2)
            if tail is None and method == "GET":
                return self._handle_session_get(session_id_value)
            if tail == "message" and method == "GET":
                return self._handle_messages(session_id_value, query)
            if tail == "prompt" and method == "POST":
                return self._handle_prompt(session_id_value)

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
        if not self._authorized():
            return self._error("UnauthorizedError", "Authentication required", 401)
        # The App exchanges a pairing code for a token; with a single shared
        # password the token is the password itself, so pairing is idempotent.
        self._json({"code": self.state.password or "", "expires_in": 300})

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
            limit = int((query.get("limit") or ["200"])[0])
        except ValueError:
            return self._error("InvalidRequestError", "limit must be a number", 400)

        conversation = schema.conversation_id(session_id_value)
        if conversation is None:
            peer_messages = self._messages_from_peer(session_id_value, limit)
            if peer_messages is not None:
                return self._json(schema.messages_response(peer_messages))
            return self._error("InvalidRequestError", "Malformed session id", 400)

        if not self.state.source.exists(conversation):
            return self._error("SessionNotFoundError", "Session not found", 404)

        turns = self.state.source.turns(conversation)
        messages: List[Dict[str, Any]] = []
        for turn in turns[-limit:]:
            if turn["role"] == "user":
                messages.append(schema.user_message(
                    schema.message_id(conversation, turn["idx"], "u"),
                    turn["time_ms"] if "time_ms" in turn else schema.now_ms(),
                    turn["text"],
                ))
            else:
                messages.append(schema.assistant_message(
                    schema.message_id(conversation, turn["idx"], "a"),
                    turn["time_ms"] if "time_ms" in turn else schema.now_ms(),
                    [schema.text_part(turn["text"])],
                ))

        if messages:
            last = turns[-1]
            messages.append(schema.idle_message(
                schema.message_id(conversation, last["idx"], "i"),
                schema.now_ms(),
                "failed" if last.get("error") else "succeeded",
            ))

        self._json(schema.messages_response(messages))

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
        """Queue a prompt and run it as a fresh agy conversation.

        The reply arrives over the event stream, exactly as the App expects:
        the POST returns once the message is queued, not when the agent is done.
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

        msg_id = schema.message_id(conversation, int(time.time() * 1000) % 1_000_000, "p")
        queued = {
            "id": msg_id,
            "time": {"created": schema.now_ms()},
            "type": "user",
            "text": text,
        }
        self._json({"data": queued})

        worker = threading.Thread(
            target=self._run_prompt,
            args=(session_id_value, conversation, text, msg_id),
            daemon=True,
            name="ConnectorPrompt",
        )
        worker.start()

    def _run_prompt(self, session_id_value: str, conversation: str,
                    text: str, msg_id: str) -> None:
        """Execute the prompt in a subprocess and stream the result back."""
        self.state.events.publish("session.message", {
            "sessionID": session_id_value,
            "message": {"id": msg_id, "type": "user", "text": text},
        })
        command = list(self.state.agy_command) + [f"--print={text}",
                                                 "--output-format", "stream-json"]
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
            if proc.returncode not in (0, None):
                error = (stderr or "").strip()[:2000] or f"exit {proc.returncode}"
        except FileNotFoundError:
            error = "agy not found in PATH"
        except Exception as exc:  # pragma: no cover - defensive
            error = f"{type(exc).__name__}: {exc}"

        reply = "".join(collected).strip()
        if error:
            self.state.events.publish("session.error", {
                "sessionID": session_id_value,
                "message": error,
            })
        self.state.events.publish("session.idle", {
            "sessionID": session_id_value,
            "outcome": "failed" if error else "succeeded",
        })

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
    def _read_json(self) -> Optional[Dict[str, Any]]:
        try:
            length = int(self.headers.get("content-length") or 0)
        except ValueError:
            length = 0
        if length <= 0:
            self._error("InvalidRequestError", "Body required", 400)
            return None
        if length > 4 * 1024 * 1024:
            self._error("InvalidRequestError", "Body too large", 413)
            return None
        raw = self.rfile.read(length)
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
          version: str = DEFAULT_VERSION,
          peers: Optional[List[Any]] = None) -> ThreadingHTTPServer:
    """Build (but do not start) the connector server."""
    if not password and not is_loopback(host):
        raise ValueError(
            "Refusing to bind a non-loopback address without a password; "
            "the connector exposes your conversation history."
        )

    source = AntigravitySource(conv_dir=conv_dir, summaries_db=summaries_db)
    state = ConnectorState(source, password=password, version=version,
                          agy_command=agy_command)
    if peers:
        state.peers = peers

    handler = type("BoundConnectorHandler", (ConnectorHandler,), {"state": state})
    server = ThreadingHTTPServer((host, port), handler)
    server.daemon_threads = True
    server.connector_state = state  # type: ignore[attr-defined]
    return server


def main(argv: Optional[List[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        prog="agy-connector",
        description="Serve Antigravity sessions to the OpenCode App (no OpenCode needed).",
    )
    parser.add_argument("--host", default="127.0.0.1",
                        help="bind address (non-loopback requires --password)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--password", default=os.environ.get("AGY_CONNECTOR_PASSWORD"),
                        help="shared password; also read from AGY_CONNECTOR_PASSWORD")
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
    args = parser.parse_args(argv)

    if args.probe or args.status:
        source = AntigravitySource(conv_dir=args.conv_dir,
                                   summaries_db=args.summaries_db)
        peers = PeerRegistry.from_environment()
        total = source.count()
        if args.probe:
            print(f"CONNECTOR: conversations={total} peers={len(peers)} "
                  f"transport={'http' if args.password else 'http(local)'} ok=1")
            return 0
        print(f"conversations: {total}")
        print(f"conversations dir: {source.conv_dir}")
        print(f"summaries db: {source.summaries_db}")
        for entry in peers.health():
            name, reachable, version = entry
            print(f"peer {name}: {'reachable' if reachable else 'unreachable'}"
                  + (f" (v{version})" if version else ""))
        return 0

    password = args.password
    if args.print_password and not password:
        import secrets

        password = secrets.token_urlsafe(32)
        print(password, flush=True)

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
            host=args.host,
            port=args.port,
            password=password,
            conv_dir=args.conv_dir,
            summaries_db=args.summaries_db,
            peers=peers,
        )
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    host, port = server.server_address[:2]
    print(f"connector listening on http://{host}:{port}", flush=True)
    if password:
        print(f"password: {password}", flush=True)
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
