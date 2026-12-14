"""Exact JSON shapes the OpenCode App validates client-side.

These are not guesses. Each shape was read from a live server's
`/openapi.json` (171 paths) and confirmed against real responses, then reduced
to the fields the App actually requires. Anything marked required in the
OpenAPI `required` array must be present or the App's schema validation fails
and the surface stays empty.

Antigravity's data is mapped onto these shapes in `sources`.
"""
from __future__ import annotations

import base64
import json
import re
import time
from typing import Any, Dict, List, Optional

# Session IDs must match `^ses`; message IDs `^msg_`.
SESSION_ID_PREFIX = "ses_"
MESSAGE_ID_PREFIX = "msg_"

# Antigravity conversation UUIDs are already unique; prefixing keeps them
# recognisable as session IDs and reversible without a lookup table.
_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def session_id(conversation_id: str) -> str:
    """Map an Antigravity conversation UUID onto an OpenCode session ID."""
    return f"{SESSION_ID_PREFIX}{conversation_id}"


def conversation_id(value: str) -> Optional[str]:
    """Reverse `session_id`, tolerating a bare UUID or a peer-qualified ID."""
    if not value:
        return None
    raw = value
    # Peer-qualified form `ses_<peer>~<uuid>` keeps a LAN session addressable.
    if "~" in raw:
        raw = raw.rsplit("~", 1)[1]
    if raw.startswith(SESSION_ID_PREFIX):
        raw = raw[len(SESSION_ID_PREFIX):]
    return raw if _UUID_RE.match(raw) else None


# Message IDs must sort in transcript order. OpenCode builds them from
# `ascending()`: a big-endian time value first, so a plain string sort is a
# chronological sort. Putting the kind letter first (`…a011046`) breaks that —
# every assistant ID (`a`) sorts before every user ID (`u`) and before every
# idle marker (`i`), so the App renders the transcript grouped by role instead
# of in time order. Hence: time, then step, then kind.
_MESSAGE_TIME_DIGITS = 13   # milliseconds until the year 2286
_MESSAGE_STEP_DIGITS = 7    # step indices are already > 11000 in long sessions


def message_id(conversation_id: str, step_index: int, kind: str = "m",
               created_ms: Optional[int] = None) -> str:
    """Stable, *time-sortable* message ID.

    Layout: `msg_<created_ms:013d><step_index:07d><kind><conversation:8>`.

    Sorting the raw strings yields chronological order, which is what the App
    relies on. `created_ms` defaults to the step index so the ID stays
    deterministic for a given turn (retries produce the same ID), but callers
    that know the real timestamp should pass it.
    """
    short = conversation_id.replace("-", "")[:8]
    stamp = int(created_ms if created_ms is not None else step_index)
    step = int(step_index) % (10 ** _MESSAGE_STEP_DIGITS)
    return (f"{MESSAGE_ID_PREFIX}{stamp:0{_MESSAGE_TIME_DIGITS}d}"
            f"{step:0{_MESSAGE_STEP_DIGITS}d}{kind}{short}")


def now_ms() -> int:
    return int(time.time() * 1000)


# ---------------------------------------------------------------------------
# Message cursors
# ---------------------------------------------------------------------------
# OpenCode's `session.messages` answers one page plus two opaque cursors, and
# the App needs them to walk a long transcript. Without a cursor the App asks
# once (`?order=desc&limit=30`) and stops: it can never see past the newest 30
# messages of a conversation with 1338 of them, which reads as "only the last
# message arrives".
#
# The encoding mirrors `packages/server/src/handlers/message.ts`: base64url of
# a JSON object carrying the anchor message ID, the requested order and the
# direction to walk. It is opaque to the client — it only hands it back.
_CURSOR_DIRECTIONS = ("previous", "next")
_CURSOR_ORDERS = ("asc", "desc")


def encode_cursor(message_id: str, order: str, direction: str) -> str:
    """One opaque page cursor, as the App echoes it back."""
    payload = json.dumps(
        {"id": message_id, "order": order, "direction": direction},
        separators=(",", ":"),
    )
    return base64.urlsafe_b64encode(payload.encode("utf-8")).decode("ascii").rstrip("=")


def decode_cursor(value: str) -> Optional[Dict[str, str]]:
    """Reverse `encode_cursor`; `None` for anything malformed.

    A bad cursor must not become a 500: the reference server answers an
    unreadable cursor with `[]`, and so do we.
    """
    if not value:
        return None
    padding = "=" * (-len(value) % 4)
    try:
        raw = base64.urlsafe_b64decode(value + padding)
        data = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(data, dict):
        return None
    anchor = data.get("id")
    order = data.get("order")
    direction = data.get("direction")
    if not isinstance(anchor, str) or not anchor:
        return None
    if order not in _CURSOR_ORDERS or direction not in _CURSOR_DIRECTIONS:
        return None
    return {"id": anchor, "order": order, "direction": direction}


def tokens() -> Dict[str, Any]:
    """TokenUsage.Info — all fields required, cache has read/write."""
    return {"input": 0, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}}


def server_info(version: str, urls: List[str], tmp: str,
                hostname: Optional[str] = None, pid: int = 0) -> Dict[str, Any]:
    """ServerInfo — `version`, `pid`, `urls`, `paths.tmp` are required."""
    return {
        "version": version,
        "pid": pid,
        "hostname": hostname,
        "urls": urls,
        "paths": {"tmp": tmp},
        "capabilities": {"persistentPty": False},
    }


def session_info(session_id_value: str, directory: str, created: int, updated: int,
                 title: Optional[str] = None, project_id: str = "antigravity",
                 agent: str = "antigravity", model_id: str = "antigravity",
                 cost: float = 0.0, outcome: Optional[str] = None,
                 parent_id: Optional[str] = None) -> Dict[str, Any]:
    """Session.Info — required: id, projectID, cost, tokens, time, location."""
    info: Dict[str, Any] = {
        "id": session_id_value,
        "projectID": project_id,
        "agent": agent,
        "model": {"id": model_id, "providerID": "antigravity"},
        "cost": cost,
        "tokens": tokens(),
        "time": {"created": created, "updated": updated},
        "location": {"directory": directory},
    }
    if title:
        info["title"] = title
    if outcome:
        info["outcome"] = outcome
    if parent_id:
        info["parentID"] = parent_id
    return info


def user_message(msg_id: str, created: int, text: str,
                 metadata: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Session.Message.User — required: id, time, text, type."""
    message: Dict[str, Any] = {
        "id": msg_id,
        "time": {"created": created},
        "text": text,
        "type": "user",
    }
    if metadata:
        message["metadata"] = metadata
    return message


def assistant_message(msg_id: str, created: int, parts: List[Dict[str, Any]],
                      agent: str = "antigravity",
                      model_id: str = "antigravity",
                      completed: Optional[int] = None) -> Dict[str, Any]:
    """Session.Message.Assistant — `content` holds text/reasoning/tool parts."""
    time_block: Dict[str, Any] = {"created": created}
    if completed is not None:
        time_block["completed"] = completed
    return {
        "id": msg_id,
        "time": time_block,
        "type": "assistant",
        "agent": agent,
        "model": {"id": model_id, "providerID": "antigravity"},
        "content": parts,
    }


def text_part(text: str) -> Dict[str, Any]:
    return {"type": "text", "text": text}


def reasoning_part(text: str) -> Dict[str, Any]:
    return {"type": "reasoning", "text": text}


def idle_message(msg_id: str, created: int, outcome: str = "succeeded") -> Dict[str, Any]:
    """Session.Message.Idle — required: id, time, type, outcome."""
    return {
        "id": msg_id,
        "time": {"created": created},
        "type": "idle",
        "outcome": outcome,
    }


def sessions_response(items: List[Dict[str, Any]],
                      previous: Optional[str] = None,
                      nxt: Optional[str] = None) -> Dict[str, Any]:
    """SessionsResponse — `data` and `cursor` are both required."""
    return {"data": items, "cursor": {"previous": previous, "next": nxt}}


def messages_response(items: List[Dict[str, Any]],
                      previous: Optional[str] = None,
                      nxt: Optional[str] = None) -> Dict[str, Any]:
    """SessionMessagesResponse — `data` and `cursor` are both required."""
    return {"data": items, "cursor": {"previous": previous, "next": nxt}}


def error(tag: str, message: str) -> Dict[str, Any]:
    """Error bodies the App renders; `_tag` matches the server's encodings."""
    return {"_tag": tag, "message": message}


def project_info(project_id: str, canonical: str, created: int = 0,
                 updated: int = 0, name: Optional[str] = None,
                 vcs: Optional[str] = None) -> Dict[str, Any]:
    """Project.Info — required: id, canonical, time, sandboxes.

    The App calls `GET /api/project` on every connect. A 404 there leaves the
    project switcher empty even though sessions load fine.
    """
    info: Dict[str, Any] = {
        "id": project_id,
        "canonical": canonical,
        "time": {"created": created, "updated": updated, "active": updated},
        "sandboxes": [],
    }
    if name:
        info["name"] = name
    if vcs:
        info["vcs"] = vcs
    return info


def location_info(directory: str, project_id: str,
                  canonical: Optional[str] = None) -> Dict[str, Any]:
    """Location.PublicInfo — required: directory, project{id,directory,canonical}."""
    canonical = canonical or directory
    return {
        "directory": directory,
        "project": {
            "id": project_id,
            "directory": directory,
            "canonical": canonical,
        },
    }


def agent_info(agent_id: str = "antigravity", name: Optional[str] = None,
               model_id: str = "antigravity") -> Dict[str, Any]:
    """Agent.Info — required: id, name, request, mode, hidden, permissions.

    `request` is a Provider.Request; the App only needs it to be an object with
    the shape it renders, so an empty one is honest: this agent takes no
    provider-specific options.
    """
    return {
        "id": agent_id,
        "name": name or "Antigravity",
        "model": {"id": model_id, "providerID": "antigravity"},
        "request": {},
        "description": "Antigravity session agent",
        "mode": "primary",
        "hidden": False,
        "permissions": {},
    }


def active_sessions(session_ids: List[str]) -> Dict[str, Any]:
    """`GET /api/session/active` — `{data: {<sessionID>: {type: 'running'}}}`.

    An empty object is the correct answer here: it says no agent is running,
    which is true — the connector does not host a live agent loop. Returning
    400 made the App treat the server as broken.
    """
    return {"data": {sid: {"type": "running"} for sid in session_ids}}


def model_info(model_id: str = "antigravity", provider: str = "antigravity",
               name: Optional[str] = None) -> Dict[str, Any]:
    """Model.Info — the App's model picker reads `id`, `name`, `capabilities`.

    The full shape carries cost tables, variants and limits. Those are required
    fields in the schema, so they are present with honest zeroes: the
    connector has no pricing information for the underlying model.
    """
    return {
        "id": model_id,
        "modelID": model_id,
        "providerID": provider,
        "name": name or model_id,
        "capabilities": {"tools": True, "input": ["text"], "output": ["text"]},
        "variants": [],
        "time": {"released": 0},
        "cost": [],
        "status": "active",
        "enabled": True,
        "limit": {"context": 1_000_000, "output": 65_536},
    }


def command_info(name: str, description: Optional[str] = None) -> Dict[str, Any]:
    """Command.Info — `{name, description?}`."""
    entry: Dict[str, Any] = {"name": name}
    if description:
        entry["description"] = description
    return entry


def inbox_user(message_id: str, session_id_value: str, created: int,
               text: str, delivery: str = "queue") -> Dict[str, Any]:
    """Session.Inbox.User — what `session.prompt` returns and the inbox lists.

    Required: id, sessionID, time.created, type, payload, delivery. The App
    renders the queued message from `payload.text` before the agent answers,
    so getting this shape right is what makes a sent message appear at once.
    """
    return {
        "id": message_id,
        "sessionID": session_id_value,
        "time": {"created": created},
        "type": "user",
        "payload": {"text": text},
        "delivery": delivery,
    }


def file_entry(path: str, kind: str = "file") -> Dict[str, Any]:
    """FileSystem.Entry — `{path, type}` with type file|directory."""
    return {"path": path, "type": kind}


def rpc_error(rpc_id: str, method: str) -> Dict[str, Any]:
    """RpcError — a plugin RPC this server does not host.

    Answering 404 here left the POST body unread, which desynchronised the
    keep-alive connection and turned the *next* request into garbage.
    """
    return {
        "_tag": "RpcError",
        "type": f"{rpc_id}.{method}",
        "message": f"No RPC named {rpc_id}.{method} is registered on this server",
    }


def revert_info(message_id: str) -> Dict[str, Any]:
    """Session.Revert — `messageID` plus the files the boundary would restore.

    Nothing was snapshotted, so the file list is empty rather than absent.
    """
    return {"messageID": message_id, "files": []}


def sse_frame(event_type: str, data: Dict[str, Any],
              event_id: Optional[str] = None) -> str:
    """One server-sent event. `data` is JSON, `event` names the type."""
    import json

    lines = []
    if event_id:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event_type}")
    lines.append(f"data: {json.dumps(data, ensure_ascii=False)}")
    return "\n".join(lines) + "\n\n"
