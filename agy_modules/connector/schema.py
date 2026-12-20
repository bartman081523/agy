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


def encode_cursor(message_id: str, order: str, direction: str,
                  *, kind: Optional[str] = None,
                  created: Optional[int] = None,
                  ordinal: Optional[int] = None) -> str:
    """One opaque page cursor, as the App echoes it back.

    Besides the anchor ID, carry optional semantic fallback metadata. A user
    message can be rebound to a client-supplied ID while the App scrolls; the
    cursor must still find the same position instead of returning an empty
    page. Older cursors without these fields stay valid.
    """
    payload_dict: Dict[str, Any] = {
        "id": message_id, "order": order, "direction": direction,
    }
    if kind:
        payload_dict["kind"] = kind
    if created is not None:
        payload_dict["created"] = int(created)
    if ordinal is not None:
        payload_dict["ordinal"] = int(ordinal)
    payload = json.dumps(payload_dict, separators=(",", ":"))
    return base64.urlsafe_b64encode(payload.encode("utf-8")).decode("ascii").rstrip("=")


def decode_cursor(value: str) -> Optional[Dict[str, Any]]:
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
    out: Dict[str, Any] = {"id": anchor, "order": order, "direction": direction}
    kind = data.get("kind")
    if isinstance(kind, str) and kind:
        out["kind"] = kind
    created = data.get("created")
    if isinstance(created, (int, float)):
        out["created"] = int(created)
    ordinal = data.get("ordinal")
    if isinstance(ordinal, (int, float)):
        out["ordinal"] = int(ordinal)
    return out


def encode_session_cursor(
    session_id: str,
    sort_time: int,
    order: str,
    direction: str,
    *,
    offset: Optional[int] = None,
    search: Optional[str] = None,
    filters: Optional[Dict[str, Any]] = None,
    search_stage: Optional[int] = None,
) -> str:
    """Encode an opaque session-list page cursor compatible with OpenCode `ListCursor`.

    Search queries and filters are carried so an App `After(cursor)` request
    (which sends only `cursor` + `limit`) paginates the same result set.
    """
    payload: Dict[str, Any] = {
        "anchor": {
            "id": session_id,
            "time": int(sort_time),
            "direction": direction,
        },
        "order": order,
    }
    if offset is not None:
        payload["offset"] = int(offset)
    if search:
        payload["search"] = str(search)
    if isinstance(filters, dict) and filters:
        payload["filters"] = filters
    if search_stage is not None:
        payload["search_stage"] = int(search_stage)
    encoded = json.dumps(payload, separators=(",", ":"))
    return base64.urlsafe_b64encode(encoded.encode("utf-8")).decode("ascii").rstrip("=")


def decode_session_cursor(value: str) -> Optional[Dict[str, Any]]:
    """Decode `encode_session_cursor` or OpenCode `ListCursor`; `None` if malformed."""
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
    order = data.get("order") or "desc"
    if order not in _CURSOR_ORDERS:
        return None
    anchor = data.get("anchor")
    if isinstance(anchor, dict):
        anchor_id = anchor.get("id")
        anchor_time = anchor.get("time")
        direction = anchor.get("direction")
    else:
        anchor_id = data.get("id")
        anchor_time = data.get("time")
        direction = data.get("direction")
    if not isinstance(anchor_id, str) or not anchor_id:
        return None
    if direction not in _CURSOR_DIRECTIONS:
        return None
    parsed_time: Optional[int] = None
    if isinstance(anchor_time, (int, float)):
        parsed_time = int(anchor_time)
    offset = data.get("offset")
    parsed_offset = int(offset) if isinstance(offset, (int, float)) else None
    out: Dict[str, Any] = {
        "id": anchor_id,
        "time": parsed_time,
        "direction": direction,
        "order": order,
        "offset": parsed_offset,
    }
    search = data.get("search")
    if isinstance(search, str) and search:
        out["search"] = search
    filters = data.get("filters")
    if isinstance(filters, dict):
        out["filters"] = filters
    stage = data.get("search_stage")
    if isinstance(stage, (int, float)):
        out["search_stage"] = int(stage)
    return out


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
                 agent: str = "auto", model_id: str = "gemini-4-hydrogen-medium",
                 provider_id: str = "google",
                 cost: float = 0.0, outcome: Optional[str] = None,
                 parent_id: Optional[str] = None,
                 archived: Optional[int] = None,
                 viewed: Optional[int] = None,
                 idle: Optional[int] = None,
                 metadata: Optional[Dict[str, Any]] = None,
                 permissions: Optional[Any] = None,
                 slug: Optional[str] = None,
                 revert: Optional[Dict[str, Any]] = None,
                 fork: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Session.Info — required: id, projectID, cost, tokens, time, location."""
    time_block: Dict[str, Any] = {"created": created, "updated": updated}
    if archived is not None:
        time_block["archived"] = archived
    if viewed is not None:
        time_block["viewed"] = viewed
    if idle is not None:
        time_block["idle"] = idle
    info: Dict[str, Any] = {
        "id": session_id_value,
        "projectID": project_id,
        "agent": agent,
        "model": {"id": model_id, "providerID": provider_id},
        "cost": cost,
        "tokens": tokens(),
        "time": time_block,
        "location": {"directory": directory},
    }
    if title:
        info["title"] = title
    if outcome:
        info["outcome"] = outcome
    if parent_id:
        info["parentID"] = parent_id
    if metadata is not None:
        info["metadata"] = metadata
    if permissions is not None:
        info["permissions"] = permissions
    if slug:
        info["slug"] = slug
    if revert is not None:
        info["revert"] = revert
    if fork is not None:
        info["fork"] = fork
    return info


def user_message(msg_id: str, created: int, text: str,
                 metadata: Optional[Dict[str, Any]] = None,
                 files: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    """Session.Message.User — required: id, time, text, type."""
    message: Dict[str, Any] = {
        "id": msg_id,
        "time": {"created": created},
        "text": text,
        "type": "user",
    }
    if metadata:
        message["metadata"] = metadata
    if files:
        message["files"] = files
    return message


def assistant_message(msg_id: str, created: int, parts: List[Dict[str, Any]],
                      agent: str = "auto",
                      model_id: str = "gemini-4-hydrogen-medium",
                      provider_id: str = "google",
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
        "model": {"id": model_id, "providerID": provider_id},
        "content": parts,
    }


def text_part(text: str) -> Dict[str, Any]:
    return {"type": "text", "text": text}


def reasoning_part(text: str) -> Dict[str, Any]:
    return {"type": "reasoning", "text": text}


def tool_part(call_id: str, name: str, input_args: Dict[str, Any],
              state_status: str, created: int,
              output: str = "", error_message: str = "",
              metadata: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Session.Message.Assistant.Tool — tool call & state for GET /message."""
    meta = dict(metadata) if metadata else {}
    if state_status == "error":
        state: Dict[str, Any] = {
            "status": "error",
            "input": input_args,
            "error": session_error(error_message or "Tool execution failed"),
            "metadata": meta,
        }
        if output:
            state["content"] = [{"type": "text", "text": output}]
        time_block: Dict[str, Any] = {
            "created": created,
            "ran": created,
            "completed": created,
        }
    elif state_status == "running":
        state = {
            "status": "running",
            "input": input_args,
            "metadata": meta,
        }
        time_block = {"created": created, "ran": created}
    else:
        state = {
            "status": "completed",
            "input": input_args,
            "content": [{"type": "text", "text": output or "(ok)"}],
            "metadata": meta,
        }
        time_block = {"created": created, "ran": created, "completed": created}
    return {
        "type": "tool",
        "id": call_id,
        "name": name,
        "executed": True,
        "state": state,
        "time": time_block,
    }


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


def agent_info(agent_id: str = "auto", name: Optional[str] = None,
               model_id: str = "gemini-4-hydrogen-medium",
               provider_id: str = "google",
               description: Optional[str] = None,
               color: Optional[str] = None) -> Dict[str, Any]:
    """Agent.Info — required: id, name, request, mode, hidden, permissions."""
    entry: Dict[str, Any] = {
        "id": agent_id,
        "name": name or agent_id,
        "model": {"id": model_id, "providerID": provider_id},
        "request": {"settings": {}, "headers": {}, "body": {}},
        "description": description or "Antigravity session agent",
        "mode": "primary",
        "hidden": False,
        "native": False,
        "permissions": [
            {"action": "*", "resource": "*", "effect": "allow"},
        ],
    }
    if color:
        entry["color"] = color
    return entry


def active_sessions(session_ids: List[str]) -> Dict[str, Any]:
    """`GET /api/session/active` — `{data: {<sessionID>: {type: 'running'}}}`."""
    return {"data": {sid: {"type": "running"} for sid in session_ids}}


DEFAULT_MODEL_RELEASE_MS = 1_780_272_000_000  # 2026-06-01T00:00:00Z


def model_info(model_id: str = "gemini-4-hydrogen-medium", provider: str = "google",
               name: Optional[str] = None,
               released_ms: Optional[int] = None,
               context_limit: int = 1_000_000,
               output_limit: int = 65_536,
               supports_images: bool = True,
               variants: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    """Model.Info — the App's model picker reads `id`, `name`, `capabilities`, `time.released`."""
    input_caps = ["text", "image"] if supports_images else ["text"]
    return {
        "id": model_id,
        "modelID": model_id,
        "providerID": provider,
        "package": provider,
        "name": name or model_id,
        "capabilities": {"tools": True, "input": input_caps, "output": ["text"]},
        "variants": list(variants) if variants else [],
        "time": {"released": DEFAULT_MODEL_RELEASE_MS if released_ms is None else released_ms},
        "cost": [],
        "status": "active",
        "enabled": True,
        "limit": {"context": context_limit, "output": output_limit},
    }


def command_info(name: str, description: Optional[str] = None) -> Dict[str, Any]:
    """Command.Info — `{name, description?}`."""
    entry: Dict[str, Any] = {"name": name}
    if description:
        entry["description"] = description
    return entry


def inbox_user(message_id: str, session_id_value: str, created: int,
               text: str, delivery: str = "queue",
               metadata: Optional[Dict[str, Any]] = None,
               files: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    """Session.Inbox.User — what `session.prompt` returns and the inbox lists."""
    payload: Dict[str, Any] = {"text": text}
    if metadata:
        payload["metadata"] = metadata
    if files:
        payload["files"] = files
    return {
        "id": message_id,
        "sessionID": session_id_value,
        "time": {"created": created},
        "type": "user",
        "payload": payload,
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


def session_error(message: str, error_type: str = "unknown") -> Dict[str, Any]:
    """Session.StructuredError — `{type, message}` for step/execution failures."""
    return {"type": error_type, "message": message}


def sse_frame(event_type: str, data: Dict[str, Any],
              event_id: Optional[str] = None,
              created: Optional[int] = None) -> str:
    """One server-sent event matching OpenCode's JSON `Event.Payload` envelope.

    The OpenCode client parses only `data:` JSON lines and inspects
    `{id, created, type, data}`; writing `event:` headers with raw `{}` data
    caused the App to reject frame 1 (`server.connected`) and drop the stream.
    """
    envelope = {
        "id": event_id or f"evt_{now_ms()}",
        "created": now_ms() if created is None else created,
        "type": event_type,
        "data": data,
    }
    return f"data: {json.dumps(envelope, ensure_ascii=False)}\n\n"


def provider_info(provider_id: str = "antigravity", name: str = "Antigravity",
                  activation: str = "auto", package: str = "agy") -> Dict[str, Any]:
    """Provider.Info — required: id, name, activation, package."""
    return {
        "id": provider_id,
        "canonical": provider_id,
        "name": name,
        "activation": activation,
        "package": package,
    }


def skill_info(skill_id: str, name: str, path: str, content: str,
               description: Optional[str] = None) -> Dict[str, Any]:
    """Skill.Info — `{id, name, description?, path, content}`."""
    entry: Dict[str, Any] = {
        "id": skill_id,
        "name": name,
        "path": path,
        "content": content,
    }
    if description:
        entry["description"] = description
    return entry


def shell_info(shell_id: str, command: str, cwd: str, status: str,
               started: int, completed: Optional[int] = None,
               exit_code: Optional[int] = None,
               file: str = "", shell: str = "/bin/bash",
               metadata: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Shell.Info — status running|exited|timeout|killed."""
    time_block: Dict[str, Any] = {"started": started}
    if completed is not None:
        time_block["completed"] = completed
    info: Dict[str, Any] = {
        "id": shell_id,
        "status": status,
        "command": command,
        "cwd": cwd,
        "shell": shell,
        "file": file,
        "metadata": metadata or {},
        "time": time_block,
    }
    if exit_code is not None:
        info["exitCode"] = exit_code
    return info


def session_stats(sessions_count: int, prompts_count: int, steps_count: int,
                  active_days: int = 0, streak: int = 0,
                  since_ms: Optional[int] = None, until_ms: Optional[int] = None,
                  activity: Optional[List[Dict[str, Any]]] = None,
                  models: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    """SessionStats.Info — aggregate usage statistics across sessions."""
    now = now_ms()
    return {
        "range": {
            "from": since_ms if since_ms is not None else 0,
            "to": until_ms if until_ms is not None else now,
        },
        "sessions": sessions_count,
        "subagents": 0,
        "prompts": prompts_count,
        "steps": steps_count,
        "tokens": {
            "total": 0,
            "input": 0,
            "output": 0,
            "reasoning": 0,
            "cache": {"read": 0, "write": 0},
        },
        "cost": 0.0,
        "tools": {"mode": "summary", "totals": {}},
        "activeDays": active_days,
        "streak": streak,
        "activity": activity or [],
        "models": models or [],
    }
