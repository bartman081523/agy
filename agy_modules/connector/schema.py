"""Exact JSON shapes the OpenCode App validates client-side.

These are not guesses. Each shape was read from a live server's
`/openapi.json` (171 paths) and confirmed against real responses, then reduced
to the fields the App actually requires. Anything marked required in the
OpenAPI `required` array must be present or the App's schema validation fails
and the surface stays empty.

Antigravity's data is mapped onto these shapes in `sources`.
"""
from __future__ import annotations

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


def message_id(conversation_id: str, step_index: int, kind: str = "m") -> str:
    """Stable message ID from (conversation, step, kind), so retries are safe."""
    short = conversation_id.replace("-", "")[:16]
    return f"{MESSAGE_ID_PREFIX}{short}{kind}{step_index:06d}"


def now_ms() -> int:
    return int(time.time() * 1000)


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
