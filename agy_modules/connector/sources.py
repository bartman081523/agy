"""Antigravity conversation access, shaped for the App.

Two databases are involved:

* ``~/.gemini/antigravity-cli/conversation_summaries.db``
  ``conversation_summaries`` holds one row per conversation: title/preview,
  ``last_modified_time``, ``step_count``, workspace URIs. This is the index —
  reading it is what makes listing 284 conversations cheap.  The connector
  writes targeted updates here for fork/rename/revert so the Antigravity TUI
  and ``agy conversations list`` see the same titles and boundaries as the App.
* ``~/.gemini/antigravity-cli/conversations/<id>.db``
  ``steps`` holds the turns. ``step_type`` 14 is a user message, 15 is agent
  text, 23 a checkpoint, 132 a tool call, 101 a notification.

Payload blobs are protobuf with embedded UTF-8. We do not decode the protobuf
schema (that would bind us to an unstable internal format); we project the
blob onto readable text and pull the message out of it, which is the same
technique the rehydrator uses and which has proven stable across versions.

Reads use ``mode=ro`` so a running ``agy`` is never disturbed; writes are
serialized, short transactions with a busy timeout and only touch the rows
owned by the operation (fork index sync, rename title sync, revert pruning).
"""
from __future__ import annotations

import difflib
import hashlib
import json
import os
import re
import sqlite3
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from . import history_search

DEFAULT_CONV_DIR = os.path.expanduser("~/.gemini/antigravity-cli/conversations")
DEFAULT_SUMMARIES_DB = os.path.expanduser(
    "~/.gemini/antigravity-cli/conversation_summaries.db"
)

STEP_USER_MESSAGE = 14
STEP_AGENT_TEXT = 15
STEP_CHECKPOINT = 23
STEP_TOOL_CALL = 132
STEP_NOTIFICATION = 101

STATUS_ERROR = 4
STATUS_CANCELLED = 5
STATUS_FAILED = 7
_TOOL_ERROR_STATUSES = (STATUS_ERROR, STATUS_CANCELLED, STATUS_FAILED)
_STEP_ACTIVE_STATUSES = (1, 2)


def _pb_fields(data: bytes) -> List[Tuple[int, int, Any]]:
    """Decode top-level protobuf `(field_number, wire_type, value)` tuples.

    Uses only length framing so unknown schema fields skip cleanly. Returns
    `[]` on truncated or non-protobuf bytes so callers can fall back cleanly.
    """
    if not data:
        return []
    out: List[Tuple[int, int, Any]] = []
    pos = 0
    size = len(data)
    while pos < size:
        tag, pos = _read_varint(data, pos)
        if tag <= 0:
            return []
        field_num = tag >> 3
        wire_type = tag & 0x07
        if field_num == 0:
            return []
        if wire_type == 0:
            val, pos = _read_varint(data, pos)
            if val < 0:
                return []
            out.append((field_num, wire_type, val))
        elif wire_type == 1:
            if pos + 8 > size:
                return []
            out.append((field_num, wire_type, data[pos:pos + 8]))
            pos += 8
        elif wire_type == 2:
            length, pos = _read_varint(data, pos)
            if length < 0 or pos + length > size:
                return []
            out.append((field_num, wire_type, data[pos:pos + length]))
            pos += length
        elif wire_type == 5:
            if pos + 4 > size:
                return []
            out.append((field_num, wire_type, data[pos:pos + 4]))
            pos += 4
        else:
            return []
    return out


def _pb_utf8(raw: bytes) -> str:
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return ""


def _agent_text_from_payload(payload: bytes) -> Optional[str]:
    """Extract only TUI-visible prose from `step_type=15` (`f20.f1` / `f20.f8`).

    In Antigravity `step_type=15` blobs, field 20 holds:
    - `f1` / `f8`: user-facing assistant text rendered in the TUI
    - `f3`: internal model reasoning/thinking (hidden in TUI!)
    - `f7`: planned tool-call framing

    Returns `""` when `f20` exists with only thinking/tools (no visible prose),
    or `None` when `f20` is absent (e.g. minimal synthetic test blobs).
    """
    top = _pb_fields(payload)
    f20_blobs = [val for fn, wt, val in top if fn == 20 and wt == 2]
    if not f20_blobs:
        return None
    visible: List[str] = []
    fallback_visible: List[str] = []
    for blob in f20_blobs:
        for fn, wt, val in _pb_fields(blob):
            if wt != 2:
                continue
            if fn == 1:
                text = _clean(_pb_utf8(val))
                if text:
                    visible.append(text)
            elif fn == 8:
                text = _clean(_pb_utf8(val))
                if text:
                    fallback_visible.append(text)
    chosen = visible or fallback_visible
    return "\n\n".join(chosen) if chosen else ""


def _user_text_from_payload(payload: bytes) -> Optional[str]:
    """Extract exact user prompt from `step_type=14` (`f19.f2`), ignoring context blobs."""
    top = _pb_fields(payload)
    f19_blobs = [val for fn, wt, val in top if fn == 19 and wt == 2]
    if not f19_blobs:
        return None
    parts: List[str] = []
    for blob in f19_blobs:
        for fn, wt, val in _pb_fields(blob):
            if fn == 2 and wt == 2:
                text = _clean(_pb_utf8(val))
                if text:
                    parts.append(text)
    return "\n\n".join(parts) if parts else None


def _tool_from_payload(payload: bytes, error_details: bytes,
                       status: int, idx: int) -> Optional[Dict[str, Any]]:
    """Extract structured tool call details from `step_type=132` (`f5.f4` & `f140`)."""
    top = _pb_fields(payload)
    if not top:
        return None

    call_id = ""
    name = ""
    args_raw = ""
    for fn, wt, val in top:
        if fn == 5 and wt == 2:
            for sfn, swt, sval in _pb_fields(val):
                if sfn == 4 and swt == 2:
                    for tfn, twt, tval in _pb_fields(sval):
                        if twt != 2:
                            continue
                        if tfn == 1:
                            call_id = _pb_utf8(tval).strip()
                        elif tfn == 2:
                            name = _pb_utf8(tval).strip()
                        elif tfn == 3:
                            args_raw = _pb_utf8(tval)

    input_dict: Dict[str, Any] = {}
    if args_raw:
        try:
            parsed = json.loads(args_raw)
            if isinstance(parsed, dict):
                input_dict = parsed
            else:
                input_dict = {"value": parsed}
        except json.JSONDecodeError:
            input_dict = {"raw": args_raw}

    output_chunks: List[str] = []
    param_fallback: Dict[str, Any] = {}
    extra_file_path = ""
    extra_summary = ""
    for fn, wt, val in top:
        if fn == 140 and wt == 2:
            for sfn, swt, sval in _pb_fields(val):
                if swt != 2:
                    continue
                if sfn == 1:
                    kv = {kfn: _pb_utf8(kval) for kfn, kwt, kval in _pb_fields(sval) if kwt == 2}
                    if kv.get(1):
                        raw_v = kv.get(2, "")
                        if raw_v and raw_v[0] in "[{":
                            try:
                                param_fallback[kv[1]] = json.loads(raw_v)
                            except json.JSONDecodeError:
                                param_fallback[kv[1]] = raw_v
                        else:
                            param_fallback[kv[1]] = raw_v
                elif sfn == 2:
                    out_fields = _pb_fields(sval)
                    f1_out = [_pb_utf8(ov) for ofn, owt, ov in out_fields if ofn == 1 and owt == 2]
                    if f1_out:
                        output_chunks.extend(chunk for chunk in f1_out if chunk)
                    else:
                        txt = _clean(_message_from_protobuf(sval))
                        if txt:
                            output_chunks.append(txt)
                    for ofn, owt, ov in out_fields:
                        if ofn == 3 and owt == 2:
                            for mfn, mwt, mv in _pb_fields(ov):
                                if mfn == 2 and mwt == 2:
                                    s_txt = _pb_utf8(mv).strip()
                                    if s_txt and len(s_txt) > len(extra_summary):
                                        extra_summary = s_txt
                        elif ofn == 6 and owt == 2:
                            for pfn, pwt, pv in _pb_fields(ov):
                                if pfn == 2 and pwt == 2:
                                    for ffn, fwt, fv in _pb_fields(pv):
                                        if ffn in (2, 3) and fwt == 2:
                                            cand = _pb_utf8(fv).strip()
                                            if cand.startswith("/") or "\\" in cand or "." in cand:
                                                if not extra_file_path:
                                                    extra_file_path = cand

    if not input_dict and param_fallback:
        input_dict = param_fallback
    if not name:
        return None
    if not call_id:
        call_id = f"call_step_{idx}"

    err_msg = ""
    if error_details:
        err_fields = [_pb_utf8(ev).strip() for efn, ewt, ev in _pb_fields(error_details)
                      if ewt == 2 and efn in (2, 3)]
        err_msg = next((m for m in err_fields if m), "") or _clean(_message_from_protobuf(error_details))
    if not err_msg and status in _TOOL_ERROR_STATUSES:
        err_msg = f"Tool failed (status {status})"

    if status in _STEP_ACTIVE_STATUSES:
        state_status = "running"
    elif status in _TOOL_ERROR_STATUSES or bool(err_msg):
        state_status = "error"
    else:
        state_status = "completed"

    output_text = "\n".join(output_chunks).strip()
    if len(output_text) > 16000:
        output_text = output_text[:16000] + "\n… [truncated]"

    return _normalize_tool_for_opencode(
        call_id=call_id,
        name=name,
        input_dict=input_dict,
        state_status=state_status,
        output_text=output_text,
        err_msg=err_msg,
        extra_file_path=extra_file_path,
        extra_summary=extra_summary,
    )


def _unified_diff_for_hunks(
    path: str,
    hunks: List[Tuple[str, str]],
) -> Tuple[str, int, int]:
    """Build a standard unified diff string and line counts from `(old, new)` hunks."""
    display_path = path or "file"
    body_lines: List[str] = []
    additions = 0
    deletions = 0
    for old_s, new_s in hunks:
        old_lines = old_s.splitlines(keepends=True)
        new_lines = new_s.splitlines(keepends=True)
        if old_lines and not old_lines[-1].endswith("\n"):
            old_lines[-1] += "\n"
        if new_lines and not new_lines[-1].endswith("\n"):
            new_lines[-1] += "\n"
        diff = list(difflib.unified_diff(
            old_lines,
            new_lines,
            fromfile=display_path,
            tofile=display_path,
            n=3,
        ))
        for idx_line, line in enumerate(diff):
            if idx_line < 2:
                continue
            if line.startswith("+") and not line.startswith("+++"):
                additions += 1
            elif line.startswith("-") and not line.startswith("---"):
                deletions += 1
            body_lines.append(line if line.endswith("\n") else line + "\n")
    if not body_lines:
        return "", 0, 0
    header = f"--- {display_path}\n+++ {display_path}\n"
    return header + "".join(body_lines), additions, deletions


def _parse_json_list_field(val: Any) -> List[Any]:
    if isinstance(val, list):
        return val
    if isinstance(val, str) and val.strip().startswith("["):
        try:
            parsed = json.loads(val)
            if isinstance(parsed, list):
                return parsed
        except json.JSONDecodeError:
            pass
    return []


_TODO_LINE_RE = re.compile(r"^\s*[-*]\s+\[([ xX>/\-!])\]\s+(.+?)\s*$")


def _normalize_tool_for_opencode(
    call_id: str,
    name: str,
    input_dict: Dict[str, Any],
    state_status: str,
    output_text: str,
    err_msg: str,
    extra_file_path: str = "",
    extra_summary: str = "",
) -> Dict[str, Any]:
    """Translate Antigravity tool calls into OpenCode UI tool schemas."""
    metadata: Dict[str, Any] = {}
    out_name = name
    out_input: Dict[str, Any] = dict(input_dict)
    out_text = output_text

    if name in ("edit_file", "replace_file_content", "multi_replace_file_content"):
        out_name = "edit"
        path = str(
            out_input.get("path")
            or out_input.get("Path")
            or out_input.get("TargetFile")
            or extra_file_path
            or ""
        )
        hunks: List[Tuple[str, str]] = []
        edits = _parse_json_list_field(out_input.get("Edits"))
        chunks = _parse_json_list_field(out_input.get("ReplacementChunks"))
        if edits:
            for item in edits:
                if isinstance(item, dict):
                    hunks.append((
                        str(item.get("Target") or ""),
                        str(item.get("Replacement") or ""),
                    ))
        elif chunks:
            for item in chunks:
                if isinstance(item, dict):
                    hunks.append((
                        str(item.get("TargetContent") or item.get("Target") or ""),
                        str(item.get("ReplacementContent") or item.get("Replacement") or ""),
                    ))
        else:
            old_s = (
                out_input.get("oldString")
                if out_input.get("oldString") is not None
                else (out_input.get("Target") if out_input.get("Target") is not None else out_input.get("TargetContent"))
            )
            new_s = (
                out_input.get("newString")
                if out_input.get("newString") is not None
                else (out_input.get("Replacement") if out_input.get("Replacement") is not None else out_input.get("ReplacementContent"))
            )
            if old_s is not None or new_s is not None:
                hunks.append((str(old_s or ""), str(new_s or "")))

        if hunks:
            old_joined = "\n".join(o for o, _ in hunks)
            new_joined = "\n".join(n for _, n in hunks)
            out_input = {
                "path": path,
                "oldString": old_joined,
                "newString": new_joined,
            }
            patch, adds, dels = _unified_diff_for_hunks(path, hunks)
            if patch:
                metadata["files"] = [{
                    "file": path or "file",
                    "patch": patch,
                    "additions": adds,
                    "deletions": dels,
                    "status": "modified",
                }]
        elif path:
            out_input = {"path": path}

    elif name in ("write_file", "write_to_file"):
        out_name = "write"
        path = str(
            out_input.get("path")
            or out_input.get("Path")
            or out_input.get("TargetFile")
            or extra_file_path
            or ""
        )
        content = out_input.get("content")
        if content is None:
            content = out_input.get("Content")
        if content is None:
            content = out_input.get("CodeContent")
        content_str = str(content or "")
        out_input = {"path": path, "content": content_str} if path or content_str else ({"path": path} if path else out_input)
        if path and content_str:
            patch, adds, _ = _unified_diff_for_hunks(path, [("", content_str)])
            overwrite = str(out_input.get("Overwrite") or "").lower() in ("true", "1")
            if patch:
                metadata["files"] = [{
                    "file": path,
                    "patch": patch,
                    "additions": adds,
                    "deletions": 0,
                    "status": "modified" if overwrite else "added",
                }]

    elif name == "update_steps":
        out_name = "todowrite"
        todos: List[Dict[str, str]] = []
        raw_steps = _parse_json_list_field(out_input.get("steps") or out_input.get("Steps"))
        status_map = {
            "done": "completed",
            "completed": "completed",
            "in_progress": "in_progress",
            "pending": "pending",
            "skipped": "cancelled",
            "failed": "cancelled",
            "cancelled": "cancelled",
        }
        for step in raw_steps:
            if not isinstance(step, dict):
                continue
            title = str(step.get("title") or step.get("content") or "").strip()
            if not title:
                continue
            st = status_map.get(str(step.get("status") or "").strip().lower(), "pending")
            todos.append({"content": title, "status": st})
        if not todos and extra_summary:
            sym_map = {
                "x": "completed",
                "X": "completed",
                ">": "in_progress",
                "/": "in_progress",
                "-": "cancelled",
                "!": "cancelled",
            }
            for line in extra_summary.splitlines():
                m = _TODO_LINE_RE.match(line)
                if m:
                    todos.append({
                        "content": m.group(2).strip(),
                        "status": sym_map.get(m.group(1), "pending"),
                    })
        out_input = {"todos": todos}
        metadata["todos"] = todos
        if not out_text:
            out_text = f"Updated {len(todos)} todos" if todos else "Todos updated"

    elif name == "task_boundary":
        out_name = "todowrite"
        task_name = str(out_input.get("TaskName") or "").strip()
        task_status = str(out_input.get("TaskStatus") or "").strip()
        label = f"{task_name}: {task_status}" if (task_name and task_status) else (task_name or task_status)
        todos = [{"content": label, "status": "in_progress"}] if label else []
        out_input = {"todos": todos}
        metadata["todos"] = todos
        if not out_text and label:
            out_text = label

    elif name == "invoke_subagent":
        out_name = "subagent"
        agent_name = str(out_input.get("TypeName") or out_input.get("agent") or out_input.get("Role") or "subagent")
        desc = str(out_input.get("Role") or out_input.get("description") or agent_name)
        prompt = str(out_input.get("Prompt") or out_input.get("prompt") or "")
        out_input = {"agent": agent_name, "description": desc, "prompt": prompt}

    return {
        "id": call_id,
        "name": out_name,
        "input": out_input,
        "metadata": metadata,
        "state_status": state_status,
        "output": out_text,
        "error_message": err_msg,
    }

_CONTROL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_WS_RE = re.compile(r"[ \t]{2,}")
_ALPHA_TEXT_RE = re.compile(r"[A-Za-z\u00c0-\u024f]{2}")
_ASCII_NONPRINT_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")


def _readable(blob: Optional[bytes]) -> str:
    """Project a protobuf blob onto readable text, keeping newlines."""
    if not blob:
        return ""
    if isinstance(blob, str):
        return blob
    try:
        text = blob.decode("utf-8", errors="replace")
    except Exception:
        return ""
    text = _CONTROL_RE.sub(" ", text)
    return text.replace("\ufffd", "")


def _clean(text: str) -> str:
    """Collapse the framing noise a protobuf blob carries around real text."""
    if not text:
        return ""
    # Framing bytes survive as short non-alphanumeric runs between words.
    text = _WS_RE.sub(" ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def _longest_readable_run(text: str, minimum: int = 12) -> str:
    """The longest stretch that looks like prose, not protobuf framing.

    A blob interleaves field tags with the payload. The payload is the long
    run of printable words; this picks it out without knowing the schema.
    """
    if not text:
        return ""
    best = ""
    for chunk in re.split(r"[\x00-\x1f]+", text):
        chunk = chunk.strip()
        if len(chunk) > len(best) and len(chunk) >= minimum:
            best = chunk
    return best or text.strip()


_UUID_TOKEN_RE = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I
)
_HEX_TOKEN_RE = re.compile(r"\b[0-9a-f]{16,}\b", re.I)
_BOT_TOKEN_RE = re.compile(r"bot-[0-9a-f-]{8,}", re.I)
# A base64url-style opaque token (`xKUfa_2wBOmHvdIPgOS0gAw`): mixed case with
# digits, at least 16 characters, no spaces. It is an id, not speech — but it
# is longer than a short reply, so it must be excluded by name. The mixed case
# is what separates it from a real all-caps reply (`APPFENSTER-TEST-99`).
_OPAQUE_TOKEN_RE = re.compile(
    r"(?=[A-Za-z0-9_-]{16,}$)"
    r"(?=.*[a-z])(?=.*[A-Z])"
    r"[A-Za-z0-9_-]+"
)

# A protobuf field/enum label: `agent_misalignment_response`, `sessionID`,
# `text_delta`. A label always contains a separator — an underscore or a
# lower-to-upper transition. A single all-caps word (`BANANE`, `OK`) is a real
# short reply and must not be mistaken for one.
_LABEL_RE = re.compile(
    r"(?:[a-z][a-z0-9]*(?:_[a-z0-9]+)+"            # snake_case
    r"|[a-z]+(?:[A-Z][a-z0-9]*)+"                  # camelCase
    r"|[a-z][a-z0-9]*[A-Z][A-Z0-9]*(?:_[A-Za-z0-9]+)*)"  # sessionID, textDelta
)


def _read_varint(data: bytes, pos: int) -> Tuple[int, int]:
    """Read a protobuf varint; return (value, next_pos)."""
    value = 0
    shift = 0
    while pos < len(data):
        byte = data[pos]
        value |= (byte & 0x7F) << shift
        pos += 1
        if not byte & 0x80:
            return value, pos
        shift += 7
        if shift > 63:
            break
    return -1, pos


def _looks_like_text(payload: bytes) -> bool:
    """True when the bytes decode as UTF-8 and are almost entirely printable.

    The length floor must stay low: a short reply is still a reply. `BANANE`
    is six bytes, and a floor of 12 dropped it, so the App showed the protobuf
    field name (`agent_misalignment_response`) instead of the answer. The
    printability check, not the length, is what separates text from framing.
    """
    if len(payload) < 2:
        return False
    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError:
        return False
    if not text.strip():
        return False
    # Fast path: keep the C-level `str.isprintable` scan; only fall back to
    # the per-character loop for blobs that actually contain control/binary
    # characters. This dominates protobuf parsing on large tool outputs.
    cleaned = text.replace("\n", "").replace("\t", "")
    if cleaned.isprintable():
        printable = len(text)
    else:
        # Most slow-path blobs are long printable text mixed with a few
        # protobuf control bytes. Count/remove those ASCII controls in C, then
        # let one C-level `isprintable()` validate the remainder.
        controls = len(_ASCII_NONPRINT_RE.findall(cleaned))
        reduced = _ASCII_NONPRINT_RE.sub("", cleaned) if controls else cleaned
        if reduced.isprintable():
            printable = len(text) - controls
        else:
            printable = sum(1 for ch in text if ch.isprintable() or ch in "\n\t")
    if printable < len(text) * 0.95:
        return False
    return bool(_ALPHA_TEXT_RE.search(text))


def _protobuf_strings(data: bytes, depth: int = 0) -> List[Tuple[int, str]]:
    """Every string leaf of a protobuf message, with its nesting depth.

    A protobuf field is `<varint tag><payload>`. Wire type 2 is
    length-delimited: it is either a string or a nested message, decided by
    whether the payload decodes as text. Walking the structure this way is
    what makes the extraction exact instead of a search for long byte runs.

    Depth matters: the same message is often stored twice — once in an outer
    field whose length prefix bleeds into the text, and once nested where it
    is exact. The innermost occurrence is the one to trust.
    """
    if depth > 8 or not data:
        return []
    out: List[Tuple[int, str]] = []
    pos = 0
    while pos < len(data):
        tag, after_tag = _read_varint(data, pos)
        if tag < 0 or after_tag <= pos:
            break
        wire = tag & 0x07
        pos = after_tag
        if wire == 0:  # varint
            _, pos = _read_varint(data, pos)
        elif wire == 1:  # fixed64
            pos += 8
        elif wire == 2:  # length-delimited
            length, after_len = _read_varint(data, pos)
            if length < 0 or after_len + length > len(data):
                break
            payload = data[after_len: after_len + length]
            pos = after_len + length
            looks_text = _looks_like_text(payload)
            nested = _protobuf_strings(payload, depth + 1) if not looks_text else []
            if nested:
                out.extend(nested)
            elif looks_text:
                out.append((depth, payload.decode("utf-8")))
        elif wire == 5:  # fixed32
            pos += 4
        else:
            break
    return out


def _innermost_text(leaf: str) -> str:
    """Peel the framing a nested length-delimited field leaves on a leaf.

    When the message is nested, the outer leaf begins with the inner field's
    tag and length as characters (`b\n``), because the outer length covers a
    message that itself contains the text. Those two leading characters are
    the varint, not content.
    """
    text = leaf
    for _ in range(4):
        peeled = re.sub(r"^[\x00-\x1f]+", "", text)
        # `<tag><len>` where tag is one ASCII letter and len a control char.
        peeled = re.sub(r"^[A-Za-z][\x00-\x1f]", "", peeled)
        if peeled == text:
            break
        text = peeled
    return text


def _message_from_protobuf(payload: bytes) -> str:
    """The message a step blob carries: its longest string leaf.

    Framing identifiers (conversation UUID, message UUID, hex request id) are
    also string leaves, but the message is always the longest one; when the
    text appears twice (once plain, once nested) both leaves are identical.
    """
    leaves = _protobuf_strings(payload)
    if not leaves:
        return ""

    def is_identifier(text: str) -> bool:
        stripped = text.strip()
        if not stripped:
            return True
        if (_UUID_TOKEN_RE.fullmatch(stripped)
                or _HEX_TOKEN_RE.fullmatch(stripped)
                or _BOT_TOKEN_RE.fullmatch(stripped)):
            return True
        # Protobuf field and enum names look like `agent_misalignment_response`
        # or `sessionID`. They are labels, never a message. Without this a short
        # reply (`BANANE`, six bytes) loses the "longest leaf" comparison against
        # a 27-character label and the App renders the label as the answer.
        if _LABEL_RE.fullmatch(stripped):
            return True
        # A base64url token: `xKUfa_2wBOmHvdIPgOS0gAw`. Mixed case, digits,
        # `_`/`-`, no vowels pattern — never a message, but longer than a short
        # reply, so it wins the length comparison unless named as an identifier.
        if _OPAQUE_TOKEN_RE.fullmatch(stripped):
            return True
        return False

    def is_prose(text: str) -> bool:
        """Prose has several words; identifiers and mime types have one."""
        stripped = text.strip()
        if is_identifier(stripped):
            return False
        words = stripped.split()
        if len(words) >= 4:
            return True
        # A short message can be one long word; a token is never that long.
        return len(stripped) >= 200

    candidates = [text for _, text in leaves if is_prose(text)]
    if not candidates:
        candidates = [text for _, text in leaves if not is_identifier(text)]
    if not candidates:
        return ""

    # The message sits at the *shallowest* depth, next to the framing
    # identifiers. A user turn also carries the whole system prompt (skill
    # names, tool names, paths) as deeply nested leaves; taking the longest
    # candidate then returned `skills` instead of the sentence the user typed.
    # Depth beats length: the real text is always one level below the envelope.
    shallowest = min(depth for depth, text in leaves if text in candidates)
    candidates = [text for depth, text in leaves
                  if depth == shallowest and text in candidates]
    if not candidates:
        return ""

    # The same message is often stored twice: in an outer field, where the
    # length prefix bleeds into the text, and nested where it is exact. The
    # exact copy is the one that is a proper substring of the other, so prefer
    # it instead of guessing which characters to strip.
    innermost = [c for c in candidates
                 if any(c is not other and c in other and len(c) < len(other)
                        for other in candidates)]
    pool = innermost or candidates

    # The message is the longest remaining run; shorter ones are labels.
    best = max(pool, key=len)
    best = _innermost_text(best)
    best = re.sub(r"^[^\w\"'(\[{]{1,3}(?=[A-Za-z\u00c0-\u024f])", "", best)
    return best


def _strip_framing_tokens(text: str) -> str:
    """Remove the identifiers a protobuf blob carries next to the payload.

    A user message blob embeds the conversation and message UUIDs plus a hex
    request id; they are the longest printable runs and would win every
    "longest run" comparison against the actual prompt.
    """
    text = _UUID_TOKEN_RE.sub(" ", text)
    text = _HEX_TOKEN_RE.sub(" ", text)
    # Field tags survive as stray 1-3 character tokens between spaces.
    text = re.sub(r"(?<= )[A-Za-z0-9]{1,2}(?= )", " ", text)
    return _WS_RE.sub(" ", text).strip()


# A tool call leaves its name glued to a JSON argument in the same blob as the
# agent's prose. Those are framing, not dialogue: showing them would fill the
# App's transcript with `update_steps {"steps":...}` and `manage_task {...}`.
_TOOL_CALL_RE = re.compile(
    r"^\s*(update_steps|run_command|read_file|view_file|write_to_file|"
    r"replace_file_content|multi_replace_file_content|manage_task|manage_subagents|"
    r"invoke_subagent|grep_search|list_dir|find_by_name|sed_file|run_workflow|"
    r"call_mcp_tool|read_resource|list_resources|search_web|send_message|"
    r"schedule|manage_inbox|define_subagent|finish)\b"
)

# A tool call whose arguments are the whole message: `{"CommandLine": ...}`.
_TOOL_JSON_RE = re.compile(
    r'^\s*\{\s*"(CommandLine|Command|Path|Target|Prompt|Action|TaskId|'
    r'SearchPath|Query|ResourceURI|URL|Steps|steps)"\s*:'
)


def step_timestamp_ms(metadata: Optional[bytes], idx: int = 0) -> int:
    """Milliseconds for a step, from its own metadata.

    `metadata` is a protobuf message whose field 1 is a `Timestamp`
    (`{seconds, nanos}`). The transcript has no other ordering signal the App
    can use: without this every message carried the request time, so the whole
    conversation arrived with one identical `time.created` and the App had no
    way to put it back in order.

    Falls back to a value derived from `idx`, which is monotonic in the same
    way the steps are, so ordering survives a metadata blob we cannot read.
    """
    seconds, nanos = _metadata_timestamp(metadata)
    if seconds:
        return seconds * 1000 + (nanos // 1_000_000 if nanos else 0)
    return idx


def _metadata_timestamp(metadata: Optional[bytes]) -> Tuple[int, int]:
    """(seconds, nanos) from field 1 of a step's metadata blob."""
    if not metadata:
        return 0, 0
    try:
        tag, pos = _read_varint(metadata, 0)
        if tag < 0 or (tag & 0x07) != 2:
            return 0, 0
        length, pos = _read_varint(metadata, pos)
        if length < 0 or pos + length > len(metadata):
            return 0, 0
        inner = metadata[pos:pos + length]
        seconds = nanos = 0
        pos = 0
        while pos < len(inner):
            field, pos = _read_varint(inner, pos)
            if field < 0:
                break
            wire = field & 0x07
            number = field >> 3
            if wire == 0:
                value, pos = _read_varint(inner, pos)
                if number == 1:
                    seconds = value
                elif number == 2:
                    nanos = value
            elif wire == 1:
                pos += 8
            elif wire == 2:
                length, pos = _read_varint(inner, pos)
                if length < 0:
                    break
                pos += length
            elif wire == 5:
                pos += 4
            else:
                break
        return seconds, nanos
    except (IndexError, ValueError):
        return 0, 0


def _is_dialogue(text: str) -> bool:
    """False for a blob that is tool arguments or protobuf framing, not speech.

    Agent turns store the model's prose next to every tool call it made. The
    prose is what belongs in a transcript; `{"CommandLine": ...}` is not. A
    JSON body is never dialogue, and neither is a run that still carries field
    tags from the blob.
    """
    stripped = text.lstrip()
    if not stripped:
        return False
    if stripped[0] in "{[":
        return False
    if _TOOL_CALL_RE.match(stripped) or _TOOL_JSON_RE.match(stripped):
        return False
    # Control characters mean the length prefix was not fully peeled off.
    if any(ord(ch) < 32 and ch not in "\n\t" for ch in stripped[:200]):
        return False
    # A `$<uuid>` prefix is a framing reference, not a sentence.
    if re.match(r"^\$[0-9a-f-]{8,}", stripped):
        return False
    return bool(re.search(r"[A-Za-z\u00c0-\u024f]{2}", stripped))


@dataclass
class ConversationMeta:
    """One row of `conversation_summaries`, normalised."""

    conversation_id: str
    title: str
    preview: str
    step_count: int
    last_modified_ms: int
    workspace: str
    project_id: str
    parent_id: str
    resolved_title: str = ""

    @property
    def display_title(self) -> str:
        """A title worth showing: never empty, never a bare UUID."""
        for candidate in (self.resolved_title, self.title, self.preview):
            candidate = (candidate or "").strip()
            if candidate:
                return candidate[:120]
        return f"Konversation {self.conversation_id[:8]}"


def _parse_iso_ms(value: str) -> int:
    """`2026-09-18 10:50:45.654316119+00:00` -> epoch milliseconds."""
    if not value:
        return 0
    text = value.strip()
    # Python's fromisoformat handles microseconds, not nanoseconds.
    match = re.match(r"(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(?:\.(\d+))?(.*)", text)
    if not match:
        return 0
    date, clock, frac, rest = match.groups()
    frac = (frac or "")[:6].ljust(6, "0")
    tz = rest.strip() or "+00:00"
    if tz == "Z":
        tz = "+00:00"
    try:
        from datetime import datetime, timezone

        stamp = datetime.fromisoformat(f"{date}T{clock}.{frac}{tz}")
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        return int(stamp.timestamp() * 1000)
    except Exception:
        return 0


class AntigravitySource:
    """List conversations and read their turns. Never writes."""

    def __init__(self, conv_dir: Optional[str] = None,
                 summaries_db: Optional[str] = None,
                 history_db_path: Optional[str] = None,
                 brain_dirs: Optional[Sequence[str]] = None):
        self.conv_dir = conv_dir or DEFAULT_CONV_DIR
        self.summaries_db = summaries_db or DEFAULT_SUMMARIES_DB
        is_isolated = (
            conv_dir is not None
            and Path(conv_dir).resolve() != Path(DEFAULT_CONV_DIR).resolve()
        )
        # Never write to the live user's summaries DB when a caller only
        # redirected conversations (isolated test servers): writes require an
        # explicit summaries_db or the real default layout.
        self._write_summaries_enabled = bool(summaries_db is not None or not is_isolated)
        resolved_history = (
            history_db_path
            if history_db_path is not None
            else ("" if is_isolated else None)
        )
        resolved_brain = (
            brain_dirs
            if brain_dirs is not None
            else (() if is_isolated else None)
        )
        self.history_index = history_search.HistorySearchIndex(
            history_db_path=resolved_history,
            brain_dirs=resolved_brain,
        )
        self._cache_lock = threading.Lock()
        self._step_count_lock = threading.Lock()
        # Only zero-step summaries consult the conversation DB; cache by file
        # stat so listing stays cheap and hidden orphan DBs cost one stat.
        self._step_count_cache: Dict[str, Tuple[Tuple[int, int], Optional[int]]] = {}
        self._snapshot_cache: Dict[str, Tuple[Tuple[int, int, str], Dict[str, Any]]] = {}
        self._snapshot_order: List[str] = []
        # Incremental parse reuse: map step row key -> extracted turn(s).
        # Appended steps leave every earlier row unchanged, so we only parse
        # the rows added since the last snapshot instead of re-walking the
        # whole conversation DB on every write.
        self._row_turn_cache: Dict[str, Dict[Tuple[Any, ...], List[Dict[str, Any]]]] = {}
        # Bound cached snapshots by bytes as well as count: a handful of
        # multi-thousand-step conversations with tool output can otherwise
        # hold hundreds of MB of parsed dictionaries.
        self._snapshot_max_entries = 8
        self._snapshot_max_bytes = 64 * 1024 * 1024
        self._snapshot_bytes = 0
        # Progressive keyword search: the App polls the same query while the
        # user waits, so each request widens the time horizon. Newest results
        # arrive first (last 7 days), older history follows on polling.
        self._search_now_ms: Optional[int] = None
        self._search_lock = threading.Lock()
        self._search_stage: Dict[str, int] = {}
        self._search_stage_max = 512
        self._search_windows_ms: Tuple[Optional[int], ...] = (
            7 * 24 * 3600 * 1000,
            90 * 24 * 3600 * 1000,
            365 * 24 * 3600 * 1000,
            None,
        )

    def _with_resolved_title(self, meta: ConversationMeta) -> ConversationMeta:
        """Populate ``resolved_title`` lazily without mutating databases."""
        if meta.resolved_title:
            return meta
        meta.resolved_title = self.history_index.resolve_title(
            meta.conversation_id,
            raw_title=meta.title,
            raw_preview=meta.preview,
            workspace=meta.workspace,
            last_modified_ms=meta.last_modified_ms,
            turns_loader=self.early_turns,
        )
        return meta

    # -- listing ----------------------------------------------------------
    def _raw_summaries(self) -> List[ConversationMeta]:
        if not os.path.exists(self.summaries_db):
            return self._from_files()
        out: List[ConversationMeta] = []
        try:
            con = sqlite3.connect(f"file:{self.summaries_db}?mode=ro", uri=True,
                                  timeout=1.0)
            try:
                con.execute("PRAGMA query_only=ON")
                rows = con.execute(
                    "SELECT conversation_id, title, preview, step_count, "
                    "last_modified_time, workspace_uris, project_id, "
                    "parent_conversation_id FROM conversation_summaries"
                ).fetchall()
            finally:
                con.close()
        except sqlite3.Error:
            return self._from_files()

        for (cid, title, preview, steps, modified, workspace, project,
             parent) in rows:
            if not cid:
                continue
            out.append(ConversationMeta(
                conversation_id=cid,
                title=(title or "").strip(),
                preview=(preview or "").strip(),
                step_count=int(steps or 0),
                last_modified_ms=_parse_iso_ms(modified or ""),
                workspace=(workspace or "").strip(),
                project_id=(project or "").strip(),
                parent_id=(parent or "").strip(),
            ))
        return out or self._from_files()

    def _summaries(self) -> List[ConversationMeta]:
        items = [item for item in self._raw_summaries()
                 if not self.is_empty_conversation(item)]
        return [self._with_resolved_title(item) for item in items]

    def _db_step_count_cached(self, conversation_id: str) -> Optional[int]:
        """Conversation-DB step count cached by file stat (None when no DB)."""
        path = self._db_path(conversation_id)
        try:
            stat = os.stat(path)
        except OSError:
            return None
        key = (stat.st_mtime_ns, stat.st_size)
        with self._step_count_lock:
            cached = self._step_count_cache.get(conversation_id)
            if cached is not None and cached[0] == key:
                return cached[1]
        count = self.step_count(conversation_id)
        with self._step_count_lock:
            if len(self._step_count_cache) > 4096:
                self._step_count_cache.clear()
            self._step_count_cache[conversation_id] = (key, count)
        return count

    def is_empty_conversation(self, meta: ConversationMeta) -> bool:
        """True for empty Antigravity conversations that should stay hidden.

        Failed or probe `agy` runs can leave summary rows with ``step_count=0``,
        blank title/preview and a conversation DB without any steps. The TUI
        hides these (``step_count>0``); the connector must too. A conversation
        with actual DB steps stays visible even when the summary index lags.
        """
        if meta.step_count > 0:
            return False
        if (meta.title or "").strip() or (meta.preview or "").strip():
            return False
        db_steps = self._db_step_count_cached(meta.conversation_id)
        return db_steps is None or db_steps <= 0

    def _from_files(self) -> List[ConversationMeta]:
        """Fallback when the summaries DB is missing: use file mtimes."""
        out: List[ConversationMeta] = []
        if not os.path.isdir(self.conv_dir):
            return out
        for name in os.listdir(self.conv_dir):
            if not name.endswith(".db"):
                continue
            cid = name[:-3]
            path = os.path.join(self.conv_dir, name)
            try:
                mtime = int(os.path.getmtime(path) * 1000)
            except OSError:
                continue
            out.append(self._with_resolved_title(
                ConversationMeta(cid, "", "", 0, mtime, "", "", "")
            ))
        return out

    def list_conversations(self, limit: int = 50, offset: int = 0,
                           search: Optional[str] = None,
                           workspace: Optional[str] = None) -> List[ConversationMeta]:
        if search:
            hits = self.search_conversations(search, limit=max(offset + max(0, limit), 200))
            items = [meta for meta, _ in hits]
        else:
            items = self._summaries()
        if workspace:
            items = [c for c in items if c.workspace == workspace]
        if not search:
            items.sort(key=lambda c: c.last_modified_ms, reverse=True)
        return items[offset: offset + max(0, limit)]

    def search_conversations(
        self,
        query: str,
        limit: int = 500,
        *,
        advance_stage: bool = True,
        stage: Optional[int] = None,
    ) -> List[Tuple[ConversationMeta, history_search.HistoryHit]]:
        hits, _ = self.search_conversations_with_stage(
            query, limit=limit, advance_stage=advance_stage, stage=stage
        )
        return hits

    def current_search_stage(self, query: str) -> int:
        tokens = history_search.tokenize_query(query)
        if not tokens:
            return 0
        query_key = " ".join(tokens)
        with self._search_lock:
            return min(self._search_stage.get(query_key, 0), len(self._search_windows_ms) - 1)

    def _resolve_search_stage(self, query_key: str, *, advance_stage: bool,
                              stage: Optional[int]) -> int:
        max_stage = len(self._search_windows_ms) - 1
        with self._search_lock:
            if advance_stage:
                current = self._search_stage.get(query_key, 0)
                used = min(current, max_stage)
                if query_key not in self._search_stage and len(self._search_stage) >= self._search_stage_max:
                    # Bound the per-query progress map: evict the oldest entries.
                    for stale in list(self._search_stage)[: max(1, self._search_stage_max // 4)]:
                        self._search_stage.pop(stale, None)
                self._search_stage[query_key] = min(current + 1, max_stage + 1)
                return used
            if stage is not None:
                return max(0, min(int(stage), max_stage))
            return min(self._search_stage.get(query_key, 0), max_stage)

    def search_conversations_with_stage(
        self,
        query: str,
        limit: int = 500,
        *,
        advance_stage: bool = True,
        stage: Optional[int] = None,
    ) -> Tuple[List[Tuple[ConversationMeta, history_search.HistoryHit]], int]:
        """Search Antigravity FTS (fast path), history.db, metadata, and live tail.

        The first request for a query covers the last 7 days; repeated live
        polling of the same query widens the window (90d, 1y, all). Pagination
        with a cursor passes ``advance_stage=False`` and the stage encoded in
        that cursor so every page reads the same result set.
        """
        tokens = history_search.tokenize_query(query)
        if not tokens:
            return [], 0

        summaries = self._summaries()
        by_cid: Dict[str, ConversationMeta] = {m.conversation_id: m for m in summaries}
        if self._search_now_ms is not None:
            now_ms = int(self._search_now_ms)
        else:
            latest_meta = max((m.last_modified_ms for m in summaries), default=0)
            now_ms = max(latest_meta, self.history_index.indexed_horizon_ms()) or int(time.time() * 1000)
        query_key = " ".join(tokens)
        used_stage = self._resolve_search_stage(query_key, advance_stage=advance_stage, stage=stage)
        window = self._search_windows_ms[min(used_stage, len(self._search_windows_ms) - 1)]
        cutoff_ms = (now_ms - window) if window is not None else None

        def _within_window(ts: int) -> bool:
            return cutoff_ms is None or int(ts or 0) >= cutoff_ms

        hits_by_cid: Dict[str, history_search.HistoryHit] = {}

        # 1. Antigravity's own FTS index: fast, no conversation-DB parsing.
        fts_hits = self._search_fts(
            tokens, cutoff_ms=cutoff_ms, by_cid=by_cid,
            max_results=max(int(limit), 200),
        )
        fts_available = fts_hits is not None
        if fts_hits:
            for cid, hit in fts_hits:
                if cid in by_cid or self.exists(cid):
                    hits_by_cid[cid] = hit

        # 2. antigravity-history-mcp index (events/plans/tasks/artifacts).
        for hit in self.history_index.search_history(query, limit=max(int(limit), 200)):
            meta_for_hit = by_cid.get(hit.conversation_id)
            if not _within_window(max(hit.last_activity_ms, meta_for_hit.last_modified_ms if meta_for_hit else 0)):
                continue
            if hit.conversation_id in by_cid or self.exists(hit.conversation_id):
                existing = hits_by_cid.get(hit.conversation_id)
                if existing is None or existing.last_activity_ms < hit.last_activity_ms:
                    hits_by_cid[hit.conversation_id] = hit

        horizon_ms = self.history_index.indexed_horizon_ms()
        sorted_metas = sorted(summaries, key=lambda c: c.last_modified_ms, reverse=True)
        live_checked = 0
        for meta in sorted_metas:
            if not _within_window(meta.last_modified_ms):
                continue
            cid = meta.conversation_id
            if cid in hits_by_cid:
                continue
            meta_haystack = " ".join((
                meta.display_title,
                meta.title,
                meta.preview,
                meta.workspace,
                cid,
            ))
            if all(tok in meta_haystack.lower() for tok in tokens):
                hits_by_cid[cid] = history_search.HistoryHit(
                    conversation_id=cid,
                    last_activity_ms=meta.last_modified_ms,
                    matched_in="meta",
                    snippet=history_search.extract_snippet(meta_haystack, tokens),
                )
                continue

            # Check live turns and brain docs for sessions newer than history.db
            # or among the top 5 most recent conversations.
            if meta.last_modified_ms <= horizon_ms and live_checked >= 5:
                continue
            # When Antigravity's FTS index already covers this conversation,
            # do not parse the full conversation DB on every search request.
            if fts_available and self._fts_has_conversation(cid):
                continue
            live_checked += 1
            live_hit = self._search_live_conversation(meta, tokens)
            if live_hit is not None:
                hits_by_cid[cid] = live_hit

        results: List[Tuple[ConversationMeta, history_search.HistoryHit]] = []
        for cid, hit in hits_by_cid.items():
            meta = by_cid.get(cid) or self.meta(cid)
            if meta is None or self.is_empty_conversation(meta):
                continue
            if not _within_window(max(meta.last_modified_ms, hit.last_activity_ms)):
                continue
            results.append((meta, hit))

        results.sort(
            key=lambda pair: (
                max(pair[0].last_modified_ms, pair[1].last_activity_ms),
                pair[0].conversation_id,
            ),
            reverse=True,
        )
        return results, used_stage

    def _search_fts(
        self,
        tokens: Sequence[str],
        *,
        cutoff_ms: Optional[int],
        by_cid: Dict[str, ConversationMeta],
        max_results: int = 500,
    ) -> Optional[List[Tuple[str, history_search.HistoryHit]]]:
        """Query ``conversations_fts`` for all tokens matching a conversation.

        Returns ``None`` when the FTS table is unavailable (legacy test DBs or
        an index without MATCH support) so callers fall back to history.db and
        live tail scanning. Each token may occur in a different chunk of the
        same conversation.
        """
        if not self.summaries_db or not os.path.exists(self.summaries_db):
            return None
        try:
            con = sqlite3.connect(
                f"file:{self.summaries_db}?mode=ro", uri=True, timeout=1.5
            )
            con.execute("PRAGMA query_only=ON")
        except sqlite3.Error:
            return None
        try:
            if not self._table_exists(con, "conversations_fts"):
                return None
            cols = set(self._table_columns(con, "conversations_fts"))
            if "conversation_id" not in cols:
                return None
            candidate_sets: List[set] = []
            for tok in tokens:
                quoted = '"' + str(tok).replace('"', '""') + '"'
                try:
                    rows = con.execute(
                        "SELECT DISTINCT conversation_id FROM conversations_fts "
                        "WHERE conversations_fts MATCH ? LIMIT 4000",
                        (quoted,),
                    ).fetchall()
                except sqlite3.Error:
                    return None
                ids = {str(r[0]) for r in rows if r and r[0]}
                if not ids:
                    return []
                candidate_sets.append(ids)
            if not candidate_sets:
                return []
            candidates = set.intersection(*candidate_sets) if len(candidate_sets) > 1 else candidate_sets[0]
            if not candidates:
                return []

            # Keep newest conversations first and respect the progressive window.
            def _meta_ts(cid: str) -> int:
                meta = by_cid.get(cid)
                return meta.last_modified_ms if meta is not None else 0

            ordered_candidates = sorted(candidates, key=lambda cid: (_meta_ts(cid), cid), reverse=True)
            out: List[Tuple[str, history_search.HistoryHit]] = []
            select_cols = [c for c in (
                "chunk_index", "title", "workspace", "project", "user_body", "agent_body",
                "last_modified_time",
            ) if c in cols]
            select_sql = (
                f"SELECT {', '.join(select_cols)} FROM conversations_fts "
                "WHERE conversation_id=?"
                + (" ORDER BY chunk_index" if "chunk_index" in cols else "")
            )
            idx_map = {name: i for i, name in enumerate(select_cols)}
            for cid in ordered_candidates:
                rows = con.execute(select_sql, (cid,)).fetchall()
                if not rows:
                    continue
                pieces: List[str] = []
                header_ts_ms = 0
                for row in rows:
                    for fname in ("title", "workspace", "project", "user_body", "agent_body"):
                        if fname in idx_map:
                            val = row[idx_map[fname]]
                            if val:
                                pieces.append(str(val))
                    if "last_modified_time" in idx_map:
                        raw_ts = row[idx_map["last_modified_time"]]
                        if isinstance(raw_ts, (int, float)) and raw_ts:
                            # Header rows store nanoseconds since epoch.
                            ts_ms = int(raw_ts / 1_000_000) if raw_ts > 10_000_000_000_000 else int(raw_ts)
                            header_ts_ms = max(header_ts_ms, ts_ms)
                joined_low = "\n".join(pieces).lower()
                if not all(tok in joined_low for tok in tokens):
                    continue
                ts_ms = _meta_ts(cid) or header_ts_ms
                if cutoff_ms is not None and ts_ms < cutoff_ms:
                    continue
                meta = by_cid.get(cid)
                if meta is None:
                    meta = self.meta(cid)
                    if meta is None:
                        continue
                    ts_ms = meta.last_modified_ms or ts_ms
                    if cutoff_ms is not None and ts_ms < cutoff_ms:
                        continue
                # Prefer a snippet from the chunk carrying the query tokens.
                best_snippet = ""
                for piece in pieces:
                    low = piece.lower()
                    if any(tok in low for tok in tokens):
                        snippet = history_search.extract_snippet(piece, tokens)
                        if snippet:
                            if all(tok in low for tok in tokens):
                                best_snippet = snippet
                                break
                            if not best_snippet:
                                best_snippet = snippet
                if not best_snippet:
                    best_snippet = history_search.extract_snippet(" ".join(pieces), tokens)
                out.append((cid, history_search.HistoryHit(
                    conversation_id=cid,
                    last_activity_ms=ts_ms,
                    matched_in="fts",
                    snippet=best_snippet,
                )))
                if len(out) >= max_results:
                    break
            return out
        finally:
            try:
                con.close()
            except sqlite3.Error:
                pass

    def _fts_has_conversation(self, conversation_id: str) -> bool:
        if not self.summaries_db or not os.path.exists(self.summaries_db):
            return False
        try:
            con = sqlite3.connect(
                f"file:{self.summaries_db}?mode=ro", uri=True, timeout=1.0
            )
            try:
                con.execute("PRAGMA query_only=ON")
                if not self._table_exists(con, "conversations_fts"):
                    return False
                row = con.execute(
                    "SELECT 1 FROM conversations_fts WHERE conversation_id=? LIMIT 1",
                    (conversation_id,),
                ).fetchone()
                return row is not None
            finally:
                con.close()
        except sqlite3.Error:
            return False

    def _search_live_conversation(
        self,
        meta: ConversationMeta,
        tokens: Sequence[str],
    ) -> Optional[history_search.HistoryHit]:
        """Match tokens across brain docs and live `<cid>.db` turns."""
        cid = meta.conversation_id
        chunks: List[str] = [meta.display_title, meta.title, meta.preview, meta.workspace]
        for root in self.history_index.brain_dirs:
            if not root:
                continue
            for fname in ("task.md", "implementation_plan.md", "walkthrough.md"):
                fpath = os.path.join(root, cid, fname)
                if not os.path.isfile(fpath):
                    continue
                try:
                    with open(fpath, "r", encoding="utf-8", errors="replace") as handle:
                        chunks.append(handle.read(32768))
                except OSError:
                    continue

        turns = self.turns(cid)
        for turn in turns:
            text = turn.get("text") or ""
            if text:
                chunks.append(text)

        joined_low = "\n".join(chunks).lower()
        if not all(tok in joined_low for tok in tokens):
            return None

        best_snippet = ""
        for chunk in chunks:
            low = chunk.lower()
            if all(tok in low for tok in tokens) or tokens[0] in low:
                best_snippet = history_search.extract_snippet(chunk, tokens)
                if best_snippet:
                    break
        return history_search.HistoryHit(
            conversation_id=cid,
            last_activity_ms=meta.last_modified_ms,
            matched_in="live",
            snippet=best_snippet,
        )

    def count(self) -> int:
        return sum(1 for item in self._raw_summaries()
                   if not self.is_empty_conversation(item))

    def meta(self, conversation_id: str) -> Optional[ConversationMeta]:
        for item in self._raw_summaries():
            if item.conversation_id == conversation_id:
                return self._with_resolved_title(item)
        if os.path.exists(self._db_path(conversation_id)):
            return self._with_resolved_title(
                ConversationMeta(conversation_id, "", "", 0, 0, "", "", "")
            )
        return None

    # -- turns ------------------------------------------------------------
    def _db_path(self, conversation_id: str) -> str:
        return os.path.join(self.conv_dir, f"{conversation_id}.db")

    def exists(self, conversation_id: str) -> bool:
        return os.path.exists(self._db_path(conversation_id))

    @staticmethod
    def _pb_encode_varint(value: int) -> bytes:
        out = bytearray()
        value = int(value)
        while True:
            byte = value & 0x7F
            value >>= 7
            if value:
                out.append(byte | 0x80)
            else:
                out.append(byte)
                return bytes(out)

    @classmethod
    def _pb_replace_fields(
        cls,
        data: bytes,
        replacements: Dict[int, Sequence[Tuple[int, Any]]],
    ) -> bytes:
        """Rewrite top-level protobuf fields while preserving unknown ones.

        ``replacements`` maps field number -> list of ``(wire_type, value)``.
        Wire type 0 values are integers, wire type 2 values are bytes.
        """
        if not data:
            return data
        out = bytearray()
        pos = 0
        size = len(data)
        emitted = set()
        while pos < size:
            tag, after_tag = _read_varint(data, pos)
            if tag < 0 or after_tag <= pos:
                return data
            field_num = tag >> 3
            wire = tag & 0x07
            start = pos
            pos = after_tag
            if wire == 0:
                _, pos = _read_varint(data, pos)
            elif wire == 1:
                pos += 8
            elif wire == 2:
                length, pos = _read_varint(data, pos)
                if length < 0 or pos + length > size:
                    return data
                pos += length
            elif wire == 5:
                pos += 4
            else:
                return data
            if field_num in replacements:
                if field_num not in emitted:
                    emitted.add(field_num)
                    for new_wire, value in replacements[field_num]:
                        out.extend(cls._pb_encode_varint((field_num << 3) | new_wire))
                        if new_wire == 0:
                            out.extend(cls._pb_encode_varint(int(value)))
                        elif new_wire == 2:
                            raw = value if isinstance(value, (bytes, bytearray)) else str(value).encode("utf-8")
                            out.extend(cls._pb_encode_varint(len(raw)))
                            out.extend(raw)
                continue
            out.extend(data[start:pos])
        for field_num, values in replacements.items():
            if field_num in emitted:
                continue
            for new_wire, value in values:
                out.extend(cls._pb_encode_varint((field_num << 3) | new_wire))
                if new_wire == 0:
                    out.extend(cls._pb_encode_varint(int(value)))
                elif new_wire == 2:
                    raw = value if isinstance(value, (bytes, bytearray)) else str(value).encode("utf-8")
                    out.extend(cls._pb_encode_varint(len(raw)))
                    out.extend(raw)
        return bytes(out)

    @staticmethod
    def _iso_now() -> str:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f000+00:00")

    def _write_summaries_connection(self) -> Optional[sqlite3.Connection]:
        if not self._write_summaries_enabled:
            return None
        if not os.path.exists(self.summaries_db):
            return None
        try:
            con = sqlite3.connect(self.summaries_db, timeout=5.0)
            con.execute("PRAGMA busy_timeout=5000")
            return con
        except sqlite3.Error:
            return None

    @staticmethod
    def _table_columns(con: sqlite3.Connection, table: str) -> List[str]:
        try:
            return [str(r[1]) for r in con.execute(f"PRAGMA table_info({table})").fetchall()]
        except sqlite3.Error:
            return []

    @staticmethod
    def _table_exists(con: sqlite3.Connection, table: str) -> bool:
        try:
            row = con.execute(
                "SELECT 1 FROM sqlite_master WHERE type IN ('table','view') AND name=? LIMIT 1",
                (table,),
            ).fetchone()
            return row is not None
        except sqlite3.Error:
            return False

    def _fts_rows(self, con: sqlite3.Connection, conversation_id: str) -> List[tuple]:
        if not self._table_exists(con, "conversations_fts"):
            return []
        try:
            cols = self._table_columns(con, "conversations_fts")
            if not cols:
                return []
            order = "chunk_index"
            return con.execute(
                f"SELECT * FROM conversations_fts WHERE conversation_id=? ORDER BY {order}",
                (conversation_id,),
            ).fetchall()
        except sqlite3.Error:
            return []

    def _fts_columns(self, con: sqlite3.Connection) -> List[str]:
        cols = self._table_columns(con, "conversations_fts")
        wanted = [
            "conversation_id", "chunk_index", "chunk_first_step", "chunk_last_step",
            "last_modified_time", "step_count", "last_step_created_at", "archived",
            "user_step_byte_offsets", "agent_step_byte_offsets", "title", "workspace",
            "project", "user_body", "agent_body",
        ]
        return [name for name in wanted if name in cols]

    def _copy_fts_rows(
        self,
        con: sqlite3.Connection,
        src_conversation_id: str,
        dst_conversation_id: str,
        *,
        title: Optional[str] = None,
        now_ns: Optional[int] = None,
        update_last_modified: bool = False,
        max_step_idx: Optional[int] = None,
    ) -> None:
        cols = self._fts_columns(con)
        if not cols:
            return
        rows = con.execute(
            f"SELECT {', '.join(cols)} FROM conversations_fts WHERE conversation_id=? ORDER BY chunk_index",
            (src_conversation_id,),
        ).fetchall()
        if not rows:
            return
        placeholders = ", ".join("?" for _ in cols)
        insert_sql = f"INSERT INTO conversations_fts ({', '.join(cols)}) VALUES ({placeholders})"
        idx = {name: i for i, name in enumerate(cols)}
        cutoff = int(max_step_idx) if max_step_idx is not None else None
        for row in rows:
            values = list(row)
            chunk_index = int(values[idx["chunk_index"]] or 0) if "chunk_index" in idx else -1
            if cutoff is not None and chunk_index >= 0:
                first_step = int(values[idx["chunk_first_step"]] or 0) if "chunk_first_step" in idx else 0
                last_step = int(values[idx["chunk_last_step"]] or 0) if "chunk_last_step" in idx else 0
                # Drop any chunk that overlaps the removed suffix; keeping a
                # chunk with deleted step text would make reverted content
                # searchable again in the fork.
                if last_step >= cutoff or first_step >= cutoff:
                    continue
            values[idx["conversation_id"]] = dst_conversation_id
            # Antigravity stores the title only on the header row; chunk rows
            # keep empty title columns so search ranking is not duplicated.
            if title is not None and "title" in idx and chunk_index == -1:
                values[idx["title"]] = title
            if update_last_modified and chunk_index == -1:
                if "last_modified_time" in idx and now_ns is not None:
                    values[idx["last_modified_time"]] = int(now_ns)
                if "last_step_created_at" in idx and now_ns is not None:
                    values[idx["last_step_created_at"]] = int(now_ns)
            con.execute(insert_sql, values)

    def _insert_fts_header(
        self,
        con: sqlite3.Connection,
        conversation_id: str,
        *,
        title: str,
        workspace: str,
        project: str,
        now_ns: int,
        step_count: int,
    ) -> None:
        cols = self._fts_columns(con)
        if not cols:
            return
        base = {
            "conversation_id": conversation_id,
            "chunk_index": -1,
            "chunk_first_step": 0,
            "chunk_last_step": 0,
            "last_modified_time": int(now_ns),
            "step_count": int(step_count),
            "last_step_created_at": int(now_ns),
            "archived": 0,
            "user_step_byte_offsets": b"",
            "agent_step_byte_offsets": b"",
            "title": title,
            "workspace": workspace,
            "project": project,
            "user_body": "",
            "agent_body": "",
        }
        values = [base.get(name, "") for name in cols]
        con.execute(
            f"INSERT INTO conversations_fts ({', '.join(cols)}) VALUES ({', '.join('?' for _ in cols)})",
            values,
        )

    @classmethod
    def _pb_title_submessage(cls, existing: Optional[bytes], title: str) -> bytes:
        """Encode/update the nested title submessage stored in raw_summary f15."""
        raw_title = str(title if title is not None else "").encode("utf-8")
        encoded = (
            cls._pb_encode_varint((1 << 3) | 2)
            + cls._pb_encode_varint(len(raw_title))
            + raw_title
        )
        if existing:
            return cls._pb_replace_fields(bytes(existing), {1: [(2, raw_title)]})
        return encoded

    def has_summary_index(self, conversation_id: str) -> bool:
        """Whether summary/FTS index rows already exist for a fork."""
        if not self._write_summaries_enabled:
            return True
        con = self._write_summaries_connection()
        if con is None:
            return True
        try:
            if self._table_exists(con, "conversation_summaries"):
                row = con.execute(
                    "SELECT 1 FROM conversation_summaries WHERE conversation_id=? LIMIT 1",
                    (conversation_id,),
                ).fetchone()
                if row is None:
                    return False
            if self._table_exists(con, "conversations_fts"):
                row = con.execute(
                    "SELECT 1 FROM conversations_fts WHERE conversation_id=? AND chunk_index=-1 LIMIT 1",
                    (conversation_id,),
                ).fetchone()
                if row is None:
                    return False
            return True
        except sqlite3.Error:
            return True
        finally:
            con.close()

    @staticmethod
    def _first_workspace_dir(workspace: Optional[str]) -> str:
        raw = (workspace or "").strip()
        if not raw:
            return ""
        if raw.startswith("["):
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, list) and parsed:
                    raw = str(parsed[0] or "").strip()
            except (ValueError, TypeError):
                pass
        first = raw.splitlines()[0].split(",")[0].strip().strip("[]\"'")
        if first.startswith("file://"):
            first = first[7:]
        return first.rstrip("/")

    def sync_forked_conversation_index(
        self,
        src_conversation_id: str,
        dst_conversation_id: str,
        *,
        title: str,
        step_count: Optional[int] = None,
        directory: Optional[str] = None,
        project_id: Optional[str] = None,
        now_ms: Optional[int] = None,
        max_step_idx: Optional[int] = None,
    ) -> bool:
        """Insert fork rows into Antigravity's summary + FTS tables.

        The TUI list query reads ``conversations_fts WHERE chunk_index=-1`` and
        omits conversations present in ``conversation_parents``; it never looks
        at connector-meta.json.  Cloning the parent's rows under the new UUID
        (with the fork title and fresh timestamp) makes the fork immediately
        visible to ``agy conversations list`` and the TUI.
        """
        con = self._write_summaries_connection()
        if con is None:
            return False
        try:
            summary_exists = self._table_exists(con, "conversation_summaries")
            summary_cols = self._table_columns(con, "conversation_summaries") if summary_exists else []
            parent_row = None
            if summary_exists and summary_cols:
                con.row_factory = sqlite3.Row
                parent_row = con.execute(
                    "SELECT * FROM conversation_summaries WHERE conversation_id=?",
                    (src_conversation_id,),
                ).fetchone()
            # Determine step count from the fork DB when possible.
            actual_steps = step_count
            if actual_steps is None:
                actual_steps = self.step_count(dst_conversation_id)
            if actual_steps is None and parent_row is not None:
                actual_steps = int(parent_row["step_count"] or 0)
            actual_steps = int(actual_steps or 0)
            fork_max_idx = -1
            fork_last_user_idx = -1
            fork_trajectory_id = ""
            try:
                dcon = sqlite3.connect(
                    f"file:{self._db_path(dst_conversation_id)}?mode=ro",
                    uri=True, timeout=1.0,
                )
                row_max = dcon.execute("SELECT COALESCE(MAX(idx), -1) FROM steps").fetchone()
                fork_max_idx = int(row_max[0] if row_max and row_max[0] is not None else -1)
                row_user = dcon.execute(
                    "SELECT COALESCE(MAX(idx), -1) FROM steps WHERE step_type=?",
                    (STEP_USER_MESSAGE,),
                ).fetchone()
                fork_last_user_idx = int(row_user[0] if row_user and row_user[0] is not None else -1)
                row_t = dcon.execute(
                    "SELECT trajectory_id FROM trajectory_meta LIMIT 1"
                ).fetchone()
                if row_t and row_t[0]:
                    fork_trajectory_id = str(row_t[0])
                dcon.close()
            except sqlite3.Error:
                pass
            now_iso = self._iso_now() if now_ms is None else datetime.fromtimestamp(
                now_ms / 1000.0, tz=timezone.utc
            ).strftime("%Y-%m-%d %H:%M:%S.%f000+00:00")
            now_ns = int((now_ms if now_ms is not None else time.time() * 1000) * 1_000_000)
            ws_dir = directory or (
                self._first_workspace_dir(parent_row["workspace_uris"]) if parent_row is not None else ""
            )
            workspace_uris = (
                json.dumps([f"file://{ws_dir}"]) if ws_dir else (
                    parent_row["workspace_uris"] if parent_row is not None else ""
                )
            )
            ws_name = os.path.basename((ws_dir or "").rstrip("/")) if ws_dir else ""
            proj_name = ""
            if parent_row is not None:
                # FTS header stores the human project label; copy it verbatim.
                if self._table_exists(con, "conversations_fts"):
                    try:
                        frow = con.execute(
                            "SELECT workspace, project FROM conversations_fts "
                            "WHERE conversation_id=? AND chunk_index=-1 LIMIT 1",
                            (src_conversation_id,),
                        ).fetchone()
                        if frow is not None:
                            ws_name = frow["workspace"] or ws_name
                            proj_name = frow["project"] or ""
                    except sqlite3.Error:
                        pass
            if not proj_name:
                proj_name = "CLI Project" if (project_id or "") == "default-cli-project" else (project_id or "")
            if summary_exists and summary_cols:
                if parent_row is not None:
                    values: Dict[str, Any] = {name: parent_row[name] for name in summary_cols}
                else:
                    values = {
                        "conversation_id": dst_conversation_id,
                        "title": title,
                        "preview": "",
                        "step_count": actual_steps,
                        "last_modified_time": now_iso,
                        "workspace_uris": workspace_uris,
                        "project_id": project_id or "default-cli-project",
                        "parent_conversation_id": "",
                        "nesting_depth": 0,
                        "not_fully_idle": 0,
                        "killed": 0,
                        "last_user_input_time": "0001-01-01 00:00:00+00:00",
                        "last_user_input_step_index": -1,
                        "app_data_dir": "antigravity-cli",
                    }
                values["conversation_id"] = dst_conversation_id
                values["title"] = title
                values["step_count"] = actual_steps
                values["last_modified_time"] = now_iso
                if "workspace_uris" in values and workspace_uris:
                    values["workspace_uris"] = workspace_uris
                if "parent_conversation_id" in values:
                    values["parent_conversation_id"] = ""
                if "last_user_input_step_index" in values and values.get("last_user_input_step_index") is not None:
                    if int(values["last_user_input_step_index"]) > fork_max_idx:
                        values["last_user_input_step_index"] = fork_last_user_idx
                if "raw_summary" in values:
                    raw = values.get("raw_summary")
                    if isinstance(raw, (bytes, bytearray)) and raw:
                        try:
                            raw_bytes = bytes(raw)
                            existing_f15: Optional[bytes] = None
                            raw_repl: Dict[int, Sequence[Tuple[int, Any]]] = {
                                2: [(0, actual_steps)],
                            }
                            for fn, wt, val in _pb_fields(raw_bytes):
                                if fn == 15 and wt == 2:
                                    existing_f15 = bytes(val)
                                elif fn == 16 and wt == 0 and int(val) > fork_max_idx:
                                    raw_repl[16] = [(0, max(0, fork_last_user_idx))]
                            if fork_trajectory_id:
                                raw_repl[4] = [(2, fork_trajectory_id)]
                            raw_repl[15] = [(2, self._pb_title_submessage(existing_f15, title))]
                            raw_bytes = self._pb_replace_fields(raw_bytes, raw_repl)
                            if len(src_conversation_id) == len(dst_conversation_id) == 36:
                                raw_bytes = raw_bytes.replace(
                                    src_conversation_id.encode("ascii"),
                                    dst_conversation_id.encode("ascii"),
                                )
                            values["raw_summary"] = raw_bytes
                        except Exception:
                            pass
                    elif raw is None:
                        values["raw_summary"] = None
                cols = [name for name in summary_cols if name in values]
                if cols:
                    placeholders = ", ".join("?" for _ in cols)
                    con.execute(
                        f"INSERT OR REPLACE INTO conversation_summaries ({', '.join(cols)}) "
                        f"VALUES ({placeholders})",
                        [values[name] for name in cols],
                    )
            if self._table_exists(con, "conversations_fts"):
                # Replace any pre-existing rows for this conversation id first.
                con.execute("DELETE FROM conversations_fts WHERE conversation_id=?", (dst_conversation_id,))
                self._copy_fts_rows(
                    con, src_conversation_id, dst_conversation_id,
                    title=title, now_ns=now_ns, update_last_modified=True,
                    max_step_idx=max_step_idx,
                )
                has_header = con.execute(
                    "SELECT 1 FROM conversations_fts WHERE conversation_id=? AND chunk_index=-1 LIMIT 1",
                    (dst_conversation_id,),
                ).fetchone()
                if has_header is None:
                    self._insert_fts_header(
                        con, dst_conversation_id, title=title,
                        workspace=ws_name or proj_name, project=proj_name,
                        now_ns=now_ns, step_count=actual_steps,
                    )
                else:
                    con.execute(
                        "UPDATE conversations_fts SET title=?, step_count=?, last_modified_time=?, "
                        "last_step_created_at=?, archived=0 WHERE conversation_id=? AND chunk_index=-1",
                        (title, actual_steps, now_ns, now_ns, dst_conversation_id),
                    )
            if self._table_exists(con, "conversation_parents"):
                con.execute(
                    "DELETE FROM conversation_parents WHERE conversation_id=?", (dst_conversation_id,)
                )
            con.commit()
            return True
        except sqlite3.Error:
            try:
                con.rollback()
            except sqlite3.Error:
                pass
            return False
        finally:
            con.close()

    def sync_conversation_title(self, conversation_id: str, title: str) -> bool:
        """Mirror a connector rename into Antigravity's summary and FTS rows."""
        con = self._write_summaries_connection()
        if con is None:
            return False
        try:
            updated = False
            if self._table_exists(con, "conversation_summaries"):
                cols = self._table_columns(con, "conversation_summaries")
                if "title" in cols:
                    cur = con.execute(
                        "UPDATE conversation_summaries SET title=? WHERE conversation_id=?",
                        (title, conversation_id),
                    )
                    if cur.rowcount:
                        updated = True
                    if "raw_summary" in cols:
                        try:
                            row = con.execute(
                                "SELECT raw_summary FROM conversation_summaries WHERE conversation_id=?",
                                (conversation_id,),
                            ).fetchone()
                            if row is not None and isinstance(row[0], (bytes, bytearray)) and row[0]:
                                raw_bytes = bytes(row[0])
                                existing_f15: Optional[bytes] = None
                                for fn, wt, val in _pb_fields(raw_bytes):
                                    if fn == 15 and wt == 2:
                                        existing_f15 = bytes(val)
                                        break
                                nested = self._pb_title_submessage(existing_f15, title)
                                new_raw = self._pb_replace_fields(raw_bytes, {15: [(2, nested)]})
                                con.execute(
                                    "UPDATE conversation_summaries SET raw_summary=? WHERE conversation_id=?",
                                    (new_raw, conversation_id),
                                )
                        except sqlite3.Error:
                            pass
            if self._table_exists(con, "conversations_fts"):
                try:
                    cur = con.execute(
                        "UPDATE conversations_fts SET title=? WHERE conversation_id=? AND chunk_index=-1",
                        (title, conversation_id),
                    )
                    if cur.rowcount:
                        updated = True
                    else:
                        cur2 = con.execute(
                            "UPDATE conversations_fts SET title=? WHERE conversation_id=?",
                            (title, conversation_id),
                        )
                        if cur2.rowcount:
                            updated = True
                except sqlite3.Error:
                    pass
            con.commit()
            return updated
        except sqlite3.Error:
            try:
                con.rollback()
            except sqlite3.Error:
                pass
            return False
        finally:
            con.close()

    def step_count(self, conversation_id: str) -> Optional[int]:
        path = self._db_path(conversation_id)
        if not os.path.exists(path):
            return None
        try:
            con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=1.0)
            try:
                con.execute("PRAGMA query_only=ON")
                row = con.execute("SELECT COUNT(*) FROM steps").fetchone()
                return int(row[0]) if row else None
            finally:
                con.close()
        except sqlite3.Error:
            return None

    def _rewrite_trajectory_blob(self, con: sqlite3.Connection, cutoff: int,
                                 last_user_idx: int = -1) -> None:
        """Trim step-indexed metadata inside trajectory_metadata_blob."""
        cols = self._table_columns(con, "trajectory_metadata_blob")
        if "data" not in cols:
            return
        try:
            rows = con.execute("SELECT id, data FROM trajectory_metadata_blob").fetchall()
        except sqlite3.Error:
            return
        for blob_id, blob in rows:
            if not isinstance(blob, (bytes, bytearray)) or not blob:
                continue
            try:
                changed = False
                replacements: Dict[int, List[Tuple[int, Any]]] = {}
                for fn, wt, val in _pb_fields(bytes(blob)):
                    if fn == 16 and wt == 0:
                        if int(val) >= cutoff:
                            replacements[16] = [(0, max(0, last_user_idx))]
                            changed = True
                if changed:
                    new_blob = self._pb_replace_fields(bytes(blob), replacements)
                    con.execute(
                        "UPDATE trajectory_metadata_blob SET data=? WHERE id=?",
                        (new_blob, blob_id),
                    )
            except Exception:
                continue

    def _sync_summaries_after_revert(
        self,
        conversation_id: str,
        cutoff: int,
        *,
        now_ms: Optional[int] = None,
        last_user_idx: int = -1,
    ) -> int:
        """Update summary/FTS rows after pruning steps ``idx >= cutoff``."""
        remaining = self.step_count(conversation_id)
        if remaining is None:
            remaining = cutoff
        con = self._write_summaries_connection()
        if con is None:
            return remaining
        try:
            now_iso = self._iso_now() if now_ms is None else datetime.fromtimestamp(
                now_ms / 1000.0, tz=timezone.utc
            ).strftime("%Y-%m-%d %H:%M:%S.%f000+00:00")
            now_ns = int((now_ms if now_ms is not None else time.time() * 1000) * 1_000_000)
            if self._table_exists(con, "conversation_summaries"):
                cols = self._table_columns(con, "conversation_summaries")
                if "step_count" in cols:
                    sets = ["step_count=?"]
                    params: List[Any] = [remaining]
                    if "last_modified_time" in cols:
                        sets.append("last_modified_time=?")
                        params.append(now_iso)
                    if "last_user_input_step_index" in cols:
                        sets.append(
                            "last_user_input_step_index = CASE WHEN last_user_input_step_index >= ? "
                            "THEN ? ELSE last_user_input_step_index END"
                        )
                        params.extend([cutoff, last_user_idx])
                    params.append(conversation_id)
                    con.execute(
                        f"UPDATE conversation_summaries SET {', '.join(sets)} WHERE conversation_id=?",
                        params,
                    )
                    if "raw_summary" in cols:
                        try:
                            row = con.execute(
                                "SELECT raw_summary FROM conversation_summaries WHERE conversation_id=?",
                                (conversation_id,),
                            ).fetchone()
                            if row is not None and isinstance(row[0], (bytes, bytearray)) and row[0]:
                                raw_bytes = bytes(row[0])
                                raw_repl: Dict[int, Sequence[Tuple[int, Any]]] = {
                                    2: [(0, remaining)],
                                }
                                for fn, wt, val in _pb_fields(raw_bytes):
                                    if fn == 16 and wt == 0 and int(val) >= cutoff:
                                        raw_repl[16] = [(0, max(0, last_user_idx))]
                                new_raw = self._pb_replace_fields(raw_bytes, raw_repl)
                                con.execute(
                                    "UPDATE conversation_summaries SET raw_summary=? WHERE conversation_id=?",
                                    (new_raw, conversation_id),
                                )
                        except sqlite3.Error:
                            pass
            if self._table_exists(con, "conversations_fts"):
                # No step row >= cutoff may remain searchable.
                con.execute(
                    "DELETE FROM conversations_fts WHERE conversation_id=? AND chunk_index >= 0 "
                    "AND (chunk_last_step >= ? OR chunk_first_step >= ?)",
                    (conversation_id, cutoff, cutoff),
                )
                con.execute(
                    "UPDATE conversations_fts SET step_count=?, last_modified_time=?, "
                    "last_step_created_at=? WHERE conversation_id=? AND chunk_index=-1",
                    (remaining, now_ns, now_ns, conversation_id),
                )
            con.commit()
            return remaining
        except sqlite3.Error:
            try:
                con.rollback()
            except sqlite3.Error:
                pass
            return remaining
        finally:
            con.close()

    def prune_conversation_steps(
        self,
        conversation_id: str,
        cutoff_idx: int,
        *,
        backup: bool = True,
    ) -> Dict[str, Any]:
        """Physically delete all steps ``idx >= cutoff_idx`` and sync indexes.

        Mirrors OpenCode's revert commit: the boundary message itself and every
        later row disappear so the next prompt continues from that point.  WAL
        is checkpointed and the summaries/FTS/trajectory-metadata rows are
        updated in the same operation.  Returns counts for assertions/logs.
        """
        cutoff = int(cutoff_idx)
        path = self._db_path(conversation_id)
        result: Dict[str, Any] = {
            "ok": False, "cutoff": cutoff, "deleted_steps": 0, "remaining_steps": 0,
            "backup": None,
        }
        if not os.path.exists(path):
            return result
        if backup:
            # Only the fork DB is mutated by revert; a cheap snapshot of the
            # small tested conversations protects against malformed callers.
            try:
                size = os.path.getsize(path)
                if size <= 64 * 1024 * 1024:
                    stamp = int(time.time())
                    bak = f"{path}.bak_revert_{stamp}"
                    src = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=2.0)
                    dst = sqlite3.connect(bak, timeout=2.0)
                    src.backup(dst)
                    dst.close(); src.close()
                    os.chmod(bak, 0o600)
                    result["backup"] = bak
            except sqlite3.Error:
                pass
        con: Optional[sqlite3.Connection] = None
        try:
            con = sqlite3.connect(path, timeout=5.0)
            con.execute("PRAGMA busy_timeout=5000")
            con.execute("BEGIN IMMEDIATE")
            for table in (
                "steps",
                "gen_metadata",
                "executor_metadata",
                "parent_references",
                "battle_mode_infos",
            ):
                cols = self._table_columns(con, table)
                if "idx" in cols:
                    cur = con.execute(f"DELETE FROM {table} WHERE idx >= ?", (cutoff,))
                    if table == "steps":
                        result["deleted_steps"] = max(0, int(cur.rowcount or 0))
            # Prune parent_references blobs that reference removed steps by
            # checking whether any payload byte mentions idx in decimal is not
            # reliable; leaving lingering references is safer than corrupting.
            row = con.execute("SELECT COUNT(*), COALESCE(MAX(idx), -1) FROM steps").fetchone()
            result["remaining_steps"] = int(row[0] or 0)
            result["max_idx"] = int(row[1] if row and row[1] is not None else -1)
            row_user = con.execute(
                "SELECT COALESCE(MAX(idx), -1) FROM steps WHERE step_type=?",
                (STEP_USER_MESSAGE,),
            ).fetchone()
            last_user_idx = int(row_user[0] if row_user and row_user[0] is not None else -1)
            result["last_user_idx"] = last_user_idx
            self._rewrite_trajectory_blob(con, cutoff, last_user_idx)
            try:
                con.execute("DELETE FROM sqlite_sequence WHERE name='steps'")
            except sqlite3.Error:
                pass
            con.commit()
            try:
                con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except sqlite3.Error:
                pass
            result["ok"] = True
        except sqlite3.Error as exc:
            if con is not None:
                try:
                    con.rollback()
                except sqlite3.Error:
                    pass
            result["error"] = str(exc)
            return result
        finally:
            if con is not None:
                con.close()
        try:
            result["remaining_steps"] = self._sync_summaries_after_revert(
                conversation_id, cutoff, last_user_idx=int(result.get("last_user_idx", -1))
            )
        except Exception:
            pass
        return result

    def steps(self, conversation_id: str) -> List[Tuple[int, int, int, bytes]]:
        """(idx, step_type, status, payload) for one conversation."""
        return [(r[0], r[1], r[2], r[3])
                for r in self._step_rows(conversation_id)]

    def signature(self, conversation_id: str) -> Optional[Tuple[int, int, str]]:
        """A cheap fingerprint of a conversation's transcript.

        A revert does not only append: `agy-full` rewrites the database, so old
        steps disappear and new ones take their place. `(COUNT(*), MAX(idx))`
        alone misses a rewrite that keeps the same shape — replacing one step
        with another leaves both numbers identical, and the App would keep
        showing the abandoned path. So the fingerprint also digests the newest
        few payloads, which is where a revert always shows.
        """
        path = self._db_path(conversation_id)
        if not os.path.exists(path):
            return None
        try:
            con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=1.0)
            try:
                con.execute("PRAGMA query_only=ON")
                row = con.execute(
                    "SELECT COUNT(*), COALESCE(MAX(idx), 0), COALESCE(SUM(status), 0) FROM steps"
                ).fetchone()
                tail = con.execute(
                    "SELECT idx, step_type, status, length(step_payload), "
                    "substr(step_payload, 1, 96) FROM steps "
                    "ORDER BY idx DESC LIMIT 8"
                ).fetchall()
            finally:
                con.close()
        except sqlite3.Error:
            return None
        if not row:
            return None
        digest = hashlib.sha1(
            repr((int(row[2]), tail)).encode("utf-8", "replace")
        ).hexdigest()[:16]
        return (int(row[0]), int(row[1]), digest)

    def _step_rows(self, conversation_id: str,
                   dialogue_limit: Optional[int] = None) -> List[Tuple[int, int, int, bytes, bytes, bytes]]:
        """(idx, step_type, status, payload, metadata, error_details) in insertion order.

        `metadata` carries the step's own timestamp. Without it every message
        got `now_ms()` and the App had no way to order the transcript — the
        whole list arrived with one identical `time.created`.
        """
        path = self._db_path(conversation_id)
        if not os.path.exists(path):
            return []
        try:
            con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=1.0)
            try:
                con.execute("PRAGMA query_only=ON")
                if dialogue_limit is not None:
                    rows = con.execute(
                        "SELECT idx, step_type, status, step_payload, metadata, error_details "
                        "FROM steps WHERE step_type IN (?, ?) ORDER BY idx LIMIT ?",
                        (STEP_USER_MESSAGE, STEP_AGENT_TEXT, int(dialogue_limit)),
                    ).fetchall()
                else:
                    rows = con.execute(
                        "SELECT idx, step_type, status, step_payload, metadata, error_details "
                        "FROM steps ORDER BY idx"
                    ).fetchall()
            finally:
                con.close()
        except sqlite3.Error:
            return []
        return [(r[0], r[1], r[2], r[3] or b"", r[4] or b"", r[5] or b"") for r in rows]

    def early_turns(self, conversation_id: str, max_rows: int = 32) -> List[Dict[str, Any]]:
        """Fast bounded turn slice for meaningful-title extraction."""
        return self._turns_from_rows(
            self._step_rows(conversation_id, dialogue_limit=max_rows),
            include_tools=False,
        )

    def _turns_from_rows(
        self,
        rows: List[Tuple[Any, ...]],
        include_tools: bool = False,
    ) -> List[Dict[str, Any]]:
        """Project raw DB rows onto dialogue turns and (when requested) tool calls."""
        out: List[Dict[str, Any]] = []
        for row in rows:
            out.extend(self._turns_from_row(row, include_tools=include_tools))
        return out

    def _turns_from_rows_incremental(
        self,
        conversation_id: str,
        rows: List[Tuple[Any, ...]],
    ) -> List[Dict[str, Any]]:
        """Like ``_turns_from_rows(..., include_tools=True)`` but reuses parsed
        turns for unchanged step rows from the previous snapshot of this
        conversation.

        Only rows whose content/status/metadata changed (or were appended) are
        parsed. This keeps the watcher cheap for a streaming session where the
        DB grows by a few rows every couple of seconds.
        """
        cache = self._row_turn_cache.get(conversation_id)
        if cache is None:
            cache = {}
            self._row_turn_cache[conversation_id] = cache
        out: List[Dict[str, Any]] = []
        seen_keys = set()
        for row in rows:
            idx, step_type, status, payload, metadata = row[0], row[1], row[2], row[3], row[4]
            error_details = row[5] if len(row) > 5 else b""
            key = (
                idx, step_type, status,
                len(payload or b""), hashlib.blake2b(payload or b"", digest_size=8).digest(),
                len(metadata or b""), hashlib.blake2b(metadata or b"", digest_size=8).digest(),
                len(error_details or b""), hashlib.blake2b(error_details or b"", digest_size=8).digest(),
            )
            seen_keys.add(key)
            turns = cache.get(key)
            if turns is None:
                turns = self._turns_from_row(row, include_tools=True)
                cache[key] = turns
            out.extend(turns)
        # Drop entries for rows that disappeared (revert/rewrite).
        if len(cache) > len(seen_keys):
            for stale in list(cache):
                if stale not in seen_keys:
                    cache.pop(stale, None)
        # Bound the per-conversation row cache alongside the snapshot budget.
        if len(cache) > 50000:
            for stale in list(cache)[: max(1, len(cache) // 4)]:
                cache.pop(stale, None)
        return out

    def _turns_from_row(
        self,
        row: Tuple[Any, ...],
        include_tools: bool = False,
    ) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        idx, step_type, status, payload, metadata = row[0], row[1], row[2], row[3], row[4]
        error_details = row[5] if len(row) > 5 else b""
        if step_type == STEP_TOOL_CALL and include_tools:
            tool = _tool_from_payload(payload, error_details, status, idx)
            if tool is None:
                return out
            out.append({
                "idx": idx,
                "role": "tool",
                "text": "",
                "tool": tool,
                "status": status,
                "error": tool["state_status"] == "error",
                "time_ms": step_timestamp_ms(metadata, idx),
            })
            return out
        if step_type not in (STEP_USER_MESSAGE, STEP_AGENT_TEXT):
            return out
        if step_type == STEP_AGENT_TEXT:
            exact_agent = _agent_text_from_payload(payload)
            if exact_agent is not None:
                text = exact_agent
            else:
                text = self._message_text(payload)
        else:
            exact_user = _user_text_from_payload(payload)
            text = exact_user if exact_user is not None else self._message_text(payload)
        if not text:
            return out
        # A tool call is framing; only real prose becomes a message.
        if step_type == STEP_AGENT_TEXT and not _is_dialogue(text):
            return out
        out.append({
            "idx": idx,
            "role": "user" if step_type == STEP_USER_MESSAGE else "assistant",
            "text": text,
            "status": status,
            "error": status == STATUS_ERROR,
            "time_ms": step_timestamp_ms(metadata, idx),
        })
        return out

    @staticmethod
    def _step_requests_tool_call(payload: bytes) -> bool:
        """Return True if a `STEP_AGENT_TEXT` protobuf payload embeds `call_<digits>`."""
        if not payload:
            return False
        for _, text in _protobuf_strings(payload):
            if re.search(r"\bcall_\d{6,}\b", text):
                return True
        return False

    def step_snapshot(self, conversation_id: str) -> Optional[Dict[str, Any]]:
        """Return step metrics and extracted turns from one read-only snapshot."""
        if not self.exists(conversation_id):
            return None
        sig = self.signature(conversation_id)
        if sig is not None:
            with self._cache_lock:
                cached = self._snapshot_cache.get(conversation_id)
                if cached is not None and cached[0] == sig:
                    c = cached[1]
                    return {
                        "signature": c["signature"],
                        "max_idx": c["max_idx"],
                        "row_count": c["row_count"],
                        "last_step_type": c["last_step_type"],
                        "active_steps": c["active_steps"],
                        "expects_followup": c["expects_followup"],
                        "turns": [dict(t) for t in c["items"] if t.get("role") != "tool"],
                        "items": [dict(t) for t in c["items"]],
                    }
        rows = self._step_rows(conversation_id)
        max_idx = rows[-1][0] if rows else -1
        last_step_type = rows[-1][1] if rows else None
        active_steps = sum(1 for row in rows if row[2] in _STEP_ACTIVE_STATUSES)
        expects_followup = active_steps > 0
        if not expects_followup and rows:
            for row in reversed(rows):
                _, r_type, r_status, r_payload, _, r_err = row
                if r_type not in (STEP_USER_MESSAGE, STEP_AGENT_TEXT, STEP_TOOL_CALL):
                    continue
                if r_err:
                    expects_followup = False
                elif r_status in _STEP_ACTIVE_STATUSES:
                    expects_followup = True
                elif r_type in (STEP_USER_MESSAGE, STEP_TOOL_CALL):
                    expects_followup = True
                elif r_type == STEP_AGENT_TEXT and self._step_requests_tool_call(r_payload):
                    expects_followup = True
                break
        snap_items = self._turns_from_rows_incremental(conversation_id, rows)
        cached_items = tuple(snap_items)
        result = {
            "signature": sig,
            "max_idx": max_idx,
            "row_count": len(rows),
            "last_step_type": last_step_type,
            "active_steps": active_steps,
            "expects_followup": expects_followup,
            "items": cached_items,
        }
        if sig is not None:
            approx_bytes = len(cached_items) * 512
            for item in cached_items:
                approx_bytes += len(item.get("text") or "") * 2
                tool = item.get("tool")
                if isinstance(tool, dict):
                    approx_bytes += len(tool.get("output") or "") * 2
                    approx_bytes += len(str(tool.get("input") or "")) * 2
            with self._cache_lock:
                old = self._snapshot_cache.get(conversation_id)
                if old is not None:
                    self._snapshot_bytes = max(0, self._snapshot_bytes - int(old[1].get("_approx_bytes", 0)))
                cached_payload = dict(result)
                cached_payload["_approx_bytes"] = approx_bytes
                self._snapshot_cache[conversation_id] = (sig, cached_payload)
                self._snapshot_bytes += approx_bytes
                if conversation_id in self._snapshot_order:
                    self._snapshot_order.remove(conversation_id)
                self._snapshot_order.append(conversation_id)
                while (len(self._snapshot_order) > self._snapshot_max_entries
                       or (self._snapshot_bytes > self._snapshot_max_bytes and len(self._snapshot_order) > 1)):
                    evict_cid = self._snapshot_order.pop(0)
                    evicted = self._snapshot_cache.pop(evict_cid, None)
                    self._row_turn_cache.pop(evict_cid, None)
                    if evicted is not None:
                        self._snapshot_bytes = max(0, self._snapshot_bytes - int(evicted[1].get("_approx_bytes", 0)))
        return {
            "signature": sig,
            "max_idx": max_idx,
            "row_count": len(rows),
            "last_step_type": last_step_type,
            "active_steps": active_steps,
            "expects_followup": expects_followup,
            "turns": [dict(t) for t in snap_items if t.get("role") != "tool"],
            "items": [dict(t) for t in snap_items],
        }

    def turns(self, conversation_id: str, include_tools: bool = False) -> List[Dict[str, Any]]:
        """User and agent turns (and optionally tool calls), in order, as plain dicts."""
        snap = self.step_snapshot(conversation_id)
        if snap is None:
            return []
        return snap["items"] if include_tools else snap["turns"]

    @staticmethod
    def _message_text(payload: bytes) -> str:
        # Walking the protobuf structure is exact; heuristics are the fallback
        # for a blob that is not a well-formed message.
        exact = _message_from_protobuf(payload)
        if exact:
            return _clean(exact)

        raw = _readable(payload)
        if not raw:
            return ""
        cleaned = _strip_framing_tokens(raw)
        chunks = [c.strip() for c in re.split(r"[\x00-\x1f]+", cleaned)]
        chunks = [c for c in chunks
                  if len(c) >= 12 and re.search(r"[A-Za-z\u00c0-\u024f]{3}", c)]
        if not chunks:
            return _clean(_longest_readable_run(raw))
        candidate = _clean(max(chunks, key=len))
        candidate = re.sub(r"^[^\w\"'(\[{]{1,3}", "", candidate)
        return candidate.strip()

    def first_user_message(self, conversation_id: str) -> str:
        for turn in self.turns(conversation_id):
            if turn["role"] == "user":
                return turn["text"]
        return ""

    def fork_conversation_db(
        self,
        src_conversation_id: str,
        dst_conversation_id: str,
        max_step_idx: Optional[int] = None,
    ) -> bool:
        """Clone an Antigravity SQLite conversation DB read-only via backup API.

        When ``max_step_idx`` is provided, all step-indexed rows with
        ``idx >= max_step_idx`` are pruned from the clone, leaving the original
        database completely untouched.
        """
        src_db = self._db_path(src_conversation_id)
        if not os.path.exists(src_db):
            return False
        os.makedirs(self.conv_dir, exist_ok=True)
        dst_db = self._db_path(dst_conversation_id)

        fd, tmp_name = tempfile.mkstemp(prefix=".fork-", suffix=".db", dir=str(self.conv_dir))
        os.close(fd)
        src_con: Optional[sqlite3.Connection] = None
        dst_con: Optional[sqlite3.Connection] = None
        try:
            src_con = sqlite3.connect(f"file:{src_db}?mode=ro", uri=True, timeout=2.0)
            dst_con = sqlite3.connect(tmp_name, timeout=2.0)
            src_con.backup(dst_con)
            if max_step_idx is not None:
                cutoff = int(max_step_idx)
                for table in (
                    "steps",
                    "gen_metadata",
                    "executor_metadata",
                    "parent_references",
                    "battle_mode_infos",
                ):
                    cols = [r[1] for r in dst_con.execute(f"PRAGMA table_info({table})").fetchall()]
                    if "idx" in cols:
                        dst_con.execute(f"DELETE FROM {table} WHERE idx >= ?", (cutoff,))
            meta_cols = [r[1] for r in dst_con.execute("PRAGMA table_info(trajectory_meta)").fetchall()]
            if "cascade_id" in meta_cols:
                if "trajectory_id" in meta_cols:
                    dst_con.execute(
                        "UPDATE trajectory_meta SET cascade_id = ?, trajectory_id = ?",
                        (dst_conversation_id, str(uuid.uuid4())),
                    )
                else:
                    dst_con.execute(
                        "UPDATE trajectory_meta SET cascade_id = ?",
                        (dst_conversation_id,),
                    )
            if len(src_conversation_id) == len(dst_conversation_id) == 36:
                try:
                    blob_rows = dst_con.execute("SELECT id, data FROM trajectory_metadata_blob").fetchall()
                    src_b = src_conversation_id.encode("ascii")
                    dst_b = dst_conversation_id.encode("ascii")
                    for bid, bdata in blob_rows:
                        if isinstance(bdata, (bytes, bytearray)) and src_b in bdata:
                            dst_con.execute(
                                "UPDATE trajectory_metadata_blob SET data = ? WHERE id = ?",
                                (bytes(bdata).replace(src_b, dst_b), bid),
                            )
                except sqlite3.Error:
                    pass
            dst_con.commit()
            dst_con.close()
            dst_con = None
            src_con.close()
            src_con = None
            os.chmod(tmp_name, 0o600)
            os.replace(tmp_name, dst_db)
            return True
        except Exception:
            if dst_con is not None:
                dst_con.close()
            if src_con is not None:
                src_con.close()
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
