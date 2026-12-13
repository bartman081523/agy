#!/usr/bin/env python3
"""
opencode_go_proxy.py — local bridge: OpenCode Go ⇄ Gemini-native API for agy.

Why: the upstream Antigravity CLI only speaks Gemini's native protocol
(`POST /v1beta/models/<model>:streamGenerateContent?alt=sse`). An
OpenAI-compatible /v1/chat/completions endpoint is rejected and the CLI falls
back to "Gemini 3.8 Flash". This proxy translates in both directions and adds
the two headers the Go gateway requires (non-browser UA, x-opencode-session).

Provides:
  GET  /v1beta/models
  POST /v1beta/models/<model>:generateContent
  POST /v1beta/models/<model>:streamGenerateContent?alt=sse
  POST /v1beta/models/<model>:countTokens
  POST /v1/chat/completions            (raw passthrough, OpenAI clients)

Auth: reads the freshest OAuth token from OpenCode's credential DB per request.

agy setup (per-run, does not touch global settings):
  env: GEMINI_API_KEY=local-proxy
       GOOGLE_GEMINI_BASE_URL=http://127.0.0.1:8849      # no /v1beta !
  --settings <repo>/agy-go-settings.json   (modelProvider=gemini + custom model)
  --model deepseek-v4.1-flash
"""
import argparse, json, os, re, sqlite3, sys, time, uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests

UPSTREAM = os.environ.get("OPENCODE_GO_UPSTREAM", "https://opencode.ai/inference/go/openai/v1")
DB = os.path.expanduser("~/.local/share/opencode/opencode.db")
UA = "opencode/1.5.8 (linux; x86_64)"
FALLBACK_MODEL = os.environ.get("OPENCODE_GO_FALLBACK_MODEL", "deepseek-v4.1-flash")
SESSION = str(uuid.uuid4())

# The agy CLI hardcodes auxiliary model names for internal helpers such as the
# web-search tool (`gemini-3.1-flash-lite-preview`). An OpenCode Go plan only
# serves the models it actually includes, so those requests would fail with
# HTTP 400 before ever reaching a model. We therefore resolve every requested
# model against the plan's real catalogue and silently fall back when needed.
MODEL_CATALOG_TTL = float(os.environ.get("OPENCODE_GO_CATALOG_TTL", "600"))
_MODEL_CATALOG = {"ts": 0.0, "ids": []}

HOP = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
       "te", "trailers", "transfer-encoding", "upgrade", "host", "content-length"}

FINISH = {"stop": "STOP", "length": "MAX_TOKENS", "tool_calls": "STOP",
          "content_filter": "SAFETY", "function_call": "STOP"}

# DeepSeek sometimes leaks its native tool-call markup or tokenizer control
# tokens into plain `content` instead of structured `tool_calls`, e.g.
#   <｜DSML｜ parameter name="justification" string="true">...</｜DSML｜ invoke>
#   <｜begin▁of▁sentence｜>
# If that reaches the CLI it is rendered verbatim and the turn stalls, so it is
# stripped here. Fullwidth pipe `｜` (U+FF5C) inside `<...>` only appears in
# DeepSeek special tokens; ASCII `|` is restricted to known token names so code
# snippets like `<|>` are never touched.
_KNOWN_ASCII_TOK = (
    r"DSML|begin[_\u2581]of[_\u2581]sentence|end[_\u2581]of[_\u2581]sentence|"
    r"endoftext|im_start|im_end|tool[_\u2581a-z]+"
)
_DSML_TAG_RE = re.compile(
    rf"(?:</?|\[)?\s*[|｜]\s*(?:DSML)\s*[|｜][^<>]*>"
    rf"|</?｜[^<>\n]{{1,64}}｜[^<>]*>"
    rf"|</?\|\s*(?:{_KNOWN_ASCII_TOK})\s*\|[^<>]*>",
    re.IGNORECASE,
)
_DSML_TAIL_RE = re.compile(
    rf"(?:</?|\[)?\s*[|｜]\s*(?:DSML)\s*[|｜][^<>]*$"
    rf"|</?｜[^<>\n]{{1,64}}｜[^<>]*$"
    rf"|</?\|\s*(?:{_KNOWN_ASCII_TOK})\s*\|[^<>]*$",
    re.IGNORECASE,
)
# an opener whose closing '>' has not arrived yet (streaming split)
_DSML_OPEN_RE = re.compile(
    rf"(?:</?|\[)?\s*[|｜]\s*DSML\s*[|｜]"
    rf"|</?｜[^<>\n]{{0,64}}$"
    rf"|</?\|\s*(?:{_KNOWN_ASCII_TOK})\b",
    re.IGNORECASE,
)
# an incomplete opener still being typed, e.g. '<', '<｜DS', '<｜begin', '<|DS'
_PARTIAL_OPEN_RE = re.compile(
    r"^(?:</?|\[)(?:\s*[|｜][^\n<>]{0,40})?$",
    re.IGNORECASE,
)
_STRAY_DELIM_RE = re.compile(r"^[\s>}\\]+$")


def fresh_token() -> str:
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=2)
    try:
        row = con.execute(
            "SELECT value FROM credential WHERE integration_id='opencode' AND active=1"
        ).fetchone()
    finally:
        con.close()
    if not row:
        raise RuntimeError("kein aktives opencode-Credential in der DB")
    return json.loads(row[0])["access"]


def _headers() -> dict:
    """Headers required by the OpenCode Go gateway."""
    return {
        "Authorization": f"Bearer {fresh_token()}",
        "Content-Type": "application/json",
        "User-Agent": UA,
        "x-opencode-session": SESSION,
        "Accept": "application/json",
    }


def plan_models(force: bool = False) -> list:
    """Return the model ids included in the current OpenCode Go plan.

    Cached for MODEL_CATALOG_TTL seconds. On any failure the cache is left
    untouched so callers can fall back to FALLBACK_MODEL.
    """
    now = time.time()
    if not force and _MODEL_CATALOG["ids"] and (now - _MODEL_CATALOG["ts"]) < MODEL_CATALOG_TTL:
        return _MODEL_CATALOG["ids"]
    try:
        r = requests.get(UPSTREAM + "/models", headers=_headers(), timeout=10)
        if r.status_code == 200:
            ids = [m.get("id") for m in (r.json().get("data") or []) if m.get("id")]
            if ids:
                _MODEL_CATALOG["ids"] = ids
                _MODEL_CATALOG["ts"] = now
                return ids
    except Exception:
        pass
    return _MODEL_CATALOG["ids"]


def resolve_model(model: str) -> str:
    """Map a requested model onto one that the plan actually serves.

    The plan is the authority, and so is the user's configured model. Internal
    helper model names hardcoded by the agy CLI (e.g.
    `gemini-3.1-flash-lite-preview` for the web-search summarizer) do not exist
    upstream — forwarding them verbatim yields HTTP 400. They are therefore
    redirected to the configured model instead, so that search runs on the same
    backend the conversation runs on.

    Resolution order:
      1. exact id (nothing to do)
      2. progressively shorter prefixes, for ids that only differ in suffixes
      3. FALLBACK_MODEL, which is the model the user configured for agy
    """
    requested = (model or "").strip()
    available = plan_models()
    if not available:
        # Catalogue unreachable: only the configured model is known to be valid,
        # so never let a CLI-internal helper name escape upstream.
        return FALLBACK_MODEL
    if requested in available:
        return requested

    # tolerate `models/foo` and provider-prefixed ids from other clients
    shortened = requested.split("/", 1)[-1]
    if shortened in available:
        return shortened

    # drop unknown suffixes (-preview, -lite, ...) when the stem really exists
    tokens = shortened.lower().replace("_", "-").split("-")
    for cut in range(len(tokens) - 1, 1, -1):
        prefix = "-".join(tokens[:cut])
        for candidate in available:
            if candidate.lower() == prefix:
                return candidate

    # everything else (CLI-internal helper models) runs on the user's model
    if FALLBACK_MODEL in available:
        return FALLBACK_MODEL
    return available[0] if available else FALLBACK_MODEL


_TYPE_MAP = {"STRING": "string", "NUMBER": "number", "INTEGER": "integer",
             "BOOLEAN": "boolean", "ARRAY": "array", "OBJECT": "object", "NULL": "null"}


def _norm_schema(node):
    """Lowercase Gemini JSON-schema types (INTEGER -> integer) recursively."""
    if isinstance(node, dict):
        out = {}
        for k, v in node.items():
            if k == "type" and isinstance(v, str):
                out[k] = _TYPE_MAP.get(v.upper(), v.lower())
            else:
                out[k] = _norm_schema(v)
        return out
    if isinstance(node, list):
        return [_norm_schema(x) for x in node]
    return node


def _coerce(value, schema):
    """Coerce model-provided argument values to the tool's declared JSON types."""
    if not isinstance(schema, dict):
        return value
    t = schema.get("type")

    t = t.lower() if isinstance(t, str) else ""
    if isinstance(value, str):
        if t == "integer":
            try:
                return int(float(value))
            except ValueError:
                return value
        if t == "number":
            try:
                return float(value)
            except ValueError:
                return value
        if t == "boolean":
            low = value.strip().lower()
            if low in ("true", "1", "yes"):
                return True
            if low in ("false", "0", "no"):
                return False
    if t == "object" and isinstance(value, dict):
        props = schema.get("properties") or {}
        return {k: _coerce(v, props.get(k, {})) for k, v in value.items()}
    if t == "array" and isinstance(value, list):
        return [_coerce(v, schema.get("items") or {}) for v in value]
    return value


# --------------------------------------------------------------------------
# DSML contamination guard
# --------------------------------------------------------------------------
def strip_dsml(text: str) -> str:
    """Remove DeepSeek's native tool-call markup from assistant prose.

    The model occasionally leaks `<｜DSML｜ parameter ...>` blocks into the
    visible text channel. Rendered as-is it derails the turn, so the markup is
    dropped while the surrounding prose is kept.
    """
    if not text or not isinstance(text, str):
        return text

    cleaned = _DSML_TAG_RE.sub("", text)

    # An opening tag may arrive without a closing tag (truncation): drop the
    # dangling fragment together with everything after it.
    cut = _DSML_TAIL_RE.search(cleaned)
    if cut:
        cleaned = cleaned[:cut.start()]

    if cleaned == text:
        return text
    # collapse the blank lines the removal typically leaves behind
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned).strip("\n")
    return cleaned


class _DSMLStreamFilter:
    """Incrementally drops DSML markup that is split across SSE deltas.

    A tag can be spread over several chunks, so a pending fragment is buffered
    until it is either completed (and dropped) or proven to be ordinary text
    (and flushed).
    """

    _MAX_PENDING = 128

    def __init__(self):
        self._pending = ""

    def feed(self, chunk: str) -> str:
        if not chunk:
            return ""
        buf = self._pending + chunk
        self._pending = ""

        out = _DSML_TAG_RE.sub("", buf)

        # An opener may still be unterminated ("<｜DSM", "<｜DSML｜ para"): hold
        # the fragment back until its '>' arrives, then drop it wholesale.
        opening = _DSML_OPEN_RE.search(out)
        if opening and ">" not in out[opening.start():] and len(out) - opening.start() <= self._MAX_PENDING:
            self._pending = out[opening.start():]
            return out[:opening.start()]

        # The very beginning of a tag may already be at the tail ("<", "<｜D").
        for start in range(max(0, len(out) - self._MAX_PENDING), len(out)):
            frag = out[start:]
            if frag[:1] in "<[" and _PARTIAL_OPEN_RE.match(frag):
                self._pending = frag
                return out[:start]

        return out

    def flush(self) -> str:
        pending, self._pending = self._pending, ""
        return pending



# --------------------------------------------------------------------------
# Gemini  ->  OpenAI (request)
# --------------------------------------------------------------------------
def _parts_text(parts) -> str:
    out = []
    for p in parts or []:
        if isinstance(p, dict):
            if "text" in p:
                out.append(str(p["text"]))
            elif "functionResponse" in p:
                fr = p["functionResponse"] or {}
                out.append(json.dumps(fr.get("response", {}), ensure_ascii=False))
    return "\n".join(t for t in out if t)


# --- media (vision) support -------------------------------------------------
# The CLI sends attached images and `read_file` results as Gemini `inlineData`
# parts ({"inlineData": {"mimeType", "data"}}). OpenAI-compatible gateways such
# as OpenCode Go expect `image_url` content parts carrying a data URL instead, so
# image parts are translated here; every other mime type becomes a text
# placeholder so the request never breaks on unhandled media.
_MAX_INLINE_MEDIA_BYTES = int(os.environ.get("OPENCODE_GO_MAX_MEDIA_BYTES", str(20 * 1024 * 1024)))


def _readable_local_path(uri: str):
    """Resolve a file:// URI or plain path to an on-disk file, else None."""
    if not uri:
        return None
    path = uri[len("file://"):] if uri.startswith("file://") else uri
    try:
        if os.path.isfile(path) and os.path.getsize(path) <= _MAX_INLINE_MEDIA_BYTES:
            return path
    except OSError:
        return None
    return None


def _media_to_data_url(mime: str, data: str) -> str:
    return f"data:{mime};base64,{data.strip()}"


def _part_media(part):
    """Return (mime, data_url) for an image part, else None.

    Accepts both camelCase (Gemini REST) and snake_case spellings, inline bytes
    (`inlineData`) as well as `fileData` references (data URLs or local files).
    """
    if not isinstance(part, dict):
        return None

    blob = part.get("inlineData") or part.get("inline_data")
    if isinstance(blob, dict):
        mime = str(blob.get("mimeType") or blob.get("mime_type") or "image/png")
        data = blob.get("data")
        if isinstance(data, str) and data.strip():
            return mime, _media_to_data_url(mime, data)
        return mime, None

    fd = part.get("fileData") or part.get("file_data")
    if isinstance(fd, dict):
        mime = str(fd.get("mimeType") or fd.get("mime_type") or "image/png")
        uri = str(fd.get("fileUri") or fd.get("file_uri") or "")
        if uri.startswith("data:"):
            return mime, uri
        path = _readable_local_path(uri)
        if path:
            try:
                import base64 as _b64
                with open(path, "rb") as fh:
                    raw = fh.read(_MAX_INLINE_MEDIA_BYTES + 1)
                if 0 < len(raw) <= _MAX_INLINE_MEDIA_BYTES:
                    return mime, _media_to_data_url(mime, _b64.b64encode(raw).decode("ascii"))
            except OSError:
                pass
        return mime, None

    return None


def _is_image_mime(mime: str) -> bool:
    mime = (mime or "").lower()
    # Some clients send ``image`` without a subtype, or omit it entirely.
    return mime.startswith("image/") or mime in ("", "image")


def _openai_media_parts(parts):
    """Translate image parts into OpenAI `image_url` parts plus text placeholders."""
    media_parts = []
    skipped = []
    for p in parts or []:
        found = _part_media(p)
        if not found:
            continue
        mime, data_url = found
        if data_url and _is_image_mime(mime):
            media_parts.append({"type": "image_url", "image_url": {"url": data_url}})
        else:
            label = mime or "application/octet-stream"
            skipped.append(f"[attachment omitted: {label}]")
    return media_parts, skipped


def _has_media(parts) -> bool:
    return any(_part_media(p) is not None for p in parts or [] if isinstance(p, dict))


def describe_request(req: dict) -> str:
    """Compact structural summary of a Gemini request for OPENCODE_GO_TRACE.

    Media is reported as mime type plus byte size — never the payload itself —
    so a trace can show whether the CLI actually attached an image.
    """
    lines = []
    for i, content in enumerate(req.get("contents") or []):
        markers = []
        for p in ((content or {}).get("parts") or []):
            if not isinstance(p, dict):
                continue
            if "text" in p:
                markers.append(f"text({len(str(p['text']))}c)")
            elif "functionCall" in p:
                markers.append(f"call:{(p['functionCall'] or {}).get('name')}")
            elif "functionResponse" in p:
                fr = p["functionResponse"] or {}
                nested = _nested_media_parts(fr)
                extra = ""
                if nested:
                    extra = " nested=" + ",".join(
                        f"{m}" for m in (
                            (_part_media(n) or ("?", None))[0] for n in nested if _part_media(n)
                        )
                    )
                markers.append(f"tool_result:{(fr.get('name'))}{extra}")
            else:
                found = _part_media(p)
                if found:
                    mime, url = found
                    size = len(url) if url else 0
                    markers.append(f"media:{mime}({size}b)")
                else:
                    markers.append("part:" + ",".join(sorted(p.keys())))
        lines.append(f"  [{i}] {(content or {}).get('role')}: " + " ".join(markers))
    return "\n".join(lines)



def _nested_media_parts(fr: dict):
    """Collect media parts nested inside a functionResponse payload."""
    if not isinstance(fr, dict):
        return []
    found = []
    for source in (fr, fr.get("response") or {}):
        if not isinstance(source, dict):
            continue
        for key in ("parts", "content", "media", "attachments"):
            val = source.get(key)
            if isinstance(val, list):
                found.extend(val)
    return found


def estimate_tokens(req: dict) -> int:
    """Rough token estimate for `countTokens` from text only.

    Base64 image payloads must not be counted as text (~1 token per 4 chars),
    otherwise attaching one screenshot triggers needless context compaction.
    Huge payloads are costly to parse as well, so every covered image is
    charged a small fixed cost instead (roughly one image tile). Text-only
    requests keep the historical JSON-length estimate unchanged.
    """
    contents = req.get("contents") or []
    text_len = 0
    images = 0
    for content in contents:
        for p in ((content or {}).get("parts") or []):
            if not isinstance(p, dict):
                continue
            if "text" in p:
                text_len += len(str(p["text"]))
            elif _part_media(p) is not None:
                images += 1
    if not images:
        return max(1, len(json.dumps(contents)) // 4)
    return max(1, text_len // 4 + images * 258)


def _user_content(text: str, media_parts, placeholders):
    """Plain string when there is no media (keeps OpenAI text-only requests unchanged)."""
    if not media_parts and not placeholders:
        return text
    content = []
    if text:
        content.append({"type": "text", "text": text})
    for note in placeholders:
        content.append({"type": "text", "text": note})
    content.extend(media_parts)
    return content or text


def _strip_media_deep(obj, depth: int = 0):
    """Remove base64/media payloads from a nested tool-response structure.

    The bytes are forwarded separately as an image part; keeping them inside the
    JSON tool message as well would double the payload and the billed tokens.
    """
    if depth > 8:
        return obj
    if isinstance(obj, dict):
        found = _part_media(obj)
        if found:
            mime, data_url = found
            if data_url and _is_image_mime(mime):
                return {"media": mime}
            return {"media": mime, "note": f"[attachment omitted: {mime or 'binary'}]"}
        return {k: _strip_media_deep(v, depth + 1) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_strip_media_deep(v, depth + 1) for v in obj]
    return obj



def gemini_to_openai(req: dict) -> dict:
    """Translate Gemini contents into OpenAI messages, linking tool calls by name.

    Tool results arrive as `functionResponse` parts. The CLI normally wraps them
    in a `role: "user"` content, but `read_file` on a binary/image file comes
    back inside a `role: "model"` content next to the call, so both roles are
    handled: the assistant turn keeps its `tool_calls`, the result becomes a
    `tool` message with the matching id, and any media in the result (e.g. the
    picture behind a Read of an image) is forwarded as an `image_url` part in a
    following user turn — OpenAI tool messages are text-only.
    """
    messages = []
    sys_instr = req.get("systemInstruction") or req.get("system_instruction")
    if sys_instr:
        txt = _parts_text(sys_instr.get("parts"))
        if txt:
            messages.append({"role": "system", "content": txt})

    call_seq = 0
    call_ids_by_name = {}

    def _calls_of(parts):
        return [p["functionCall"] for p in parts
                if isinstance(p, dict) and "functionCall" in p]

    def _emit_tool_results(fn_resps):
        for p in fn_resps:
            fr = p.get("functionResponse") or {}
            name = fr.get("name", "tool")
            q = call_ids_by_name.get(name)
            tool_call_id = q.pop(0) if q else f"call_{name}_0"
            messages.append({
                "role": "tool",
                "tool_call_id": tool_call_id,
                "content": json.dumps(_strip_media_deep(fr.get("response", {})), ensure_ascii=False),
            })
            nested = _nested_media_parts(fr)
            if _has_media(nested):
                n_media, n_ph = _openai_media_parts(nested)
                if n_media or n_ph:
                    messages.append({
                        "role": "user",
                        "content": _user_content(f"Output of tool {name}:", n_media, n_ph),
                    })

    for content in req.get("contents", []) or []:
        role = (content.get("role") or "user").lower()
        parts = content.get("parts") or []
        fn_resps = [p for p in parts if isinstance(p, dict) and "functionResponse" in p]
        others = [p for p in parts if not (isinstance(p, dict) and "functionResponse" in p)]

        if role == "model":
            calls = _calls_of(others)
            plain = [p for p in others if not (isinstance(p, dict) and "functionCall" in p)]
            text = _parts_text(plain)
            if text or calls:
                msg = {"role": "assistant", "content": text or None}
                if calls:
                    tool_calls = []
                    for c in calls:
                        name = c.get("name", "tool")
                        call_id = f"call_{name}_{call_seq}"
                        call_seq += 1
                        call_ids_by_name.setdefault(name, []).append(call_id)
                        tool_calls.append({
                            "id": call_id,
                            "type": "function",
                            "function": {"name": name,
                                         "arguments": json.dumps(c.get("args", {}), ensure_ascii=False)},
                        })
                    msg["tool_calls"] = tool_calls
                messages.append(msg)
            _emit_tool_results(fn_resps)
            media_parts, placeholders = _openai_media_parts(plain)
            if media_parts or placeholders:
                messages.append({"role": "user", "content": _user_content("", media_parts, placeholders)})
            continue

        # user turn: tool results first (so they follow the assistant tool_calls),
        # then any plain text and images
        text = _parts_text(others)
        media_parts, placeholders = _openai_media_parts(others)
        _emit_tool_results(fn_resps)
        if text or media_parts or placeholders:
            messages.append({"role": "user", "content": _user_content(text, media_parts, placeholders)})
        elif not fn_resps:
            messages.append({"role": "user", "content": ""})

    payload = {"messages": messages}
    gen = req.get("generationConfig") or {}
    if gen.get("temperature") is not None:
        payload["temperature"] = gen["temperature"]
    if gen.get("maxOutputTokens") is not None:
        payload["max_tokens"] = gen["maxOutputTokens"]
    if gen.get("topP") is not None:
        payload["top_p"] = gen["topP"]

    tools = []
    schemas = {}
    for t in req.get("tools", []) or []:
        for fn in t.get("functionDeclarations", []) or []:
            name = fn.get("name", "tool")
            raw_params = (fn.get("parametersJsonSchema")
                          or fn.get("parameters")
                          or {"type": "object", "properties": {}})
            if isinstance(raw_params, str):
                try:
                    raw_params = json.loads(raw_params)
                except Exception:
                    raw_params = {"type": "object", "properties": {}}
            params = _norm_schema(raw_params)
            schemas[name] = params
            tools.append({"type": "function", "function": {
                "name": name,
                "description": fn.get("description", ""),
                "parameters": params,
            }})
    if tools:
        payload["tools"] = tools
        payload["tool_choice"] = "auto"
    return payload, schemas


# --------------------------------------------------------------------------
# OpenAI  ->  Gemini (response)
# --------------------------------------------------------------------------
def openai_to_gemini(resp: dict, model: str, schemas=None) -> dict:
    choice = (resp.get("choices") or [{}])[0]
    msg = choice.get("message") or {}
    parts = []
    text = strip_dsml(msg.get("content"))
    if text and not _STRAY_DELIM_RE.match(text):
        parts.append({"text": text})
    for tc in msg.get("tool_calls") or []:
        fn = tc.get("function") or {}
        name = fn.get("name", "tool")
        try:
            args = json.loads(fn.get("arguments") or "{}")
        except Exception:
            args = {"raw": fn.get("arguments")}
        args = _coerce(args, (schemas or {}).get(name, {}))
        parts.append({"functionCall": {"name": name, "args": args}})
    if not parts:
        parts = [{"text": ""}]
    usage = resp.get("usage") or {}
    return {
        "candidates": [{
            "content": {"parts": parts, "role": "model"},
            "finishReason": FINISH.get(choice.get("finish_reason") or "stop", "STOP"),
            "index": 0,
        }],
        "usageMetadata": {
            "promptTokenCount": usage.get("prompt_tokens", 0),
            "candidatesTokenCount": usage.get("completion_tokens", 0),
            "totalTokenCount": usage.get("total_tokens", 0),
        },
        "modelVersion": model,
    }


def sse(kind: str, payload: dict) -> bytes:
    return f"data: {json.dumps(payload, ensure_ascii=False)}\n\n".encode()


def chunk_write(wfile, data: bytes):
    """Write one HTTP/1.1 chunk (hex length + CRLF framed)."""
    wfile.write(b"%x\r\n" % len(data) + data + b"\r\n")
    wfile.flush()


def stream_gemini(upstream_resp, model: str, wfile, schemas=None):
    """Translate OpenAI SSE deltas into Gemini alt=sse events."""
    text_buf = []
    sent_text = False
    leading_noise = ""
    calls = {}
    finish = "STOP"
    dsml_filter = _DSMLStreamFilter()
    usage = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}

    def _emit_text(t: str):
        nonlocal sent_text, leading_noise
        if not t:
            return
        if not sent_text:
            cand = leading_noise + t
            if _STRAY_DELIM_RE.match(cand) and len(cand) <= 32:
                leading_noise = cand
                return
            leading_noise = ""
            t = cand
        sent_text = True
        chunk_write(wfile, sse("data", {
            "candidates": [{"content": {"parts": [{"text": t}],
                                        "role": "model"}, "index": 0}],
            "modelVersion": model,
        }))

    for raw in upstream_resp.iter_lines(decode_unicode=False):
        if not raw:
            continue
        line = raw.decode("utf-8", "replace") if isinstance(raw, (bytes, bytearray)) else raw
        if not line.startswith("data:"):
            continue
        data = line[5:].strip()
        if data == "[DONE]":
            break
        try:
            evt = json.loads(data)
        except Exception:
            continue
        if evt.get("usage"):
            usage = evt["usage"]
        for choice in evt.get("choices") or []:
            delta = choice.get("delta") or {}
            if delta.get("content"):
                text_buf.append(delta["content"])
                _emit_text(dsml_filter.feed(delta["content"]))
            for tc in delta.get("tool_calls") or []:
                idx = tc.get("index", 0)
                slot = calls.setdefault(idx, {"name": "", "args": ""})
                fn = tc.get("function") or {}
                if fn.get("name"):
                    slot["name"] = fn["name"]
                if fn.get("arguments"):
                    slot["args"] += fn["arguments"]
            if choice.get("finish_reason"):
                finish = FINISH.get(choice["finish_reason"], "STOP")
    if os.environ.get("OPENCODE_GO_DEBUG"):
        sys.stderr.write("[debug] raw tool args: " + json.dumps({k: v for k, v in calls.items()})[:500] + "\n")

    # release any text the DSML filter was still holding back (dropping stray delimiter-only noise)
    tail = dsml_filter.flush()
    if tail:
        _emit_text(tail)

    parts = []
    if text_buf and not sent_text:
        cleaned = strip_dsml("".join(text_buf))
        if cleaned and not _STRAY_DELIM_RE.match(cleaned):
            parts.append({"text": cleaned})
    for slot in calls.values():
        name = slot["name"] or "tool"
        try:
            args = json.loads(slot["args"] or "{}")
        except Exception:
            args = {"raw": slot["args"]}
        args = _coerce(args, (schemas or {}).get(name, {}))
        parts.append({"functionCall": {"name": name, "args": args}})
    if not parts:
        parts = [{"text": ""}]
    chunk_write(wfile, sse("data", {
        "candidates": [{"content": {"parts": parts, "role": "model"},
                        "finishReason": finish, "index": 0}],
        "usageMetadata": {
            "promptTokenCount": usage.get("prompt_tokens", 0),
            "candidatesTokenCount": usage.get("completion_tokens", 0),
            "totalTokenCount": usage.get("total_tokens", 0),
        },
        "modelVersion": model,
    }))


class Proxy(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        sys.stderr.write("[go-proxy] " + (fmt % args) + "\n")

    def _headers(self):
        return _headers()

    def _json(self, code: int, payload: dict):
        body = json.dumps(payload, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?")[0]
        if path.rstrip("/") in ("/v1beta/models", "/models"):
            ids = plan_models() or [FALLBACK_MODEL]
            return self._json(200, {"models": [{
                "name": f"models/{mid}",
                "displayName": mid,
                "description": "OpenCode Go via local bridge",
                "supportedGenerationMethods": ["generateContent", "streamGenerateContent", "countTokens"],
                "inputTokenLimit": 1000000,
                "outputTokenLimit": 65536,
            } for mid in ids]})
        return self._json(404, {"error": {"code": 404, "message": "unknown path"}})

    def do_POST(self):
        path = self.path.split("?")[0]
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length)

        # Gemini-native surface
        if path.startswith("/v1beta/models/"):
            rest = path[len("/v1beta/models/"):]
            if ":" in rest:
                model, method = rest.split(":", 1)
            else:
                model, method = rest, "generateContent"
            if method == "countTokens":
                try:
                    req = json.loads(body or b"{}")
                except Exception:
                    req = {}
                return self._json(200, {"totalTokens": estimate_tokens(req)})
            return self._gemini_call(model, method, body)

        # Raw OpenAI passthrough
        if path.startswith("/v1/chat"):
            return self._openai_passthrough(body)

        return self._json(404, {"error": {"code": 404, "message": "unknown path"}})

    def _openai_passthrough(self, body: bytes):
        """Raw OpenAI-compatible passthrough (SSE or JSON), always UTF-8 safe."""
        try:
            headers = self._headers()
        except RuntimeError as e:
            return self._json(401, {"error": {"code": 401, "message": str(e)}})
        headers["Content-Type"] = "application/json; charset=utf-8"

        # Same catalogue guard as the Gemini surface: never forward a model the
        # plan does not serve.
        try:
            client_req = json.loads(body or b"{}")
        except Exception:
            client_req = {}
        if isinstance(client_req, dict) and client_req.get("model"):
            resolved = resolve_model(client_req["model"])
            if resolved != client_req["model"]:
                sys.stderr.write(f"[go-proxy] model redirect: {client_req['model']} -> {resolved}\n")
                sys.stderr.flush()
            client_req["model"] = resolved
            body = json.dumps(client_req, ensure_ascii=False).encode("utf-8")

        accepts_sse = "text/event-stream" in (self.headers.get("Accept") or "")
        if accepts_sse:
            headers["Accept"] = "text/event-stream"
        try:
            r = requests.post(UPSTREAM + "/chat/completions", data=body, headers=headers,
                              stream=accepts_sse, timeout=600)
        except Exception as e:
            return self._json(502, {"error": {"message": str(e)}})
        if not accepts_sse:
            raw_text = r.content.decode("utf-8", "replace")
            try:
                parsed = json.loads(raw_text)
            except Exception:
                parsed = {"error": {"code": r.status_code, "message": raw_text[:400]}}
            return self._json(r.status_code, parsed)
        self.send_response(r.status_code)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        try:
            for raw in r.iter_lines(decode_unicode=False):
                if raw:
                    chunk_write(self.wfile, raw + b"\n\n")
        except (BrokenPipeError, ConnectionResetError):
            pass
        self.wfile.write(b"0\r\n\r\n")

    def _gemini_call(self, model: str, method: str, body: bytes):
        try:
            req = json.loads(body or b"{}")
        except Exception:
            return self._json(400, {"error": {"code": 400, "message": "invalid json"}})
        payload, schemas = gemini_to_openai(req)
        if os.environ.get("OPENCODE_GO_TRACE"):
            try:
                with open(os.environ["OPENCODE_GO_TRACE"], "a", encoding="utf-8") as tf:
                    tf.write(f"\n=== {method} {model} ===\n{describe_request(req)}\n")
                    tf.write("  -> openai roles: " + json.dumps([
                        (m.get("role"), type(m.get("content")).__name__) for m in payload["messages"]
                    ]) + "\n")
            except OSError:
                pass
        if os.environ.get("OPENCODE_GO_DEBUG"):
            roles = [(m.get("role"), (m.get("content") or "")[:60],
                      m.get("tool_calls") and [tc["function"]["name"] for tc in m["tool_calls"]],
                      m.get("tool_call_id")) for m in payload["messages"]]
            sys.stderr.write(f"[debug] {method} model={model} tools={len(payload.get('tools') or [])} msgs={roles}\n")
            if method == "streamGenerateContent":
                sys.stderr.write("[debug] run_command schema: " + json.dumps(schemas.get("run_command", {}))[:500] + "\n")
            sys.stderr.flush()
        resolved = resolve_model(model)
        if resolved != (model or ""):
            sys.stderr.write(f"[go-proxy] model redirect: {model or '<empty>'} -> {resolved}\n")
            sys.stderr.flush()
        payload["model"] = resolved
        streaming = method == "streamGenerateContent"
        if streaming:
            payload["stream"] = True

        try:
            headers = self._headers()
        except RuntimeError as e:
            return self._json(401, {"error": {"code": 401, "message": str(e)}})
        headers["Content-Type"] = "application/json; charset=utf-8"
        if streaming:
            headers["Accept"] = "text/event-stream"
        try:
            r = requests.post(UPSTREAM + ("/chat/completions"),
                              data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                              headers=headers, stream=streaming, timeout=600)
        except Exception as e:
            return self._json(502, {"error": {"code": 502, "message": str(e)}})

        if r.status_code != 200:
            return self._json(r.status_code, {
                "error": {"code": r.status_code, "message": r.text[:400]}}

            )
        if streaming:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            try:
                stream_gemini(r, payload["model"], self.wfile, schemas)
            except (BrokenPipeError, ConnectionResetError):
                pass
            self.wfile.write(b"0\r\n\r\n")
            return
        try:
            return self._json(200, openai_to_gemini(
                json.loads(r.content.decode("utf-8", "replace")), payload["model"], schemas))
        except Exception as e:
            return self._json(502, {"error": {"code": 502, "message": str(e)}})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8849)
    a = ap.parse_args()
    srv = ThreadingHTTPServer((a.host, a.port), Proxy)
    print(f"opencode-go proxy (Gemini adapter): http://{a.host}:{a.port} → {UPSTREAM}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
