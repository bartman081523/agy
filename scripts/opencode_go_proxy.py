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
import argparse, json, os, sqlite3, sys, time, uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests

UPSTREAM = os.environ.get("OPENCODE_GO_UPSTREAM", "https://opencode.ai/inference/go/openai/v1")
DB = os.path.expanduser("~/.local/share/opencode/opencode.db")
UA = "opencode/1.5.8 (linux; x86_64)"
FALLBACK_MODEL = "deepseek-v4.1-flash"
SESSION = str(uuid.uuid4())

HOP = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
       "te", "trailers", "transfer-encoding", "upgrade", "host", "content-length"}

FINISH = {"stop": "STOP", "length": "MAX_TOKENS", "tool_calls": "STOP",
          "content_filter": "SAFETY", "function_call": "STOP"}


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


def gemini_to_openai(req: dict) -> dict:
    """Translate Gemini contents into OpenAI messages, linking tool calls by name.

    Gemini sends tool results as `contents[{role: "user", parts: [{functionResponse: ...}]}]`
    (not role "function"), so they must be split out and given the tool_call_id of the
    matching assistant call — otherwise the model never sees the result and re-issues
    the same tool call in a loop.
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

    for content in req.get("contents", []) or []:
        role = (content.get("role") or "user").lower()
        parts = content.get("parts") or []

        if role == "model":
            calls = _calls_of(parts)
            text = _parts_text([p for p in parts if not (isinstance(p, dict) and "functionCall" in p)])
            msg = {"role": "assistant", "content": text or None}
            if calls:
                tool_calls = []
                for c in calls:
                    name = c.get("name", "tool")
                    call_id = f"call_{name}_{call_seq}"
                    call_seq += 1
                    call_ids_by_name[name] = call_id
                    tool_calls.append({
                        "id": call_id,
                        "type": "function",
                        "function": {"name": name,
                                     "arguments": json.dumps(c.get("args", {}), ensure_ascii=False)},
                    })
                msg["tool_calls"] = tool_calls
            messages.append(msg)
            continue

        # user turn: split function responses (Gemini) from plain text
        fn_resps = [p for p in parts if isinstance(p, dict) and "functionResponse" in p]
        text = _parts_text([p for p in parts if not (isinstance(p, dict) and "functionResponse" in p)])
        for p in fn_resps:
            fr = p.get("functionResponse") or {}
            name = fr.get("name", "tool")
            tool_call_id = call_ids_by_name.get(name) or f"call_{name}_0"
            messages.append({
                "role": "tool",
                "tool_call_id": tool_call_id,
                "content": json.dumps(fr.get("response", {}), ensure_ascii=False),
            })
        if text:
            messages.append({"role": "user", "content": text})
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
    if msg.get("content"):
        parts.append({"text": msg["content"]})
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
    calls = {}
    finish = "STOP"
    usage = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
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
                sent_text = True
                chunk_write(wfile, sse("data", {
                    "candidates": [{"content": {"parts": [{"text": delta["content"]}],
                                                "role": "model"}, "index": 0}],
                    "modelVersion": model,
                }))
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
    parts = []
    if text_buf and not sent_text:
        parts.append({"text": "".join(text_buf)})
    for slot in calls.values():
        name = slot["name"] or "tool"
        try:
            args = json.loads(slot["args"] or "{}")
        except Exception:
            args = {"raw": slot["args"]}
        args = _coerce(args, (schemas or {}).get(name, {}))
        parts.append({"functionCall": {"name": name, "args": args}})
    if not parts:
        parts = [{"text": ""}] if not sent_text else []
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
        return {
            "Authorization": f"Bearer {fresh_token()}",
            "Content-Type": "application/json",
            "User-Agent": UA,
            "x-opencode-session": SESSION,
            "Accept": "application/json",
        }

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
            return self._json(200, {"models": [{
                "name": f"models/{FALLBACK_MODEL}",
                "displayName": "DeepSeek V4.1 Flash 1017",
                "description": "OpenCode Go via local bridge",
                "supportedGenerationMethods": ["generateContent", "streamGenerateContent", "countTokens"],
                "inputTokenLimit": 1000000,
                "outputTokenLimit": 65536,
            }]})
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
                    text = json.dumps(req.get("contents", ""))
                except Exception:
                    text = ""
                return self._json(200, {"totalTokens": max(1, len(text) // 4)})
            return self._gemini_call(model, method, body)

        # Raw OpenAI passthrough
        if path.startswith("/v1/chat"):
            return self._openai_passthrough(body)

        return self._json(404, {"error": {"code": 404, "message": "unknown path"}})

    def _openai_passthrough(self, body: bytes):
        """Raw OpenAI-compatible passthrough (SSE or JSON), always UTF-8 safe."""
        headers = self._headers()
        headers["Content-Type"] = "application/json; charset=utf-8"
        accepts_sse = "text/event-stream" in (self.headers.get("Accept") or "")
        if accepts_sse:
            headers["Accept"] = "text/event-stream"
        try:
            r = requests.post(UPSTREAM + "/chat/completions", data=body, headers=headers,
                              stream=accepts_sse, timeout=600)
        except Exception as e:
            return self._json(502, {"error": {"message": str(e)}})
        if not accepts_sse:
            return self._json(r.status_code, json.loads(r.content.decode("utf-8", "replace")))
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
        if os.environ.get("OPENCODE_GO_DEBUG"):
            roles = [(m.get("role"), (m.get("content") or "")[:60],
                      m.get("tool_calls") and [tc["function"]["name"] for tc in m["tool_calls"]],
                      m.get("tool_call_id")) for m in payload["messages"]]
            sys.stderr.write(f"[debug] {method} model={model} tools={len(payload.get('tools') or [])} msgs={roles}\n")
            if method == "streamGenerateContent":
                sys.stderr.write("[debug] run_command schema: " + json.dumps(schemas.get("run_command", {}))[:500] + "\n")
            sys.stderr.flush()
        payload["model"] = model or FALLBACK_MODEL
        streaming = method == "streamGenerateContent"
        if streaming:
            payload["stream"] = True

        headers = self._headers()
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
