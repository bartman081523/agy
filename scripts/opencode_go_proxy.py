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
    messages = []
    sys_instr = req.get("systemInstruction") or req.get("system_instruction")
    if sys_instr:
        txt = _parts_text(sys_instr.get("parts"))
        if txt:
            messages.append({"role": "system", "content": txt})

    for content in req.get("contents", []) or []:
        role = (content.get("role") or "user").lower()
        parts = content.get("parts") or []
        text = _parts_text([p for p in parts if not (isinstance(p, dict) and "functionCall" in p)])
        calls = [p["functionCall"] for p in parts if isinstance(p, dict) and "functionCall" in p]
        if role == "model":
            msg = {"role": "assistant", "content": text or None}
            if calls:
                msg["tool_calls"] = [{
                    "id": f"call_{i}_{int(time.time())}",
                    "type": "function",
                    "function": {"name": c.get("name", "tool"),
                                 "arguments": json.dumps(c.get("args", {}), ensure_ascii=False)},
                } for i, c in enumerate(calls)]
            messages.append(msg)
        elif role == "function" or role == "tool":
            messages.append({"role": "tool", "tool_call_id": content.get("toolCallId", "call_0"),
                             "content": text})
        else:
            messages.append({"role": "user", "content": text})

    payload = {"messages": messages}
    gen = req.get("generationConfig") or {}
    if gen.get("temperature") is not None:
        payload["temperature"] = gen["temperature"]
    if gen.get("maxOutputTokens") is not None:
        payload["max_tokens"] = gen["maxOutputTokens"]
    if gen.get("topP") is not None:
        payload["top_p"] = gen["topP"]

    tools = []
    for t in req.get("tools", []) or []:
        for fn in t.get("functionDeclarations", []) or []:
            tools.append({"type": "function", "function": {
                "name": fn.get("name", "tool"),
                "description": fn.get("description", ""),
                "parameters": fn.get("parameters") or {"type": "object", "properties": {}},
            }})
    if tools:
        payload["tools"] = tools
        payload["tool_choice"] = "auto"
    return payload


# --------------------------------------------------------------------------
# OpenAI  ->  Gemini (response)
# --------------------------------------------------------------------------
def openai_to_gemini(resp: dict, model: str) -> dict:
    choice = (resp.get("choices") or [{}])[0]
    msg = choice.get("message") or {}
    parts = []
    if msg.get("content"):
        parts.append({"text": msg["content"]})
    for tc in msg.get("tool_calls") or []:
        fn = tc.get("function") or {}
        try:
            args = json.loads(fn.get("arguments") or "{}")
        except Exception:
            args = {"raw": fn.get("arguments")}
        parts.append({"functionCall": {"name": fn.get("name", "tool"), "args": args}})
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


def stream_gemini(upstream_resp, model: str, wfile):
    """Translate OpenAI SSE deltas into Gemini alt=sse events."""
    text_buf = []
    sent_text = False
    calls = {}
    finish = "STOP"
    usage = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
    for raw in upstream_resp.iter_lines(decode_unicode=True):
        if not raw or not raw.startswith("data:"):
            continue
        data = raw[5:].strip()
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
    parts = []
    if text_buf and not sent_text:
        parts.append({"text": "".join(text_buf)})
    for slot in calls.values():
        try:
            args = json.loads(slot["args"] or "{}")
        except Exception:
            args = {"raw": slot["args"]}
        parts.append({"functionCall": {"name": slot["name"] or "tool", "args": args}})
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

    def _gemini_call(self, model: str, method: str, body: bytes):
        try:
            req = json.loads(body or b"{}")
        except Exception:
            return self._json(400, {"error": {"code": 400, "message": "invalid json"}})
        payload = gemini_to_openai(req)
        payload["model"] = model or FALLBACK_MODEL
        streaming = method == "streamGenerateContent"
        if streaming:
            payload["stream"] = True

        headers = self._headers()
        if streaming:
            headers["Accept"] = "text/event-stream"
        try:
            r = requests.post(UPSTREAM + ("/chat/completions"),
                              data=json.dumps(payload), headers=headers,
                              stream=streaming, timeout=600)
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
                stream_gemini(r, payload["model"], self.wfile)
            except (BrokenPipeError, ConnectionResetError):
                pass
            self.wfile.write(b"0\r\n\r\n")
            return
        try:
            return self._json(200, openai_to_gemini(r.json(), payload["model"]))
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
