#!/usr/bin/env python3
"""
opencode_go_proxy.py — local OpenAI-compatible bridge to OpenCode Go.

Why: the Go gateway (https://opencode.ai/inference/go/openai/v1) requires
   - a non-browser User-Agent (Cloudflare 1010 otherwise)
   - header `x-opencode-session` (else HTTP 400 MissingSessionID)
agy's custom-provider support only sets OPENAI_BASE_URL / API key, so this
proxy injects both and always reads the freshest credential from the
OpenCode DB (the OAuth access token expires periodically).

Usage:
  python3 opencode_go_proxy.py [--port 8849]

Then in the agy account:
  provider  = custom
  base_url  = http://127.0.0.1:8849/v1
  model     = deepseek-v4.1-flash
"""
import argparse, json, os, sqlite3, sys, uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests

UPSTREAM = os.environ.get("OPENCODE_GO_UPSTREAM", "https://opencode.ai/inference/go/openai/v1")
DB = os.path.expanduser("~/.local/share/opencode/opencode.db")
UA = "opencode/1.5.8 (linux; x86_64)"
SESSION = str(uuid.uuid4())

HOP = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
       "te", "trailers", "transfer-encoding", "upgrade", "host", "content-length"}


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


class Proxy(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # leise
        sys.stderr.write("[go-proxy] " + (fmt % args) + "\n")

    def _proxy(self, method: str):
        path = self.path.split("?", 1)[0]
        # unify: /v1/chat/completions -> /chat/completions
        suffix = path[3:] if path.startswith("/v1") else path
        if not suffix.startswith("/chat") and not suffix.startswith("/models"):
            self.send_error(404, "nur /v1/chat/completions und /v1/models")
            return
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        headers = {
            "Authorization": f"Bearer {fresh_token()}",
            "Content-Type": self.headers.get("Content-Type", "application/json"),
            "User-Agent": UA,
            "x-opencode-session": SESSION,
            "Accept": self.headers.get("Accept", "application/json"),
        }
        try:
            r = requests.request(method, UPSTREAM + suffix, data=body, headers=headers,
                                 stream=True, timeout=600)
        except Exception as e:
            self.send_response(502)
            self.send_header("Content-Type", "application/json")
            payload = json.dumps({"error": {"type": "proxy", "message": str(e)}}).encode()
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        self.send_response(r.status_code)
        for k, v in r.headers.items():
            if k.lower() not in HOP:
                self.send_header(k, v)
        if "Content-Length" not in {k.title() for k in r.headers}:
            self.send_header("Transfer-Encoding", "chunked")
            chunked = True
        else:
            chunked = False
        self.end_headers()
        try:
            if chunked:
                for chunk in r.iter_content(chunk_size=None):
                    if chunk:
                        self.wfile.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
                        self.wfile.flush()
                self.wfile.write(b"0\r\n\r\n")
            else:
                for chunk in r.iter_content(chunk_size=None):
                    if chunk:
                        self.wfile.write(chunk)
                        self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_POST(self):
        self._proxy("POST")

    def do_GET(self):
        self._proxy("GET")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8849)
    a = ap.parse_args()
    srv = ThreadingHTTPServer((a.host, a.port), Proxy)
    print(f"opencode-go proxy: http://{a.host}:{a.port}/v1 → {UPSTREAM}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
