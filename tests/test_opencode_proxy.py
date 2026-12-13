"""Unit tests for the OpenCode-Go ⇄ Gemini adapter (scripts/opencode_go_proxy.py)."""
import importlib.util
import json
import os
import sys
import unittest

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_spec = importlib.util.spec_from_file_location(
    "opencode_go_proxy", os.path.join(_REPO, "scripts", "opencode_go_proxy.py"))
proxy = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(proxy)


class TestGeminiAdapter(unittest.TestCase):
    def test_request_translation(self):
        req = {
            "systemInstruction": {"parts": [{"text": "be brief"}]},
            "contents": [
                {"role": "user", "parts": [{"text": "hi"}]},
                {"role": "model", "parts": [{"text": "hello"}]},
                {"role": "user", "parts": [{"text": "again"}]},
            ],
            "generationConfig": {"maxOutputTokens": 16, "temperature": 0.2},
            "tools": [{"functionDeclarations": [
                {"name": "get_time", "description": "clock", "parameters": {"type": "object"}}]}],
        }
        out, _schemas = proxy.gemini_to_openai(req)
        self.assertEqual(out["messages"][0], {"role": "system", "content": "be brief"})
        self.assertEqual(out["messages"][1], {"role": "user", "content": "hi"})
        self.assertEqual(out["messages"][2], {"role": "assistant", "content": "hello"})
        self.assertEqual(out["max_tokens"], 16)
        self.assertEqual(out["temperature"], 0.2)
        self.assertEqual(out["tools"][0]["function"]["name"], "get_time")

    def test_response_translation_text(self):
        oa = {"choices": [{"message": {"role": "assistant", "content": "HELLO"},
                           "finish_reason": "stop"}],
              "usage": {"prompt_tokens": 3, "completion_tokens": 1, "total_tokens": 4}}
        g = proxy.openai_to_gemini(oa, "deepseek-v4.1-flash")
        self.assertEqual(g["candidates"][0]["content"]["parts"][0]["text"], "HELLO")
        self.assertEqual(g["candidates"][0]["finishReason"], "STOP")
        self.assertEqual(g["usageMetadata"]["totalTokenCount"], 4)

    def test_response_translation_tool_call(self):
        oa = {"choices": [{"message": {"role": "assistant", "content": None,
                                       "tool_calls": [{"id": "1", "type": "function",
                                                       "function": {"name": "get_time",
                                                                    "arguments": "{\"tz\":\"UTC\"}"}}]},
                           "finish_reason": "tool_calls"}]}
        g = proxy.openai_to_gemini(oa, "m")
        part = g["candidates"][0]["content"]["parts"][0]
        self.assertEqual(part["functionCall"]["name"], "get_time")
        self.assertEqual(part["functionCall"]["args"]["tz"], "UTC")

    def test_parameters_json_schema_and_function_response(self):
        """agy sends parametersJsonSchema; tool results arrive as role=user functionResponse."""
        req = {
            "contents": [
                {"role": "user", "parts": [{"text": "run it"}]},
                {"role": "model", "parts": [{"functionCall": {"name": "run_command",
                                                              "args": {"CommandLine": "echo hi"}}}]},
                {"role": "user", "parts": [{"functionResponse": {
                    "name": "run_command", "response": {"output": "hi", "exitCode": 0}}}]},
            ],
            "tools": [{"functionDeclarations": [{
                "name": "run_command",
                "parametersJsonSchema": {"type": "object", "properties": {
                    "CommandLine": {"type": "string"},
                    "WaitMsBeforeAsync": {"type": "integer"}}}}]}],
        }
        payload, schemas = proxy.gemini_to_openai(req)
        # schema travelled through, with types intact
        self.assertEqual(schemas["run_command"]["properties"]["WaitMsBeforeAsync"]["type"], "integer")
        # assistant tool call + matching tool result
        roles = [m["role"] for m in payload["messages"]]
        self.assertEqual(roles, ["user", "assistant", "tool"])
        call_id = payload["messages"][1]["tool_calls"][0]["id"]
        self.assertEqual(payload["messages"][2]["tool_call_id"], call_id)
        self.assertIn("hi", payload["messages"][2]["content"])

    def test_argument_type_coercion(self):
        schema = {"type": "object", "properties": {
            "WaitMsBeforeAsync": {"type": "integer"},
            "IsDaemon": {"type": "boolean"},
            "Ratio": {"type": "number"}}}
        out = proxy._coerce({"WaitMsBeforeAsync": "5000", "IsDaemon": "false", "Ratio": "0.5"}, schema)
        self.assertEqual(out, {"WaitMsBeforeAsync": 5000, "IsDaemon": False, "Ratio": 0.5})

    def test_stream_utf8_decoding(self):
        """SSE bytes must be decoded as UTF-8, never ISO-8859-1 (no 'prÃ¼fe')."""
        class FakeUpstream:
            encoding = None

            def iter_lines(self, decode_unicode=False):
                for payload in (
                    'data: {"choices":[{"delta":{"content":"Prüfe die Größe"}}]}',
                    "data: [DONE]",
                ):
                    yield payload.encode("utf-8")

        class FakeWFile:
            def __init__(self): self.buf = b""
            def write(self, b): self.buf += b
            def flush(self): pass

        w = FakeWFile()
        proxy.stream_gemini(FakeUpstream(), "m", w, {})
        text = w.buf.decode("utf-8", "replace")
        self.assertIn("Prüfe die Größe", text)
        self.assertNotIn("Ã", text)

    def test_models_endpoint_payload(self):
        # the model name agy validates against customModelsConfig
        self.assertEqual(proxy.FALLBACK_MODEL, "deepseek-v4.1-flash")


class TestModelResolution(unittest.TestCase):
    """CLI-internal helper models must never reach upstream (that yields HTTP 400)."""

    CATALOG = ["deepseek-v4.1-flash", "kimi-k3", "gemini-4-argon", "qwen3.8-flash"]

    def _with_catalog(self, catalog):
        original = proxy.plan_models
        proxy.plan_models = lambda force=False: list(catalog)
        self.addCleanup(lambda: setattr(proxy, "plan_models", original))

    def test_configured_model_is_passed_through(self):
        self._with_catalog(self.CATALOG)
        self.assertEqual(proxy.resolve_model("deepseek-v4.1-flash"), "deepseek-v4.1-flash")
        self.assertEqual(proxy.resolve_model("kimi-k3"), "kimi-k3")

    def test_web_search_helper_model_uses_configured_model(self):
        """`search_web` asks for gemini-3.1-flash-lite-preview; it must run on our model."""
        self._with_catalog(self.CATALOG)
        for requested in ("gemini-3.1-flash-lite-preview",
                          "models/gemini-3.1-flash-lite-preview",
                          "gemini-2.5-flash"):
            self.assertEqual(proxy.resolve_model(requested), proxy.FALLBACK_MODEL,
                             f"{requested} should fall back to the configured model")

    def test_unknown_model_never_leaks_upstream(self):
        self._with_catalog(self.CATALOG)
        for requested in ("", "gpt-5-mini", "totally-made-up"):
            self.assertIn(proxy.resolve_model(requested), self.CATALOG)

    def test_suffix_stripping_when_stem_exists(self):
        self._with_catalog(["glm-5.3", "deepseek-v4.1-flash"])
        self.assertEqual(proxy.resolve_model("glm-5.3-preview"), "glm-5.3")
        self.assertEqual(proxy.resolve_model("glm-5.3-lite"), "glm-5.3")

    def test_empty_catalog_still_yields_configured_model(self):
        self._with_catalog([])
        self.assertEqual(proxy.resolve_model("gemini-3.1-flash-lite-preview"),
                         proxy.FALLBACK_MODEL)


_F = "\uff5c"  # fullwidth vertical bar used by DeepSeek's DSML markup


class TestDSMLSanitizer(unittest.TestCase):
    """DSML tool markup must never reach the CLI as visible text.

    Regression for the ML4/riemann stall of 2026-11-30: the model leaked
    `<｜DSML｜ parameter ...>` into the text channel while auditing a PDF and the
    turn stopped rendering.
    """

    def test_strips_real_leak_from_session(self):
        leak = f"<{_F}DSML{_F} parameter>\n| Ein Treffer ist relevant: **Masullo**"
        out = proxy.strip_dsml(leak)
        self.assertNotIn("DSML", out)
        self.assertIn("Masullo", out)

    def test_strips_closing_tags_and_trailing_fragments(self):
        leak = (f'\n[{_F}DSML{_F} parameter name="justification" string="true">'
                f'Reviewing the PDFs.</{_F}DSML{_F} parameter>\n'
                f'</{_F}DSML{_F} invoke>\n</{_F}DSML{_F} calls>')
        self.assertEqual(proxy.strip_dsml(leak), "Reviewing the PDFs.")

    def test_keeps_ordinary_prose_untouched(self):
        for text in ("Normal text without markup.", "", "Vorher nachher"):
            self.assertEqual(proxy.strip_dsml(text), text)

    def test_tag_only_yields_empty(self):
        self.assertEqual(proxy.strip_dsml(f"<{_F}DSML{_F} parameter>"), "")

    def test_stream_filter_handles_split_deltas(self):
        """The tag arrives in pieces; the filter must still swallow it whole."""
        tag = f"<{_F}DSML{_F} parameter>"
        splits = {
            "three-way": [f"<{_F}DS", f"ML{_F} param", f"eter>\n| Relevant", " text"],
            "char-by-char": list(tag + "\n| Relevant"),
            "opener-then-text": [tag, "Hello world"],
        }
        for label, chunks in splits.items():
            filt = proxy._DSMLStreamFilter()
            out = "".join(filt.feed(c) for c in chunks) + filt.flush()
            self.assertNotIn("DSML", out, f"{label} leaked markup")
            self.assertIn("Relevant" if "way" in label or "char" in label else "Hello",
                          out, f"{label} dropped real text")

    def test_stream_filter_does_not_corrupt_plain_text(self):
        filt = proxy._DSMLStreamFilter()
        out = "".join(filt.feed(c) for c in ["Result: abc", "def", " ghi"]) + filt.flush()
        self.assertEqual(out, "Result: abcdef ghi")

    def test_strips_deepseek_bos_and_special_tokens(self):
        bos = f"<{_F}begin\u2581of\u2581sentence{_F}>## Heading"
        self.assertEqual(proxy.strip_dsml(bos), "## Heading")

        # Split across SSE deltas
        filt = proxy._DSMLStreamFilter()
        chunks = [f"<{_F}begin", f"\u2581of\u2581sentence", f"{_F}>", "## Heading"]
        out = "".join(filt.feed(c) for c in chunks) + filt.flush()
        self.assertEqual(out, "## Heading")

    def test_stray_delimiter_only_turns_become_empty_while_blockquotes_survive(self):
        class FakeUpstream:
            def __init__(self, contents, tool_calls=None):
                self._contents = contents
                self._tool_calls = tool_calls

            def iter_lines(self, decode_unicode=False):
                for c in self._contents:
                    yield ("data: " + json.dumps({"choices": [{"delta": {"content": c}}]})).encode("utf-8")
                if self._tool_calls:
                    yield ("data: " + json.dumps({"choices": [{"delta": {"tool_calls": self._tool_calls}}]})).encode("utf-8")
                yield ("data: " + json.dumps({"choices": [{"delta": {}, "finish_reason": "stop"}]})).encode("utf-8")
                yield b"data: [DONE]"

        class FakeWFile:
            def __init__(self): self.buf = b""
            def write(self, b): self.buf += b
            def flush(self): pass

        # Standalone '>' or '}' should collapse to empty text so agy retries instead of stalling
        for stray in ([">"], ["}"], ["\n", "\n"], ["\\"]):
            w = FakeWFile()
            proxy.stream_gemini(FakeUpstream(stray), "m", w, {})
            out = w.buf.decode("utf-8")
            self.assertIn('"parts": [{"text": ""}]', out)

        # Standalone '>' before a tool call drops '>' and keeps the functionCall
        w_tc = FakeWFile()
        tc = [{"index": 0, "function": {"name": "update_steps", "arguments": "{}"}}]
        proxy.stream_gemini(FakeUpstream([">\n"], tc), "m", w_tc, {})
        out_tc = w_tc.buf.decode("utf-8")
        self.assertIn('"functionCall"', out_tc)
        self.assertNotIn('">"', out_tc)

        # Real Markdown blockquote '> quote' must be preserved completely
        w_md = FakeWFile()
        proxy.stream_gemini(FakeUpstream(["> ", "quote line"]), "m", w_md, {})
        out_md = w_md.buf.decode("utf-8")
        self.assertIn("> quote line", out_md)

    def test_parallel_same_name_tool_calls_match_fifo(self):
        req = {
            "contents": [
                {"role": "model", "parts": [
                    {"functionCall": {"name": "read_file", "args": {"Path": "/a"}}},
                    {"functionCall": {"name": "read_file", "args": {"Path": "/b"}}},
                ]},
                {"role": "user", "parts": [
                    {"functionResponse": {"name": "read_file", "response": {"content": "A"}}},
                    {"functionResponse": {"name": "read_file", "response": {"content": "B"}}},
                ]},
            ]
        }
        payload, _ = proxy.gemini_to_openai(req)
        tc_ids = [tc["id"] for tc in payload["messages"][0]["tool_calls"]]
        self.assertEqual(payload["messages"][1]["tool_call_id"], tc_ids[0])
        self.assertEqual(payload["messages"][2]["tool_call_id"], tc_ids[1])


class TestImageParts(unittest.TestCase):
    """Images must reach the upstream as OpenAI `image_url` parts.

    agy sends attached images and `read_file` results as Gemini `inlineData`
    parts. OpenCode Go only accepts OpenAI-style content parts, so without this
    translation a Read of a picture silently loses the picture.
    """

    def test_capture_shape_from_cli_puts_result_in_model_role(self):
        """Real capture: the CLI returns `read_file` on a binary in a model turn.

        Shape observed from agy (OPENCODE_GO_TRACE):
          [{role: user, parts:[{text}]},
           {role: model, parts:[{functionCall: read_file}]},
           {role: model, parts:[{functionResponse: {name: read_file,
                        response: {parts: [{inlineData: image/png}]}}}]}]
        The third content is a *model* turn, so it must still yield a tool message
        and forward the image.
        """
        req = {
            "contents": [
                {"role": "user", "parts": [{"text": "describe the picture"}]},
                {"role": "model", "parts": [
                    {"functionCall": {"name": "read_file", "args": {"Path": "/tmp/x.png"}}},
                ]},
                {"role": "model", "parts": [
                    {"functionResponse": {"name": "read_file", "response": {
                        "parts": [{"inlineData": {"mimeType": "image/png",
                                                  "data": self.PNG_B64}}],
                    }}},
                ]},
            ]
        }
        payload, _ = proxy.gemini_to_openai(req)
        roles = [m["role"] for m in payload["messages"]]
        self.assertEqual(roles[0], "user")
        self.assertEqual(roles[1], "assistant")
        self.assertIn("tool_calls", payload["messages"][1])
        self.assertEqual(roles[2], "tool")
        self.assertIn("image_url", json.dumps(payload["messages"][3]["content"]))
        # base64 must not be duplicated inside the JSON tool message
        self.assertNotIn(self.PNG_B64, payload["messages"][2]["content"])


    PNG_B64 = ("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAE"
               "hQGAhKmMIQAAAABJRU5ErkJggg==")

    def test_inline_data_image_becomes_image_url_part(self):
        req = {
            "contents": [
                {"role": "user", "parts": [
                    {"text": "What is in this picture?"},
                    {"inlineData": {"mimeType": "image/png", "data": self.PNG_B64}},
                ]},
            ]
        }
        payload, _ = proxy.gemini_to_openai(req)
        msg = payload["messages"][0]
        self.assertEqual(msg["role"], "user")
        self.assertIsInstance(msg["content"], list)
        self.assertEqual(msg["content"][0], {"type": "text", "text": "What is in this picture?"})
        self.assertEqual(msg["content"][1]["type"], "image_url")
        self.assertEqual(
            msg["content"][1]["image_url"]["url"],
            "data:image/png;base64," + self.PNG_B64,
        )

    def test_snake_case_and_file_data_variants(self):
        import base64
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "shot.jpg")
            with open(path, "wb") as f:
                f.write(b"\xff\xd8\xff\xd9")
            req = {
                "contents": [
                    {"role": "user", "parts": [
                        {"inline_data": {"mime_type": "image/jpeg", "data": self.PNG_B64}},
                        {"fileData": {"mimeType": "image/jpeg", "fileUri": "file://" + path}},
                        {"file_data": {"mime_type": "image/png",
                                       "file_uri": "data:image/png;base64," + self.PNG_B64}},
                    ]},
                ]
            }
            payload, _ = proxy.gemini_to_openai(req)
        urls = [p["image_url"]["url"] for p in payload["messages"][0]["content"]
                if p.get("type") == "image_url"]
        self.assertEqual(len(urls), 3)
        self.assertTrue(urls[0].startswith("data:image/jpeg;base64,"))
        self.assertEqual(urls[1], "data:image/jpeg;base64," + base64.b64encode(b"\xff\xd8\xff\xd9").decode())
        self.assertTrue(urls[2].startswith("data:image/png;base64,"))

    def test_non_image_media_becomes_placeholder_and_text_only_stays_string(self):
        req = {
            "contents": [
                {"role": "user", "parts": [
                    {"text": "read this"},
                    {"inlineData": {"mimeType": "application/pdf", "data": self.PNG_B64}},
                ]},
                {"role": "model", "parts": [{"text": "ok"}]},
                {"role": "user", "parts": [{"text": "plain"}]},
            ]
        }
        payload, _ = proxy.gemini_to_openai(req)
        first = payload["messages"][0]["content"]
        self.assertIsInstance(first, list)
        self.assertTrue(any(p.get("type") == "text" and "application/pdf" in p["text"] for p in first))
        # text-only turns keep the historical plain-string shape
        self.assertEqual(payload["messages"][2]["content"], "plain")

    def test_tool_result_carrying_an_image_keeps_the_image(self):
        req = {
            "contents": [
                {"role": "model", "parts": [
                    {"functionCall": {"name": "read_file", "args": {"Path": "/tmp/x.png"}}},
                ]},
                {"role": "user", "parts": [
                    {"functionResponse": {"name": "read_file",
                                          "response": {"content": "binary file"}}},
                    {"inlineData": {"mimeType": "image/png", "data": self.PNG_B64}},
                ]},
            ]
        }
        payload, _ = proxy.gemini_to_openai(req)
        roles = [m["role"] for m in payload["messages"]]
        self.assertIn("tool", roles)
        user_msgs = [m for m in payload["messages"] if m["role"] == "user"]
        self.assertTrue(user_msgs)
        self.assertTrue(any(
            isinstance(m["content"], list) and any(p.get("type") == "image_url" for p in m["content"])
            for m in user_msgs
        ))

    def test_nested_media_inside_function_response_is_forwarded(self):
        req = {
            "contents": [
                {"role": "model", "parts": [
                    {"functionCall": {"name": "read_file", "args": {"Path": "/tmp/y.png"}}},
                ]},
                {"role": "user", "parts": [
                    {"functionResponse": {"name": "read_file", "response": {
                        "content": "image",
                        "parts": [{"inlineData": {"mimeType": "image/png", "data": self.PNG_B64}}],
                    }}},
                ]},
            ]
        }
        payload, _ = proxy.gemini_to_openai(req)
        self.assertTrue(any(
            m["role"] == "user"
            and isinstance(m["content"], list)
            and any(p.get("type") == "image_url" for p in m["content"])
            for m in payload["messages"]
        ))

    def test_count_tokens_ignores_base64_bulk(self):
        req = {
            "contents": [{"role": "user", "parts": [
                {"text": "x" * 400},
                {"inlineData": {"mimeType": "image/png", "data": self.PNG_B64 * 50}},
            ]}],
        }
        total = proxy.estimate_tokens(req)
        self.assertLess(total, 500)
        self.assertGreaterEqual(total, 258)
        # text without media keeps the historical JSON-length estimate
        text_only = proxy.estimate_tokens({"contents": [{"parts": [{"text": "12345678"}]}]})
        self.assertEqual(text_only, 8)


class TestStreamGeminiFinalParts(unittest.TestCase):
    """Regression for commit 2f51f8a: SSE chunks never emit empty parts or lose final text/tool calls."""

    def _collect_sse_events(self, chunks):
        import io
        from unittest.mock import patch

        resp = unittest.mock.MagicMock()
        resp.iter_lines.return_value = [
            f"data: {json.dumps(c)}".encode("utf-8") for c in chunks
        ] + [b"data: [DONE]"]

        buf = io.BytesIO()

        def fake_chunk_write(wfile, data):
            wfile.write(data)

        with patch.object(proxy, "chunk_write", side_effect=fake_chunk_write):
            proxy.stream_gemini(resp, "deepseek-v4.1-flash", buf, schemas={})

        raw = buf.getvalue().decode("utf-8")
        events = []
        for line in raw.splitlines():
            if line.startswith("data: "):
                events.append(json.loads(line[6:]))
        return events

    def test_final_chunk_without_empty_parts_and_finish_reason(self):
        events = self._collect_sse_events([
            {"choices": [{"delta": {"content": "Hello "}, "finish_reason": None}]},
            {"choices": [{"delta": {}, "finish_reason": "stop"}]},
        ])
        self.assertGreaterEqual(len(events), 2)
        for ev in events:
            for cand in ev.get("candidates", []):
                parts = cand.get("content", {}).get("parts", [])
                self.assertTrue(len(parts) > 0, f"Empty parts in SSE event: {ev}")
        last_cand = events[-1]["candidates"][0]
        self.assertEqual(last_cand.get("finishReason"), "STOP")
        self.assertEqual(last_cand["content"]["parts"][0].get("text"), "")

    def test_tool_call_complete_chunk_emitted_with_non_empty_parts(self):
        events = self._collect_sse_events([
            {"choices": [{"delta": {"tool_calls": [{"index": 0, "id": "call_x", "function": {"name": "read_file", "arguments": '{"Path": "/a"}'}}]}, "finish_reason": None}]},
            {"choices": [{"delta": {}, "finish_reason": "tool_calls"}]},
        ])
        fc_events = [
            ev for ev in events
            if any("functionCall" in p for c in ev.get("candidates", []) for p in c["content"]["parts"])
        ]
        self.assertEqual(len(fc_events), 1)
        fc = fc_events[0]["candidates"][0]["content"]["parts"][0]["functionCall"]
        self.assertEqual(fc["name"], "read_file")
        self.assertEqual(fc["args"], {"Path": "/a"})


class TestFreshTokenAndProxyHTTP(unittest.TestCase):
    """Tests fresh_token() SQLite lookup and real Proxy HTTP handlers / error paths."""

    def setUp(self):
        import tempfile
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def _make_auth_db(self, access_tok, filename="auth.db"):
        import os
        import sqlite3
        db_path = os.path.join(self.tmp.name, filename)
        con = sqlite3.connect(db_path)
        con.execute("CREATE TABLE credential (integration_id TEXT, active INTEGER, value TEXT)")
        if access_tok is not None:
            con.execute(
                "INSERT INTO credential (integration_id, active, value) VALUES (?, ?, ?)",
                ("opencode", 1, json.dumps({"access": access_tok})),
            )
        con.commit()
        con.close()
        return db_path

    def test_fresh_token_reads_key_and_fails_cleanly_when_missing(self):
        from unittest.mock import patch
        db_ok = self._make_auth_db("tok_abc_123", "auth_ok.db")
        with patch.object(proxy, "DB", db_ok):
            self.assertEqual(proxy.fresh_token(), "tok_abc_123")

        db_empty = self._make_auth_db(None, "auth_empty.db")
        with patch.object(proxy, "DB", db_empty):
            with self.assertRaises(RuntimeError):
                proxy.fresh_token()

    def _start_server(self):
        import http.server
        import threading
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), proxy.Proxy)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        return srv

    def _req(self, srv, method, path, body=None, headers=None):
        import urllib.error
        import urllib.request
        port = srv.server_address[1]
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}{path}",
            data=body,
            headers=headers or {},
            method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as r:
                return r.status, json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode("utf-8"))

    def test_proxy_endpoints_and_error_guards(self):
        from unittest.mock import MagicMock, patch
        srv = self._start_server()
        try:
            with patch.object(proxy, "plan_models", return_value=["deepseek-v4.1-flash", "minimax-m2.5"]):
                st, data = self._req(srv, "GET", "/v1beta/models")
                self.assertEqual(st, 200)
                self.assertTrue(any("deepseek-v4.1-flash" in m["name"] for m in data["models"]))

            st, data = self._req(srv, "POST", "/v1beta/models/gemini-2.5-flash:countTokens",
                                 body=json.dumps({"contents": [{"parts": [{"text": "12345678"}]}]}).encode())
            self.assertEqual(st, 200)
            self.assertEqual(data["totalTokens"], 8)

            st, data = self._req(srv, "POST", "/v1beta/models/gemini-2.5-flash:generateContent", body=b"{bad")
            self.assertEqual(st, 400)

            st, _ = self._req(srv, "GET", "/unknown/route")
            self.assertEqual(st, 404)

            # Missing token returns clean 401 JSON on both Gemini and OpenAI paths
            with patch.object(proxy, "fresh_token", side_effect=RuntimeError("no opencode-go token")):
                st, data = self._req(srv, "POST", "/v1beta/models/gemini-2.5-flash:generateContent",
                                     body=json.dumps({"contents": [{"role": "user", "parts": [{"text": "hi"}]}]}).encode())
                self.assertEqual(st, 401)
                self.assertIn("no opencode-go token", data["error"]["message"])

                st, data = self._req(srv, "POST", "/v1/chat/completions",
                                     body=json.dumps({"model": "minimax-m2.5", "messages": []}).encode())
                self.assertEqual(st, 401)

            # OpenAI passthrough handles non-JSON upstream error body without crashing
            fake_resp = MagicMock()
            fake_resp.status_code = 502
            fake_resp.content = b"<html>Bad Gateway</html>"
            with patch.object(proxy, "fresh_token", return_value="tok"), \
                 patch.object(proxy, "plan_models", return_value=["deepseek-v4.1-flash"]), \
                 patch.object(proxy.requests, "post", return_value=fake_resp) as mpost:
                st, data = self._req(srv, "POST", "/v1/chat/completions",
                                     body=json.dumps({"model": "nonexistent-model", "messages": []}).encode())
                self.assertEqual(st, 502)
                self.assertIn("Bad Gateway", data["error"]["message"])
                sent = json.loads(mpost.call_args.kwargs["data"].decode("utf-8"))
                self.assertEqual(sent["model"], proxy.FALLBACK_MODEL)

            # Gemini generateContent redirects unknown model and wraps answer
            ok_resp = MagicMock()
            ok_resp.status_code = 200
            ok_resp.content = json.dumps({"choices": [{"message": {"content": "pong"}, "finish_reason": "stop"}]}).encode("utf-8")
            with patch.object(proxy, "fresh_token", return_value="tok"), \
                 patch.object(proxy, "plan_models", return_value=["deepseek-v4.1-flash"]), \
                 patch.object(proxy.requests, "post", return_value=ok_resp) as mpost:
                st, data = self._req(srv, "POST", "/v1beta/models/unknown-model:generateContent",
                                     body=json.dumps({"contents": [{"role": "user", "parts": [{"text": "ping"}]}]}).encode())
                self.assertEqual(st, 200)
                self.assertEqual(data["candidates"][0]["content"]["parts"][0]["text"], "pong")
                sent = json.loads(mpost.call_args.kwargs["data"].decode("utf-8"))
                self.assertEqual(sent["model"], proxy.FALLBACK_MODEL)
        finally:
            srv.shutdown()
            srv.server_close()


class TestRepairStuckSteps(unittest.TestCase):
    """Regression tests for scripts/repair_stuck_steps.py (commit 2f51f8a)."""

    def test_detect_and_repair_creates_backup_and_completes_running_steps(self):
        import os
        import sqlite3
        import tempfile
        from scripts import repair_stuck_steps

        with tempfile.TemporaryDirectory() as tmp:
            db = os.path.join(tmp, "conv.sqlite")
            con = sqlite3.connect(db)
            con.execute("CREATE TABLE steps (idx INTEGER, step_type INTEGER, status INTEGER)")
            con.execute("INSERT INTO steps VALUES (0, 1, 3), (1, 10, 2), (2, 12, 2)")
            con.commit()
            con.close()

            stuck = repair_stuck_steps.stuck_steps(db)
            self.assertEqual(stuck, [(1, 10), (2, 12)])

            bak = repair_stuck_steps.repair(db, stuck)
            self.assertTrue(os.path.exists(bak))
            self.assertEqual(repair_stuck_steps.stuck_steps(db), [])


if __name__ == "__main__":
    unittest.main()
