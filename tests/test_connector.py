"""Tests for the OpenCode-App connector served from Antigravity.

The contract shapes here are the ones read from a live server's `/openapi.json`;
these tests keep the mapping honest, not the upstream schema.
"""
import base64
import hashlib
import http.client
import json
import os
import pty
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
import urllib.error
import urllib.request
from base64 import b64encode
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import quote

from agy_modules.connector import accounts_catalog, schema, server, tui_bridge
from agy_modules.connector.dialogue import score_turn, query_peer
from agy_modules.connector.lan import Peer, PeerRegistry
from agy_modules.connector.server import ConnectorState, serve
from agy_modules.connector.sources import (
    AntigravitySource,
    _is_dialogue,
    _message_from_protobuf,
    _parse_iso_ms,
    _pb_fields,
)

CID = "11111111-2222-3333-4444-555555555555"


def _varint(value):
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _pb_string(field, text):
    """One length-delimited protobuf field carrying UTF-8 text."""
    payload = text.encode("utf-8")
    return _varint((field << 3) | 2) + _varint(len(payload)) + payload


def _pb_timestamp(seconds, nanos=0):
    """A `Timestamp` as `steps.metadata` field 1 carries it."""
    inner = b"\x08" + _varint(seconds)
    if nanos:
        inner += b"\x10" + _varint(nanos)
    return _varint((1 << 3) | 2) + _varint(len(inner)) + inner


def _pb_uint(field, value):
    return _varint((field << 3) | 0) + _varint(int(value))


def _pb_bytes(field, payload):
    return _varint((field << 3) | 2) + _varint(len(payload)) + payload


def _raw_summary_blob(preview, step_count, title, last_user_idx,
                      workspace="/tmp", project_id="proj"):
    """Realistic raw_summary: f1 preview, f2 steps, f15.f1 title, f16 index."""
    nested_title = _pb_string(1, title or "")
    nested_meta = _pb_string(1, workspace) + _pb_string(18, project_id)
    return (
        _pb_string(1, preview)
        + _pb_uint(2, step_count)
        + _pb_bytes(15, nested_title)
        + _pb_uint(16, last_user_idx)
        + _pb_bytes(17, nested_meta)
    )


def _pb_field_bytes(blob, field):
    for fn, wt, val in _pb_fields(blob):
        if fn == field and wt == 2:
            return bytes(val)
    return None


def _pb_field_uint(blob, field):
    for fn, wt, val in _pb_fields(blob):
        if fn == field and wt == 0:
            return int(val)
    return None


def _steps_db(path, rows):
    """Rows are `(idx, step_type, payload)` or `(idx, step_type, payload, metadata)`."""
    con = sqlite3.connect(path)
    con.execute(
        "CREATE TABLE steps (idx integer PRIMARY KEY, step_type integer NOT NULL DEFAULT 0, "
        "status integer NOT NULL DEFAULT 0, has_subtrajectory numeric NOT NULL DEFAULT false, "
        "metadata blob, error_details blob, permissions blob, task_details blob, "
        "render_info blob, step_payload blob, step_format integer NOT NULL DEFAULT 0)"
    )
    for row in rows:
        idx, step_type, payload = row[0], row[1], row[2]
        metadata = row[3] if len(row) > 3 else None
        con.execute(
            "INSERT INTO steps (idx, step_type, status, step_payload, metadata) "
            "VALUES (?, ?, 3, ?, ?)",
            (idx, step_type, payload, metadata),
        )
    con.commit()
    con.close()


def _summaries_db(path, rows):
    con = sqlite3.connect(path)
    con.execute(
        "CREATE TABLE conversation_summaries (conversation_id text, title text, "
        "preview text, step_count integer, last_modified_time text, workspace_uris text, "
        "status text, source text, project_id text, agent_name text, "
        "parent_conversation_id text, nesting_depth integer, battle_id text, "
        "winning_conversation_id text, not_fully_idle integer, killed integer, "
        "last_user_input_time text, last_user_input_step_index integer, "
        "app_data_dir text, raw_summary blob, group_id text)"
    )
    for row in rows:
        con.execute(
            "INSERT INTO conversation_summaries (conversation_id, title, preview, "
            "step_count, last_modified_time, workspace_uris, project_id) "
            "VALUES (?,?,?,?,?,?,?)",
            row,
        )
    con.commit()
    con.close()


class TestSchema(unittest.TestCase):
    def test_session_id_round_trip(self):
        self.assertEqual(schema.session_id(CID), f"ses_{CID}")
        self.assertEqual(schema.conversation_id(f"ses_{CID}"), CID)
        self.assertEqual(schema.conversation_id(f"ses_box2~{CID}"), CID)

    def test_invalid_session_id_rejected(self):
        self.assertIsNone(schema.conversation_id("ses_not-a-uuid"))
        self.assertIsNone(schema.conversation_id(""))

    def test_session_info_has_every_required_field(self):
        info = schema.session_info(f"ses_{CID}", "/tmp", 1, 2, title="T")
        for field in ("id", "projectID", "cost", "tokens", "time", "location"):
            self.assertIn(field, info)
        self.assertEqual(info["tokens"]["cache"], {"read": 0, "write": 0})
        self.assertEqual(info["location"], {"directory": "/tmp"})

    def test_message_shapes(self):
        user = schema.user_message("msg_a", 1, "hi")
        self.assertEqual(user["type"], "user")
        for field in ("id", "time", "text", "type"):
            self.assertIn(field, user)

        assistant = schema.assistant_message("msg_b", 1, [schema.text_part("x")])
        self.assertEqual(assistant["type"], "assistant")
        self.assertEqual(assistant["content"][0]["type"], "text")

        idle = schema.idle_message("msg_c", 1, "failed")
        self.assertEqual(idle["outcome"], "failed")

    def test_sse_frame_names_the_event(self):
        frame = schema.sse_frame("server.connected", {"stream": "abc"}, "evt_1")
        self.assertTrue(frame.startswith("data: "))
        self.assertNotIn("\nevent:", frame)
        self.assertTrue(frame.endswith("\n\n"))
        payload = json.loads(frame[len("data: "):].strip())
        self.assertEqual(payload["id"], "evt_1")
        self.assertEqual(payload["type"], "server.connected")
        self.assertEqual(payload["data"], {"stream": "abc"})
        self.assertIsInstance(payload["created"], int)


class TestProtobufExtraction(unittest.TestCase):
    def test_recovers_length_prefixed_message(self):
        payload = _pb_string(1, "conv-id") + _pb_string(5, "Baue einen Connector für Sessions")
        self.assertEqual(_message_from_protobuf(payload),
                         "Baue einen Connector für Sessions")

    def test_prefers_prose_over_identifier(self):
        payload = (_pb_string(1, CID)
                   + _pb_string(2, "bot-0e935746-a8c0-4066-b660-49c8f6657c9b")
                   + _pb_string(3, "Die Engine startet nie, das ist jetzt belegt"))
        self.assertEqual(_message_from_protobuf(payload),
                         "Die Engine startet nie, das ist jetzt belegt")

    def test_prefers_exact_nested_copy(self):
        inner = "Der Block vor der ersten Stufe muss zuerst geprueft werden"
        # Outer field whose length prefix bleeds into the text.
        outer = "b\n`" + inner
        payload = _pb_string(1, outer) + _pb_string(2, inner)
        self.assertEqual(_message_from_protobuf(payload), inner)

    def test_empty_payload(self):
        self.assertEqual(_message_from_protobuf(b""), "")

    def test_garbage_does_not_raise(self):
        self.assertEqual(_message_from_protobuf(b"\xff\xff\xff\xff"), "")

    def test_short_reply_survives_a_longer_field_label(self):
        """`BANANE` must beat `agent_misalignment_response`.

        The reply is six bytes, the enum label is 27. Picking the longest leaf
        made the App render the label as the answer.
        """
        payload = (_pb_string(4, "agent_misalignment_response_generation")
                   + _pb_string(4, "agent_misalignment_response")
                   + _pb_string(1, "BANANE"))
        self.assertEqual(_message_from_protobuf(payload), "BANANE")

    def test_short_reply_is_not_dropped_by_a_length_floor(self):
        """A six-byte message is a message; a floor of 12 dropped it."""
        payload = _pb_string(1, "OK")
        self.assertEqual(_message_from_protobuf(payload), "OK")

    def test_all_caps_word_is_not_a_label(self):
        from agy_modules.connector.sources import _LABEL_RE
        for word in ("BANANE", "OK", "SUCCESS", "RESOURCE_EXHAUSTED"):
            self.assertFalse(_LABEL_RE.fullmatch(word), word)
        for label in ("agent_misalignment_response", "text_delta", "sessionID"):
            self.assertTrue(_LABEL_RE.fullmatch(label), label)

    def test_opaque_token_does_not_beat_a_short_reply(self):
        """A 23-char base64 id is longer than `APPFENSTER-TEST-99` but is not speech."""
        payload = (_pb_string(1, "xKUfa_2wBOmHvdIPgOS0gAw")
                   + _pb_string(1, "APPFENSTER-TEST-99"))
        self.assertEqual(_message_from_protobuf(payload), "APPFENSTER-TEST-99")


class TestDialogueFilter(unittest.TestCase):
    def test_prose_is_dialogue(self):
        self.assertTrue(_is_dialogue("Ich prüfe jetzt den DDX-Strom auf der Box."))

    def test_tool_json_is_not_dialogue(self):
        self.assertFalse(_is_dialogue('{"CommandLine":"ls -la /tmp"}'))
        self.assertFalse(_is_dialogue('{"Content":"# Task Tracking"}'))

    def test_tool_name_is_not_dialogue(self):
        self.assertFalse(_is_dialogue("update_steps {\"steps\":[]}"))

    def test_framing_reference_is_not_dialogue(self):
        self.assertFalse(_is_dialogue("$8617aa21-9e23-4602-a029-cb5845fb7224"))

    def test_empty_is_not_dialogue(self):
        self.assertFalse(_is_dialogue("   "))


class TestTimestamps(unittest.TestCase):
    def test_nanosecond_iso(self):
        self.assertGreater(_parse_iso_ms("2026-09-18 10:50:45.654316119+00:00"), 0)

    def test_empty_and_garbage(self):
        self.assertEqual(_parse_iso_ms(""), 0)
        self.assertEqual(_parse_iso_ms("not a date"), 0)


class TestSource(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.conv_dir = self.tmp.name
        self.summaries = os.path.join(self.tmp.name, "summaries.db")
        _steps_db(os.path.join(self.conv_dir, f"{CID}.db"), [
            (0, 14, _pb_string(1, CID) + _pb_string(5, "Baue den Connector bitte")),
            (1, 15, _pb_string(1, "Ich baue den Connector und teste ihn")),
            (2, 132, _pb_string(1, "run_command") + _pb_string(2, '{"CommandLine":"ls"}')),
            (3, 14, _pb_string(1, CID) + _pb_string(5, "Danke, weiter")),
        ])
        _summaries_db(self.summaries, [
            (CID, "", "Connector bauen", 4,
             "2026-12-13 09:00:00.000000000+00:00",
             '["file:///run/media/user/ML6/agy"]', "proj-1"),
        ])

    def tearDown(self):
        self.tmp.cleanup()

    def test_lists_from_summaries_with_title_and_directory(self):
        source = AntigravitySource(self.conv_dir, self.summaries)
        items = source.list_conversations(limit=5)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].display_title, "Connector bauen")
        self.assertEqual(items[0].workspace,
                         '["file:///run/media/user/ML6/agy"]')
        self.assertGreater(items[0].last_modified_ms, 0)

    def test_turns_skip_tool_calls(self):
        source = AntigravitySource(self.conv_dir, self.summaries)
        turns = source.turns(CID)
        self.assertEqual([t["role"] for t in turns],
                         ["user", "assistant", "user"])
        self.assertEqual(turns[0]["text"], "Baue den Connector bitte")

    def test_search_filters(self):
        source = AntigravitySource(self.conv_dir, self.summaries)
        self.assertEqual(len(source.list_conversations(search="Connector")), 1)
        self.assertEqual(len(source.list_conversations(search="nichts")), 0)

    def test_meta_and_exists(self):
        source = AntigravitySource(self.conv_dir, self.summaries)
        self.assertTrue(source.exists(CID))
        self.assertIsNotNone(source.meta(CID))
        self.assertIsNone(source.meta("00000000-0000-0000-0000-000000000000"))

    def test_missing_db_returns_nothing(self):
        source = AntigravitySource("/nonexistent", self.summaries)
        self.assertEqual(source.turns(CID), [])


class TestHttpContract(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.conv_dir = self.tmp.name
        summaries = os.path.join(self.tmp.name, "summaries.db")
        _steps_db(os.path.join(self.conv_dir, f"{CID}.db"), [
            (0, 14, _pb_string(1, CID) + _pb_string(5, "Erste Frage bitte")),
            (1, 15, _pb_string(1, "Erste Antwort darauf")),
        ])
        _summaries_db(summaries, [
            (CID, "Titel", "", 2, "2026-12-13 09:00:00+00:00",
             '["file:///tmp"]', "proj"),
        ])
        self.server = serve(port=0, password="pw", conv_dir=self.conv_dir,
                            summaries_db=summaries)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       kwargs={"poll_interval": 0.1}, daemon=True)
        self.thread.start()
        time.sleep(0.2)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def _get(self, path, password="pw"):
        request = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}")
        if password:
            request.add_header(
                "Authorization",
                "Basic " + b64encode(f"opencode:{password}".encode()).decode(),
            )
        with urllib.request.urlopen(request, timeout=5) as response:
            return json.loads(response.read().decode())

    def test_info_requires_auth(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self._get("/api/info", password=None)
        self.assertEqual(ctx.exception.code, 401)

    def test_info_shape(self):
        info = self._get("/api/info")
        for field in ("version", "pid", "urls", "paths"):
            self.assertIn(field, info)
        self.assertIn("tmp", info["paths"])

    def test_session_list_shape(self):
        payload = self._get("/api/session")
        self.assertIn("data", payload)
        self.assertIn("cursor", payload)
        item = payload["data"][0]
        for field in ("id", "projectID", "cost", "tokens", "time", "location"):
            self.assertIn(field, item)
        self.assertEqual(item["id"], f"ses_{CID}")
        self.assertEqual(item["location"]["directory"], "/tmp")

    def test_messages_shape(self):
        payload = self._get(f"/api/session/ses_{CID}/message?order=asc")
        types = [m["type"] for m in payload["data"]]
        self.assertEqual(types, ["user", "assistant", "idle"])
        self.assertEqual(payload["data"][0]["text"], "Erste Frage bitte")

    def test_messages_default_order_is_newest_first(self):
        """No `order` means `desc`, and the page still carries both cursors."""
        payload = self._get(f"/api/session/ses_{CID}/message")
        types = [m["type"] for m in payload["data"]]
        self.assertEqual(types, ["idle", "assistant", "user"])
        self.assertIsNotNone(payload["cursor"]["next"])
        self.assertIsNotNone(payload["cursor"]["previous"])

    def test_unknown_session_is_404(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self._get("/api/session/ses_00000000-0000-0000-0000-000000000000")
        self.assertEqual(ctx.exception.code, 404)

    def test_unknown_route_is_404(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self._get("/api/nope")
        self.assertEqual(ctx.exception.code, 404)

    # -- endpoints the App calls on every connect -------------------------
    def test_project_list_answers(self):
        """A 404 here left the App's project switcher empty."""
        payload = self._get("/api/project")
        self.assertIsInstance(payload, list)
        self.assertTrue(payload)
        project = payload[0]
        for field in ("id", "canonical", "time", "sandboxes"):
            self.assertIn(field, project)

    def test_active_sessions_is_empty_not_400(self):
        """400 made the App treat the whole server as broken."""
        payload = self._get("/api/session/active")
        self.assertEqual(payload, {"data": {}})

    def test_location_shape(self):
        payload = self._get("/api/location")
        self.assertIn("directory", payload)
        for field in ("id", "directory", "canonical"):
            self.assertIn(field, payload["project"])

    def test_agent_is_wrapped_in_location(self):
        payload = self._get("/api/agent")
        self.assertIn("location", payload)
        self.assertIsInstance(payload["data"], list)
        agent = payload["data"][0]
        for field in ("id", "name", "request", "mode", "hidden", "permissions"):
            self.assertIn(field, agent)

    def test_config_is_a_list(self):
        self.assertIsInstance(self._get("/api/config"), list)

    def test_parent_id_null_means_top_level_only(self):
        payload = self._get(
            "/api/session?parentID=null&archived=false&order=desc&limit=50")
        self.assertTrue(all("parentID" not in item for item in payload["data"]))


class TestPairingFlow(unittest.TestCase):
    """The exchange `opencode pair` and the App's scanner depend on."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = tempfile.TemporaryDirectory()
        summaries = os.path.join(self.tmp.name, "summaries.db")
        _steps_db(os.path.join(self.tmp.name, f"{CID}.db"), [
            (0, 14, _pb_string(1, CID) + _pb_string(5, "Hallo")),
        ])
        _summaries_db(summaries, [
            (CID, "Titel", "", 1, "2026-12-13 09:00:00+00:00",
             '["file:///tmp"]', "proj"),
        ])
        self.server = serve(port=0, password="pw", conv_dir=self.tmp.name,
                            summaries_db=summaries, state_dir=self.state.name)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       kwargs={"poll_interval": 0.1}, daemon=True)
        self.thread.start()
        time.sleep(0.2)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()
        self.state.cleanup()

    def _request(self, path, method="GET", password="pw", body=None,
                 headers=None):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", method=method,
            data=json.dumps(body).encode() if body is not None else None,
        )
        if body is not None:
            request.add_header("Content-Type", "application/json")
        if password:
            request.add_header("Authorization",
                               "Basic " + b64encode(f"opencode:{password}".encode()).decode())
        for key, value in (headers or {}).items():
            request.add_header(key, value)
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                raw = response.read().decode()
                return response.status, (json.loads(raw) if raw else None), response.headers
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode()
            return exc.code, (json.loads(raw) if raw else None), exc.headers

    def _pair(self):
        status, payload, _ = self._request("/api/pair", method="POST", body={})
        self.assertEqual(status, 200, payload)
        return payload

    def test_pair_returns_a_single_use_code_not_the_password(self):
        """Returning the password here made the App store the long-lived secret."""
        payload = self._pair()
        self.assertIn("code", payload)
        self.assertIn("expires_in", payload)
        self.assertEqual(payload["expires_in"], 300)
        self.assertNotEqual(payload["code"], "pw")

    def test_each_pair_issues_a_new_code(self):
        self.assertNotEqual(self._pair()["code"], self._pair()["code"])

    def test_connect_returns_a_token_that_authenticates(self):
        code = self._pair()["code"]
        status, payload, _ = self._request(f"/auth/connect/{code}", password=None)
        self.assertEqual(status, 200, payload)
        token = payload["token"]
        self.assertNotEqual(token, "pw")
        status, info, _ = self._request("/api/info", password=token)
        self.assertEqual(status, 200, info)
        self.assertIn("version", info)

    def test_connect_link_works_only_once(self):
        code = self._pair()["code"]
        first, _, _ = self._request(f"/auth/connect/{code}", password=None)
        second, payload, _ = self._request(f"/auth/connect/{code}", password=None)
        self.assertEqual(first, 200)
        self.assertEqual(second, 401)
        self.assertIn("expired or was already used", payload["message"])

    def test_unknown_code_is_401(self):
        status, payload, _ = self._request("/auth/connect/nope", password=None)
        self.assertEqual(status, 401)
        self.assertEqual(payload["_tag"], "UnauthorizedError")

    def test_browser_gets_a_cookie_and_a_redirect(self):
        code = self._pair()["code"]
        # http.client has no redirect logic, so the 302 and its headers are
        # visible instead of being followed to `/` and reported as a 404.
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            connection.request("GET", f"/auth/connect/{code}",
                               headers={"Accept": "text/html"})
            response = connection.getresponse()
            self.assertEqual(response.status, 302)
            cookie = response.getheader("Set-Cookie") or ""
            self.assertIn("opencode_session=", cookie)
            self.assertIn("HttpOnly", cookie)
            self.assertEqual(response.getheader("Location"), "/")
        finally:
            connection.close()

    def test_token_works_as_bearer_and_as_cookie(self):
        code = self._pair()["code"]
        _, payload, _ = self._request(f"/auth/connect/{code}", password=None)
        token = payload["token"]
        status, _, _ = self._request("/api/info", password=None,
                                     headers={"Authorization": f"Bearer {token}"})
        self.assertEqual(status, 200)
        status, _, _ = self._request("/api/info", password=None,
                                     headers={"Cookie": f"opencode_session={token}"})
        self.assertEqual(status, 200)

    def test_wrong_token_is_rejected(self):
        status, _, _ = self._request("/api/info", password="1234.deadbeef")
        self.assertEqual(status, 401)

    def test_pairing_needs_a_password(self):
        """An open loopback server cannot issue tokens that mean anything."""
        tmp = tempfile.TemporaryDirectory()
        state = tempfile.TemporaryDirectory()
        server = serve(port=0, conv_dir=tmp.name, state_dir=state.name)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever,
                         kwargs={"poll_interval": 0.1}, daemon=True).start()
        time.sleep(0.2)
        try:
            request = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/pair", method="POST", data=b"{}")
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(request, timeout=5)
            self.assertEqual(ctx.exception.code, 403)
        finally:
            server.shutdown()
            server.server_close()
            tmp.cleanup()
            state.cleanup()


class TestCredentialEndpoints(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = tempfile.TemporaryDirectory()
        self.server = serve(port=0, password="pw", conv_dir=self.tmp.name,
                            state_dir=self.state.name)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever,
                         kwargs={"poll_interval": 0.1}, daemon=True).start()
        time.sleep(0.2)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()
        self.state.cleanup()

    def _request(self, path, method="GET", body=None):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", method=method,
            data=json.dumps(body).encode() if body is not None else None,
        )
        request.add_header("Authorization",
                           "Basic " + b64encode(b"opencode:pw").decode())
        if body is not None:
            request.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                raw = response.read().decode()
                return response.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode()
            return exc.code, (json.loads(raw) if raw else None)

    def test_empty_list(self):
        status, payload = self._request("/api/credential")
        self.assertEqual(status, 200)
        self.assertEqual(payload, {"data": []})

    def test_create_list_activate_remove(self):
        value = {"type": "key", "key": "s3cret"}
        status, payload = self._request("/api/credential", method="POST", body={
            "integrationID": "github", "label": "GitHub", "value": value})
        self.assertEqual(status, 200, payload)
        entry = payload["data"]
        self.assertTrue(entry["active"])
        self.assertEqual(entry["value"], value)

        status, payload = self._request("/api/credential")
        self.assertEqual(len(payload["data"]), 1)

        status, _ = self._request(f"/api/credential/{entry['id']}", method="PATCH",
                                  body={"label": "Renamed"})
        self.assertEqual(status, 204)

        status, _ = self._request(f"/api/credential/{entry['id']}/activate",
                                  method="POST")
        self.assertEqual(status, 204)

        status, _ = self._request(f"/api/credential/{entry['id']}", method="DELETE")
        self.assertEqual(status, 204)
        self.assertEqual(self._request("/api/credential")[1], {"data": []})

    def test_duplicate_id_conflicts(self):
        body = {"id": "cred_x", "integrationID": "github", "label": "A",
                "value": {"type": "key", "key": "k"}}
        self.assertEqual(self._request("/api/credential", method="POST", body=body)[0], 200)
        self.assertEqual(self._request("/api/credential", method="POST", body=body)[0], 409)

    def test_missing_integration_id_is_400(self):
        status, payload = self._request("/api/credential", method="POST",
                                        body={"value": {"type": "key", "key": "k"}})
        self.assertEqual(status, 400)
        self.assertEqual(payload["_tag"], "InvalidRequestError")


class TestAppSurface(unittest.TestCase):
    """The endpoints the App calls beyond listing sessions.

    A wrong shape fails its client-side schema check, which is worse than an
    honest empty answer, so each of these asserts the exact body.
    """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = tempfile.TemporaryDirectory()
        _steps_db(os.path.join(self.tmp.name, f"{CID}.db"), [
            (0, 14, _pb_string(1, CID) + _pb_string(5, "Frage")),
            (1, 15, _pb_string(1, "Antwort")),
        ])
        self.server = serve(port=0, password="pw", conv_dir=self.tmp.name,
                            state_dir=self.state.name)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever,
                         kwargs={"poll_interval": 0.1}, daemon=True).start()
        time.sleep(0.2)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()
        self.state.cleanup()

    def _request(self, path, method="GET", body=None):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", method=method,
            data=json.dumps(body).encode() if body is not None else None,
        )
        request.add_header("Authorization",
                           "Basic " + b64encode(b"opencode:pw").decode())
        if body is not None:
            request.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                raw = response.read().decode()
                return response.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode()
            return exc.code, (json.loads(raw) if raw else None)

    def test_inbox_is_an_empty_data_list(self):
        self.assertEqual(self._request(f"/api/session/ses_{CID}/inbox"),
                         (200, {"data": []}))

    def test_inbox_cancel_is_204(self):
        self.assertEqual(self._request(
            f"/api/session/ses_{CID}/inbox/msg_x", method="DELETE")[0], 204)

    def test_interrupt_reports_nothing_running(self):
        self.assertEqual(self._request(
            f"/api/session/ses_{CID}/interrupt", method="POST"),
            (200, {"interrupted": False}))

    def test_session_update_is_204(self):
        self.assertEqual(self._request(
            f"/api/session/ses_{CID}", method="PATCH", body={"title": "Neu"})[0], 204)

    def test_session_diff_is_empty(self):
        self.assertEqual(self._request(f"/api/session/ses_{CID}/diff"),
                         (200, {"data": []}))

    def test_session_permissions_are_empty(self):
        self.assertEqual(self._request(f"/api/session/ses_{CID}/permission"),
                         (200, {"data": []}))

    def test_revert_stage_echoes_the_message(self):
        _, messages = self._request(f"/api/session/ses_{CID}/message?order=asc")
        target = next(m for m in messages["data"] if m["type"] == "user")
        status, payload = self._request(
            f"/api/session/ses_{CID}/revert/stage", method="POST",
            body={"messageID": target["id"]})
        self.assertEqual(status, 200)
        self.assertEqual(payload["data"]["messageID"], target["id"])

    def test_revert_stage_unknown_message_is_404(self):
        status, payload = self._request(
            f"/api/session/ses_{CID}/revert/stage", method="POST",
            body={"messageID": "msg_does_not_exist"})
        self.assertEqual(status, 404)
        self.assertEqual(payload["_tag"], "MessageNotFoundError")

    def test_revert_commit_and_clear_are_204(self):
        self.assertEqual(self._request(
            f"/api/session/ses_{CID}/revert/commit", method="POST")[0], 204)
        self.assertEqual(self._request(
            f"/api/session/ses_{CID}/revert", method="DELETE")[0], 204)

    def test_message_by_id(self):
        status, payload = self._request(f"/api/session/ses_{CID}/message")
        self.assertEqual(status, 200)
        message_id = payload["data"][0]["id"]
        status, single = self._request(
            f"/api/session/ses_{CID}/message/{message_id}")
        self.assertEqual(status, 200)
        self.assertEqual(single["data"]["id"], message_id)

    def test_unknown_message_is_404(self):
        self.assertEqual(self._request(
            f"/api/session/ses_{CID}/message/msg_nope")[0], 404)


    def test_mcp_is_wrapped_in_location(self):
        status, payload = self._request("/api/mcp")
        self.assertEqual(status, 200)
        self.assertIn("location", payload)
        self.assertEqual(payload["data"], [])

    def test_shells_is_a_list(self):
        self.assertEqual(self._request("/api/config/shell"), (200, []))

    def test_permission_requests_are_wrapped(self):
        status, payload = self._request("/api/permission/request")
        self.assertEqual(status, 200)
        self.assertEqual(payload["data"], [])
        self.assertIn("directory", payload["location"])

    def test_location_reload_is_204(self):
        self.assertEqual(self._request("/api/location/reload", method="POST")[0], 204)

    def test_vcs_info_answers_even_outside_a_repository(self):
        status, payload = self._request("/api/vcs?directory=/nonexistent")
        self.assertEqual(status, 200)
        self.assertIn("branch", payload["data"])

    def test_vcs_status_is_a_list(self):
        status, payload = self._request("/api/vcs/status?directory=/nonexistent")
        self.assertEqual(status, 200)
        self.assertEqual(payload["data"], [])

    def test_vcs_branch_is_a_list(self):
        status, payload = self._request("/api/vcs/branch?directory=/nonexistent")
        self.assertEqual(status, 200)
        self.assertEqual(payload["data"], [])

    def test_vcs_diff_is_a_list(self):
        status, payload = self._request("/api/vcs/diff?directory=/nonexistent&mode=working")
        self.assertEqual(status, 200)
        self.assertEqual(payload["data"], [])

    def test_project_update_unknown_is_404(self):
        self.assertEqual(self._request(
            "/api/project/nope", method="PATCH", body={"name": "x"})[0], 404)

    # -- the endpoints the App polls every two seconds --------------------
    def test_form_list_is_wrapped_and_empty(self):
        """A 404 here was one of the two loudest errors in the journal."""
        status, payload = self._request("/api/form?directory=/tmp")
        self.assertEqual(status, 200)
        self.assertEqual(payload["data"], [])
        self.assertIn("directory", payload["location"])

    def test_model_list_has_the_required_fields(self):
        status, payload = self._request("/api/model")
        self.assertEqual(status, 200)
        model = payload["data"][0]
        for field in ("id", "modelID", "providerID", "name", "capabilities",
                      "variants", "time", "cost", "status", "enabled", "limit"):
            self.assertIn(field, model)

    def test_default_model_is_wrapped(self):
        status, payload = self._request("/api/model/default")
        self.assertEqual(status, 200)
        self.assertIn("id", payload["data"])

    def test_command_list_is_empty(self):
        self.assertEqual(self._request("/api/command")[1]["data"], [])

    def test_shell_list_is_empty(self):
        self.assertEqual(self._request("/api/shell")[1]["data"], [])

    def test_job_list_is_empty(self):
        status, payload = self._request(
            f"/api/experimental/job?sessionID=ses_{CID}&status=running")
        self.assertEqual(status, 200)
        self.assertEqual(payload["data"], [])

    def test_rpc_answers_400_without_desyncing_the_connection(self):
        """The bug behind the 404 storm: an unread POST body stayed in the socket.

        `{"input":{...}}GET /api/session/...` appeared in the journal, and the
        following request on that connection was answered 501/404. Two requests
        on one keep-alive connection prove the body was consumed.
        """
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            body = json.dumps({"input": {"sessionID": f"ses_{CID}"}})
            connection.request("POST", "/api/rpc/opencode.goal/get?directory=/tmp",
                               body=body,
                               headers={"Content-Type": "application/json",
                                        "Authorization": "Basic " +
                                        b64encode(b"opencode:pw").decode()})
            first = connection.getresponse()
            self.assertEqual(first.status, 400)
            payload = json.loads(first.read().decode())
            self.assertEqual(payload["_tag"], "RpcError")

            # Same connection, immediately after: this is what broke before.
            connection.request("GET", "/api/session/active",
                               headers={"Authorization": "Basic " +
                                        b64encode(b"opencode:pw").decode()})
            second = connection.getresponse()
            self.assertEqual(second.status, 200)
            self.assertEqual(json.loads(second.read().decode()), {"data": {}})
        finally:
            connection.close()

    def test_unknown_post_with_body_keeps_the_connection_usable(self):
        """Any unhandled POST must drain its body, not just the rpc route."""
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            connection.request("POST", "/api/does-not-exist",
                               body=json.dumps({"x": 1}),
                               headers={"Content-Type": "application/json",
                                        "Authorization": "Basic " +
                                        b64encode(b"opencode:pw").decode()})
            first = connection.getresponse()
            self.assertEqual(first.status, 404)
            first.read()

            connection.request("GET", "/api/info",
                               headers={"Authorization": "Basic " +
                                        b64encode(b"opencode:pw").decode()})
            second = connection.getresponse()
            self.assertEqual(second.status, 200)
            second.read()
        finally:
            connection.close()

    def test_204_has_no_body(self):
        """A body on 204 makes a client treat the connection as desynchronised."""
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            connection.request("PATCH", f"/api/session/ses_{CID}",
                               body=json.dumps({"title": "x"}),
                               headers={"Content-Type": "application/json",
                                        "Authorization": "Basic " +
                                        b64encode(b"opencode:pw").decode()})
            response = connection.getresponse()
            self.assertEqual(response.status, 204)
            self.assertEqual(response.read(), b"")
        finally:
            connection.close()

    # -- filesystem --------------------------------------------------------
    def test_fs_list_returns_entries(self):
        with open(os.path.join(self.tmp.name, "note.txt"), "w") as handle:
            handle.write("hallo")
        status, payload = self._request(f"/api/fs/list?directory={self.tmp.name}")
        self.assertEqual(status, 200)
        names = [entry["path"] for entry in payload["data"]]
        self.assertIn("note.txt", names)

    def test_fs_read_returns_the_bytes(self):
        target = os.path.join(self.tmp.name, "note.txt")
        with open(target, "w") as handle:
            handle.write("hallo")
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            connection.request(
                "GET", f"/api/fs/read/note.txt?directory={self.tmp.name}",
                headers={"Authorization": "Basic " + b64encode(b"opencode:pw").decode()})
            response = connection.getresponse()
            self.assertEqual(response.status, 200)
            self.assertEqual(response.read(), b"hallo")
        finally:
            connection.close()

    def test_fs_read_refuses_to_escape_the_location(self):
        """`..` past the root would turn a read into an exfiltration primitive."""
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            connection.request(
                "GET", f"/api/fs/read/../../etc/passwd?directory={self.tmp.name}",
                headers={"Authorization": "Basic " + b64encode(b"opencode:pw").decode()})
            response = connection.getresponse()
            self.assertEqual(response.status, 404)
            response.read()
        finally:
            connection.close()

    def test_fs_find_matches_by_name(self):
        with open(os.path.join(self.tmp.name, "findme.md"), "w") as handle:
            handle.write("x")
        status, payload = self._request(
            f"/api/fs/find?directory={self.tmp.name}&query=findme&type=file")
        self.assertEqual(status, 200)
        self.assertEqual([e["path"] for e in payload["data"]], ["findme.md"])

    def test_version_comes_from_the_version_file(self):
        """A hard-coded default made an updated build keep reporting the old one."""
        status, payload = self._request("/api/info")
        self.assertEqual(status, 200)
        with open(os.path.join(os.path.dirname(os.path.dirname(
                os.path.abspath(__file__))), "VERSION"), encoding="utf-8") as handle:
            self.assertEqual(payload["version"], handle.read().strip())


class TestMessageOrder(unittest.TestCase):
    """The App sorts the transcript by message ID, as OpenCode does.

    OpenCode's `ascending()` puts a big-endian time value first, so a plain
    string sort is chronological. An ID that starts with the kind letter
    (`…a011046` vs `…u011015`) sorts every assistant message before every user
    message — the transcript comes out grouped by role, not in time order.
    """

    def test_ids_sort_chronologically(self):
        early = schema.message_id(CID, 11015, "u", created_ms=1797185240015)
        late = schema.message_id(CID, 11046, "a", created_ms=1797185388425)
        self.assertLess(early, late,
                        f"{early} must sort before {late}")

    def test_kind_letter_does_not_override_time(self):
        """A user message is never pushed behind an earlier assistant one."""
        user = schema.message_id(CID, 1, "u", created_ms=1000)
        assistant = schema.message_id(CID, 2, "a", created_ms=2000)
        self.assertLess(user, assistant)

    def test_same_step_is_deterministic(self):
        first = schema.message_id(CID, 42, "a", created_ms=1700000000000)
        second = schema.message_id(CID, 42, "a", created_ms=1700000000000)
        self.assertEqual(first, second)

    def test_id_is_schema_valid(self):
        value = schema.message_id(CID, 7, "u", created_ms=1700000000000)
        self.assertTrue(value.startswith("msg_"))
        self.assertTrue(value.isalnum() or "_" in value)

    def test_step_timestamp_is_read_from_metadata(self):
        """`turns()` must expose the step's own time, not the request time."""
        from agy_modules.connector.sources import step_timestamp_ms
        # A metadata blob whose field 1 is Timestamp{seconds: 1797187667}
        # (varint, no nanos). Built by hand so the decoder is the thing tested.
        seconds = 1797187667
        varint = b""
        value = seconds
        while True:
            byte = value & 0x7F
            value >>= 7
            varint += bytes([byte | (0x80 if value else 0)])
            if not value:
                break
        inner = b"\x08" + varint
        metadata = b"\x0a" + bytes([len(inner)]) + inner
        self.assertEqual(step_timestamp_ms(metadata), seconds * 1000)

    def test_unreadable_metadata_falls_back_to_the_step_index(self):
        from agy_modules.connector.sources import step_timestamp_ms
        self.assertEqual(step_timestamp_ms(b"", 99), 99)
        self.assertEqual(step_timestamp_ms(None, 123), 123)


class TestMessageWindow(unittest.TestCase):
    """`order=desc` must return the *newest* messages, newest first.

    The App opens a conversation with `?order=desc&limit=30` and renders what it
    gets. Slicing from the front answered with the oldest 30 turns — in a
    4100-step conversation that is the first prompt from the previous day, so
    the message the user had just written was never in the response. It looked
    as though the App had lost the latest turn.
    """

    T0 = 1_797_000_000_000  # ms, comfortably inside the 13-digit ID field

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = tempfile.TemporaryDirectory()
        rows = []
        for index in range(6):
            stamp = self.T0 + index * 60_000
            step_type = 14 if index % 2 == 0 else 15
            text = f"Nachricht {index}"
            rows.append((index, step_type, _pb_string(1, text),
                         _pb_timestamp(stamp // 1000)))
        _steps_db(os.path.join(self.tmp.name, f"{CID}.db"), rows)
        self.server = serve(port=0, password="pw", conv_dir=self.tmp.name,
                            state_dir=self.state.name)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever,
                         kwargs={"poll_interval": 0.1}, daemon=True).start()
        time.sleep(0.2)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()
        self.state.cleanup()

    def _get(self, query):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/api/session/ses_{CID}/message?{query}")
        request.add_header("Authorization",
                           "Basic " + b64encode(b"opencode:pw").decode())
        with urllib.request.urlopen(request, timeout=5) as response:
            return json.loads(response.read().decode())["data"]

    def _texts(self, messages):
        out = []
        for message in messages:
            text = message.get("text") or ""
            if not text:
                text = "".join(part.get("text", "")
                               for part in (message.get("content") or []))
            out.append(text)
        return out

    def test_desc_returns_the_newest_window(self):
        texts = self._texts(self._get("order=desc&limit=4"))
        joined = " | ".join(texts)
        self.assertIn("Nachricht 5", joined,
                      f"newest message missing from desc window: {joined}")
        self.assertNotIn("Nachricht 0", joined,
                         f"oldest message must not fill a desc window: {joined}")

    def test_desc_lists_newest_first(self):
        """The idle marker leads, then the newest turn."""
        data = self._get("order=desc&limit=4")
        self.assertEqual(data[0]["type"], "idle")
        self.assertIn("Nachricht 5", self._texts(data))

    def test_asc_still_returns_the_oldest_window(self):
        texts = self._texts(self._get("order=asc&limit=3"))
        self.assertIn("Nachricht 0", " | ".join(texts))

    def test_limit_without_order_returns_the_newest_page(self):
        """`desc` is the default, exactly as the reference server has it.

        The App asks for a page without an order when it refetches, and the
        newest turns are what it must get; assuming `asc` answered with the
        first prompt of the previous day.
        """
        texts = self._texts(self._get("limit=3"))
        self.assertIn("Nachricht 5", " | ".join(texts))

    def test_every_message_carries_its_own_time(self):
        """Identical timestamps leave the App with nothing to sort by."""
        data = self._get("order=asc&limit=10")
        stamps = [m["time"]["created"] for m in data if m["type"] != "idle"]
        self.assertEqual(len(stamps), len(set(stamps)),
                         f"timestamps repeat: {stamps}")
        self.assertEqual(stamps, sorted(stamps))


class TestSystemPromptDoesNotHideTheMessage(unittest.TestCase):
    """A user turn carries the whole system prompt next to the real text.

    The blob embeds every skill and tool name as deeply nested leaves. Taking
    the longest candidate returned `skills` — the App showed that instead of the
    sentence the user typed. The real text sits at the shallowest depth.
    """

    def test_shallow_message_wins_over_deep_system_prompt(self):
        deep = b"".join(_pb_string(5, name) for name in (
            "agy-customizations", "antigravity_guide", "conversations",
            "run-workflow", "native_swarm", "swarm_pane", "swarm_monitor",
            "DeepInvestigator", "conversation_transcript",
        ))
        payload = (_pb_string(1, "d9836842-bb52-429f-b63a-94ea6cabba6c")
                   + _pb_string(1, "nächste Runde")
                   + _pb_string(5, deep.decode("utf-8", "replace")))
        self.assertEqual(_message_from_protobuf(payload), "nächste Runde")

    def test_long_system_prompt_list_does_not_win(self):
        """A long flat leaf is still framing if it is deeper than the message."""
        inner = b"".join(_pb_string(6, f"skill-{n:02d}") for n in range(40))
        payload = (_pb_string(2, "Kurz") + _pb_string(5, inner.decode("utf-8", "replace")))
        self.assertEqual(_message_from_protobuf(payload), "Kurz")


class TestPromptContinuesTheConversation(unittest.TestCase):
    """A message typed in the App must land in the conversation being viewed.

    The old handler ran `agy --print` without `--conversation`, so every prompt
    started a *new* conversation: the App showed the reply, Antigravity showed
    nothing, and the user's own history never grew.
    """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = tempfile.TemporaryDirectory()
        self.calls = []
        self.fake = os.path.join(self.tmp.name, "fake-agy")
        with open(self.fake, "w", encoding="utf-8") as handle:
            handle.write(
                "#!/usr/bin/env python3\n"
                "import json, os, sys\n"
                "open(os.environ['CALL_LOG'], 'a').write(json.dumps(sys.argv[1:]) + chr(10))\n"
                "print(json.dumps({'event': 'step_update',"
                " 'step_update': {'step_type': 'agent_text', 'text': 'Antwort da'}}))\n"
                "print(json.dumps({'conversation_id': os.environ.get('CONV',''),"
                " 'status': 'SUCCESS', 'response': 'Antwort da'}))\n"
            )
        os.chmod(self.fake, 0o755)
        self.log = os.path.join(self.tmp.name, "calls.log")
        os.environ["CALL_LOG"] = self.log
        os.environ["CONV"] = CID

        _steps_db(os.path.join(self.tmp.name, f"{CID}.db"), [
            (0, 14, _pb_string(1, CID) + _pb_string(5, "Erste Frage")),
        ])
        self.server = serve(port=0, password="pw", conv_dir=self.tmp.name,
                            state_dir=self.state.name, agy_command=[self.fake])
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever,
                         kwargs={"poll_interval": 0.1}, daemon=True).start()
        time.sleep(0.2)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        os.environ.pop("CALL_LOG", None)
        os.environ.pop("CONV", None)
        self.tmp.cleanup()
        self.state.cleanup()

    def _post(self, path, body):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", method="POST",
            data=json.dumps(body).encode())
        request.add_header("Content-Type", "application/json")
        request.add_header("Authorization",
                           "Basic " + b64encode(b"opencode:pw").decode())
        with urllib.request.urlopen(request, timeout=5) as response:
            return response.status, json.loads(response.read().decode())

    def _await_call(self, timeout=8.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if os.path.exists(self.log):
                with open(self.log, "r", encoding="utf-8") as handle:
                    lines = [line for line in handle if line.strip()]
                if lines:
                    return json.loads(lines[-1])
            time.sleep(0.1)
        return None

    def test_prompt_returns_the_inbox_shape_the_app_renders(self):
        status, payload = self._post(f"/api/session/ses_{CID}/prompt",
                                     {"text": "Hallo"})
        self.assertEqual(status, 200)
        item = payload["data"]
        for field in ("id", "sessionID", "time", "type", "payload", "delivery"):
            self.assertIn(field, item)
        self.assertEqual(item["type"], "user")
        self.assertEqual(item["payload"]["text"], "Hallo")
        self.assertEqual(item["sessionID"], f"ses_{CID}")

    def test_prompt_continues_the_existing_conversation(self):
        self._post(f"/api/session/ses_{CID}/prompt", {"text": "Weiter bitte"})
        argv = self._await_call()
        self.assertIsNotNone(argv, "agy was never called")
        self.assertIn("--conversation", argv)
        self.assertEqual(argv[argv.index("--conversation") + 1], CID)
        self.assertIn("Weiter bitte", argv)

    def test_prompt_without_resume_does_not_start_agy(self):
        """`resume: false` means queue only — so nothing may run."""
        status, payload = self._post(f"/api/session/ses_{CID}/prompt",
                                     {"text": "spaeter", "resume": False})
        self.assertEqual(status, 200)
        time.sleep(0.5)
        self.assertFalse(os.path.exists(self.log) and
                         open(self.log, encoding="utf-8").read().strip())

    def test_unknown_session_is_404(self):
        request = urllib.request.Request(
            "http://127.0.0.1:%d/api/session/ses_00000000-0000-0000-0000-000000000000/prompt"
            % self.port, method="POST", data=b'{"text":"x"}')
        request.add_header("Content-Type", "application/json")
        request.add_header("Authorization",
                           "Basic " + b64encode(b"opencode:pw").decode())
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            urllib.request.urlopen(request, timeout=5)
        self.assertEqual(ctx.exception.code, 404)


class TestPromptResultParsing(unittest.TestCase):
    """`agy` reports a failed turn with a nested result and often exit code 0.

    A quota wall prints `{"event":"result","result":{"status":"ERROR"...}}`.
    Reading the top level for `status` missed every failure and reported
    success to the App.
    """

    def _run_with(self, stdout_lines, exit_code=0):
        tmp = tempfile.TemporaryDirectory()
        fake = os.path.join(tmp.name, "fake-agy")
        with open(fake, "w", encoding="utf-8") as handle:
            handle.write("#!/usr/bin/env python3\nimport sys\n")
            for line in stdout_lines:
                handle.write(f"print({line!r})\n")
            handle.write(f"sys.exit({exit_code})\n")
        os.chmod(fake, 0o755)

        state_tmp = tempfile.TemporaryDirectory()
        server = serve(port=0, password="pw", conv_dir=tmp.name,
                       state_dir=state_tmp.name, agy_command=[fake])
        state = server.connector_state

        events = []
        state.events.publish = lambda kind, data: events.append((kind, data))

        from agy_modules.connector.server import ConnectorHandler

        # A real handler, but without BaseHTTPRequestHandler.__init__, which
        # would need a socket. `_run_prompt` uses instance methods such as
        # `_session_snapshot`, so a bare object is not enough.
        handler = ConnectorHandler.__new__(ConnectorHandler)
        handler.state = state
        handler._run_prompt(f"ses_{CID}", CID, "hallo", "msg_x")

        server.server_close()
        state_tmp.cleanup()
        tmp.cleanup()
        return events

    def test_nested_error_result_is_reported_as_failure(self):
        events = self._run_with([
            '{"event":"init","init":{}}',
            '{"event":"result","result":{"status":"ERROR",'
            '"error":"Individual quota reached.","response":""}}',
        ], exit_code=3)
        kinds = [kind for kind, _ in events]
        self.assertIn("session.step.failed", kinds)
        self.assertIn("session.execution.failed", kinds)
        error = next(data for kind, data in events if kind == "session.execution.failed")
        self.assertIn("quota", error["error"]["message"])

    def test_error_result_with_exit_zero_still_fails(self):
        """The exit code is not a signal: a quota wall exits 0 sometimes."""
        events = self._run_with([
            '{"event":"result","result":{"status":"ERROR",'
            '"error":"RESOURCE_EXHAUSTED","response":""}}',
        ], exit_code=0)
        kinds = [kind for kind, _ in events]
        self.assertIn("session.execution.failed", kinds)
        self.assertNotIn("session.execution.succeeded", kinds)

    def test_success_result_becomes_an_assistant_message(self):
        events = self._run_with([
            '{"event":"result","result":{"status":"SUCCESS",'
            '"response":"Fertig."}}',
        ], exit_code=0)
        kinds = [kind for kind, _ in events]
        self.assertIn("session.step.started", kinds)
        self.assertIn("session.text.ended", kinds)
        self.assertIn("session.step.ended", kinds)
        self.assertIn("session.execution.succeeded", kinds)
        ended = next(data for kind, data in events if kind == "session.text.ended")
        self.assertEqual(ended["text"], "Fertig.")

    def test_agent_response_text_delta_streams_incrementally(self):
        events = self._run_with([
            '{"event":"init","init":{}}',
            '{"event":"step_update","step_update":{"step_index":1,"state":"ACTIVE",'
            '"step_type":"agent_response","text_delta":"Hallo "}}',
            '{"event":"step_update","step_update":{"step_index":1,"state":"ACTIVE",'
            '"step_type":"agent_response","text_delta":"Welt"}}',
            '{"event":"result","result":{"status":"SUCCESS","response":"Hallo Welt"}}',
        ], exit_code=0)
        deltas = [data["delta"] for kind, data in events if kind == "session.text.delta"]
        self.assertEqual(deltas, ["Hallo ", "Welt"])
        ended = next(data for kind, data in events if kind == "session.text.ended")
        self.assertEqual(ended["text"], "Hallo Welt")
        self.assertIn("session.execution.succeeded", [kind for kind, _ in events])

    def test_the_conversation_is_updated_so_the_app_refetches(self):
        events = self._run_with([
            '{"event":"result","result":{"status":"SUCCESS","response":"ok"}}',
        ])
        kinds = [kind for kind, _ in events]
        self.assertIn("session.execution.succeeded", kinds)
        idle_status = [data for kind, data in events if kind == "session.status"][-1]
        self.assertEqual(idle_status["status"]["type"], "idle")


class TestLoopbackGuard(unittest.TestCase):
    def test_non_loopback_without_password_refused(self):
        with self.assertRaises(ValueError):
            serve(host="0.0.0.0", port=0)


class TestPeerNamespacing(unittest.TestCase):
    def test_qualify_and_owns(self):
        peer = Peer("http://127.0.0.1:1", name="box2")
        qualified = peer.qualify(f"ses_{CID}")
        self.assertEqual(qualified, f"ses_box2~{CID}")
        self.assertTrue(peer.owns(qualified))
        self.assertFalse(peer.owns(f"ses_{CID}"))
        self.assertEqual(schema.conversation_id(qualified), CID)

    def test_registry_from_specs(self):
        registry = PeerRegistry.from_specs(
            ["http://a:1#alpha", "b:2"],
            {"http://a:1": "pw"},
        )
        self.assertEqual(len(registry.peers), 2)
        self.assertEqual(registry.peers[0].name, "alpha")
        self.assertEqual(registry.peers[0].password, "pw")
        self.assertEqual(registry.peers[1].url, "http://b:2")

    def test_unreachable_peer_is_silent(self):
        peer = Peer("http://127.0.0.1:9", name="dead", timeout=0.2)
        self.assertEqual(peer.list_sessions(limit=1), [])
        self.assertIsNone(peer.get_session(f"ses_dead~{CID}"))


class TestScoring(unittest.TestCase):
    def test_full_coverage_beats_partial(self):
        terms = ["diesel", "einspritzung"]
        full = score_turn(terms, "Die Diesel Einspritzung ist verstellt")
        partial = score_turn(terms, "Die Einspritzung ist verstellt")
        self.assertGreater(full, partial)

    def test_no_match_scores_zero(self):
        self.assertEqual(score_turn(["xyz"], "abc def"), 0.0)

    def test_empty_query_scores_zero(self):
        self.assertEqual(score_turn([], "irgendwas"), 0.0)


class TestQueryPeer(unittest.TestCase):
    def test_finds_the_right_turn(self):
        """query_peer over a stub peer that returns canned sessions."""
        payload = {
            "data": [{"id": f"ses_{CID}", "title": "Diesel Session"}],
            "cursor": {},
        }
        messages = {
            "data": [
                {"type": "user", "text": "Wie ist die Diesel Einspritzung eingestellt?"},
                {"type": "assistant", "content": [
                    {"type": "text", "text": "Die Einspritzung steht auf 8 Grad vor OT."}
                ]},
            ],
            "cursor": {},
        }

        class StubPeer(Peer):
            def list_sessions(self, limit=50):
                return payload["data"]

            def get_messages(self, session_id, limit=200):
                return messages["data"]

        hits = query_peer(StubPeer("http://x", name="box"), "Einspritzung", limit=3)
        self.assertTrue(hits)
        self.assertTrue(all(hit.peer == "box" for hit in hits))
        self.assertIn("Einspritzung", hits[0].text)


class TestConnectorState(unittest.TestCase):
    def test_register_and_lookup(self):
        source = AntigravitySource("/nonexistent")
        state = ConnectorState(source)
        info = schema.session_info(f"ses_{CID}", "/tmp", 1, 2)
        state.register_session(info)
        self.assertIs(state.lookup_session(f"ses_{CID}"), info)


class TestMessagePagination(unittest.TestCase):
    """The App walks a long transcript with `cursor`; it must be able to.

    The App asks once with `?order=desc&limit=30` and then follows
    `cursor.next` for older messages. The handler never set a cursor, so a
    conversation with 1338 messages showed its newest 30 and the rest was
    unreachable — which reads exactly like "only the last message arrives".
    """

    T0 = 1_797_000_000_000

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = tempfile.TemporaryDirectory()
        rows = []
        for index in range(6):
            stamp = self.T0 + index * 60_000
            rows.append((index, 14 if index % 2 == 0 else 15,
                         _pb_string(1, f"Nachricht {index}"),
                         _pb_timestamp(stamp // 1000)))
        self.path = os.path.join(self.tmp.name, f"{CID}.db")
        _steps_db(self.path, rows)
        self.server = serve(port=0, password="pw", conv_dir=self.tmp.name,
                            state_dir=self.state.name)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever,
                         kwargs={"poll_interval": 0.1}, daemon=True).start()
        time.sleep(0.2)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()
        self.state.cleanup()

    def _page(self, query):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/api/session/ses_{CID}/message?{query}")
        request.add_header("Authorization",
                           "Basic " + b64encode(b"opencode:pw").decode())
        with urllib.request.urlopen(request, timeout=5) as response:
            return json.loads(response.read().decode())

    def _texts(self, messages):
        out = []
        for message in messages:
            text = message.get("text") or ""
            if not text:
                text = "".join(part.get("text", "")
                               for part in (message.get("content") or []))
            out.append(text)
        return out

    def test_first_page_carries_both_cursors(self):
        payload = self._page("order=desc&limit=3")
        self.assertTrue(payload["cursor"]["next"],
                        "without cursor.next the App cannot ask for older messages")
        self.assertTrue(payload["cursor"]["previous"])

    def test_next_walks_towards_older_messages(self):
        first = self._page("order=desc&limit=3")
        second = self._page(f"cursor={quote(first['cursor']['next'])}")
        older = self._texts(second["data"])
        newest = self._texts(first["data"])
        self.assertIn("Nachricht 2", " | ".join(older),
                      f"second page is not older: {older}")
        overlap = set(newest) & set(older)
        self.assertEqual(overlap, set(),
                         f"pages overlap, so the App renders duplicates: {overlap}")

    def test_walking_to_the_end_yields_every_message_once(self):
        seen = []
        payload = self._page("order=desc&limit=2")
        seen.extend(m["id"] for m in payload["data"])
        while payload["cursor"]["next"]:
            payload = self._page(f"cursor={quote(payload['cursor']['next'])}")
            if not payload["data"]:
                break
            seen.extend(m["id"] for m in payload["data"])
        self.assertEqual(len(seen), len(set(seen)),
                         f"a message was returned twice: {seen}")
        # Six turns plus the idle marker.
        self.assertEqual(len(seen), 7,
                         f"walking the cursor lost messages: {len(seen)}")

    def test_previous_walks_back_to_the_newer_end(self):
        first = self._page("order=desc&limit=3")
        older = self._page(f"cursor={quote(first['cursor']['next'])}")
        back = self._page(f"cursor={quote(older['cursor']['previous'])}")
        texts = self._texts(back["data"])
        self.assertIn("Nachricht 5", " | ".join(texts),
                      f"previous did not return towards the newest turn: {texts}")

    def test_cursor_and_order_together_are_rejected(self):
        first = self._page("order=desc&limit=3")
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self._page(f"cursor={quote(first['cursor']['next'])}&order=desc")
        self.assertEqual(ctx.exception.code, 400)

    def test_unknown_cursor_is_an_empty_page(self):
        """A cursor can outlive its anchor — a revert deletes messages."""
        stale = schema.encode_cursor("msg_00000000000009999999xdeadbeef",
                                     "desc", "next")
        payload = self._page(f"cursor={quote(stale)}")
        self.assertEqual(payload["data"], [])
        self.assertIsNone(payload["cursor"]["next"])

    def test_garbage_cursor_is_rejected(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self._page("cursor=not-a-cursor")
        self.assertEqual(ctx.exception.code, 400)

    def test_last_page_yields_nothing_more(self):
        """The reference server always issues a cursor; the *page* ends it."""
        payload = self._page("order=desc&limit=50")
        if payload["cursor"]["next"]:
            payload = self._page(f"cursor={quote(payload['cursor']['next'])}")
        self.assertEqual(payload["data"], [],
                         "a complete transcript must not offer another page")

    def test_idle_marker_survives_paging(self):
        """The marker is part of the transcript, not a page-one decoration."""
        payload = self._page("order=desc&limit=50")
        types = [m["type"] for m in payload["data"]]
        self.assertIn("idle", types)


class TestRevertIsVisible(unittest.TestCase):
    """A revert rewrites the database; the next read must show the new path.

    `agy-full` deletes the steps after the branch point and appends the new
    ones. Nothing caches here — but that is exactly the property worth
    pinning, because a cache would silently keep serving the abandoned path.
    """

    T0 = 1_797_000_000_000

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, f"{CID}.db")
        _steps_db(self.path, [
            (0, 14, _pb_string(1, "Alte Frage"), _pb_timestamp(self.T0 // 1000)),
            (1, 15, _pb_string(1, "Alte Antwort"), _pb_timestamp(self.T0 // 1000 + 1)),
        ])
        self.server = serve(port=0, password="pw", conv_dir=self.tmp.name,
                            state_dir=self.state.name)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever,
                         kwargs={"poll_interval": 0.1}, daemon=True).start()
        time.sleep(0.2)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()
        self.state.cleanup()

    def _texts(self):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/api/session/ses_{CID}/message?order=asc")
        request.add_header("Authorization",
                           "Basic " + b64encode(b"opencode:pw").decode())
        with urllib.request.urlopen(request, timeout=5) as response:
            data = json.loads(response.read().decode())["data"]
        out = []
        for message in data:
            text = message.get("text") or ""
            if not text:
                text = "".join(part.get("text", "")
                               for part in (message.get("content") or []))
            out.append(text)
        return out

    def test_rewritten_conversation_shows_the_new_path(self):
        self.assertIn("Alte Frage", " | ".join(self._texts()))

        # What a revert does: drop everything after the branch point, append
        # the replacement.
        con = sqlite3.connect(self.path)
        con.execute("DELETE FROM steps WHERE idx >= 1")
        con.execute(
            "INSERT INTO steps (idx, step_type, status, step_payload, metadata) "
            "VALUES (?, ?, 3, ?, ?)",
            (1, 14, _pb_string(1, "Neue Frage"),
             _pb_timestamp(self.T0 // 1000 + 60)),
        )
        con.commit()
        con.close()

        texts = " | ".join(self._texts())
        self.assertIn("Neue Frage", texts, f"new path missing: {texts}")
        self.assertNotIn("Alte Antwort", texts,
                         f"abandoned reply still served: {texts}")

    def test_watcher_notices_the_rewrite(self):
        """The App learns about a revert via `session.revert.committed`."""
        state = self.server.connector_state
        # Interval before the loop starts: the loop reads it once per tick.
        state._watch_interval = 0.05
        state.watch_quietly(CID)
        channel = state.events.subscribe(["session.revert.committed"])
        state.start_watcher()
        try:
            con = sqlite3.connect(self.path)
            con.execute("DELETE FROM steps WHERE idx >= 1")
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) "
                "VALUES (?, ?, 3, ?, ?)",
                (1, 14, _pb_string(1, "Neue Frage"),
                 _pb_timestamp(self.T0 // 1000 + 60)),
            )
            con.commit()
            con.close()
            frame = channel.get(timeout=10)
        finally:
            state.events.unsubscribe(channel)
        payload = json.loads(frame[len("data: "):].strip())
        self.assertEqual(payload["type"], "session.revert.committed")
        self.assertEqual(payload["data"]["sessionID"], f"ses_{CID}")
        self.assertTrue(payload["data"]["to"])

    def test_watcher_emits_live_events_for_external_appended_turns(self):
        state = self.server.connector_state
        state._watch_interval = 0.05
        state.watch_quietly(CID)
        channel = state.events.subscribe(["session.*"])
        state.start_watcher()
        try:
            con = sqlite3.connect(self.path)
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) "
                "VALUES (?, ?, 3, ?, ?)",
                (2, 14, _pb_string(1, "Zweite Frage"),
                 _pb_timestamp(self.T0 // 1000 + 120)),
            )
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) "
                "VALUES (?, ?, 3, ?, ?)",
                (3, 15, _pb_string(1, "Zweite Antwort"),
                 _pb_timestamp(self.T0 // 1000 + 121)),
            )
            con.commit()
            con.close()
            received = []
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                frame = channel.get(timeout=5)
                evt = json.loads(frame[len("data: "):].strip())
                received.append(evt["type"])
                if evt["type"] == "session.execution.succeeded":
                    break
        finally:
            state.events.unsubscribe(channel)
        self.assertIn("session.inbox.enqueued", received)
        self.assertIn("session.text.ended", received)
        self.assertIn("session.execution.succeeded", received)


class TestLiveSseAndWaitAndTuiBridge(unittest.TestCase):
    T0 = 1_797_000_000_000

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = tempfile.TemporaryDirectory()
        self.tui_dir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, f"{CID}.db")
        _steps_db(self.db_path, [
            (0, 14, _pb_string(1, "Start"), _pb_timestamp(self.T0 // 1000)),
            (1, 15, _pb_string(1, "Bereit"), _pb_timestamp(self.T0 // 1000 + 1)),
        ])
        self.fake = os.path.join(self.tmp.name, "fake-agy")
        with open(self.fake, "w", encoding="utf-8") as handle:
            handle.write(
                "#!/usr/bin/env python3\n"
                "import sys, time\n"
                "time.sleep(0.35)\n"
                "print('{\"event\":\"init\",\"init\":{}}', flush=True)\n"
                "print('{\"event\":\"step_update\",\"step_update\":{\"step_index\":1,"
                "\"state\":\"ACTIVE\",\"step_type\":\"agent_response\","
                "\"text_delta\":\"Läuft!\"}}', flush=True)\n"
                "print('{\"event\":\"result\",\"result\":{\"status\":\"SUCCESS\","
                "\"response\":\"Läuft!\"}}', flush=True)\n"
            )
        os.chmod(self.fake, 0o755)
        self.server = serve(
            port=0, password="pw", conv_dir=self.tmp.name,
            state_dir=self.state.name, agy_command=[self.fake],
        )
        self.server.connector_state.tui_dir = self.tui_dir.name
        self.server.connector_state._tui_poll_interval = 0.05
        self.server.connector_state._tui_settle_seconds = 0.2
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever,
                         kwargs={"poll_interval": 0.05}, daemon=True).start()
        time.sleep(0.1)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()
        self.state.cleanup()
        self.tui_dir.cleanup()

    def _auth(self):
        return "Basic " + b64encode(b"opencode:pw").decode()

    def test_sse_stream_prompt_active_and_wait(self):
        sse_conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            sse_conn.request("GET", "/api/event", headers={"Authorization": self._auth()})
            sse_resp = sse_conn.getresponse()
            self.assertEqual(sse_resp.status, 200)

            def read_event():
                while True:
                    line = sse_resp.fp.readline().decode("utf-8", errors="replace")
                    if not line:
                        return None
                    if line.startswith("data: "):
                        return json.loads(line[len("data: "):].strip())

            first = read_event()
            self.assertIsNotNone(first)
            self.assertEqual(first["type"], "server.connected")
            self.assertTrue(first["data"].get("stream"))

            # Idle wait returns 204 immediately with empty body.
            req_idle_wait = urllib.request.Request(
                f"http://127.0.0.1:{self.port}/api/experimental/session/ses_{CID}/wait",
                data=b"{}", method="POST",
                headers={"Authorization": self._auth(), "Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req_idle_wait, timeout=5) as resp:
                self.assertEqual(resp.status, 204)
                self.assertEqual(resp.read(), b"")

            # Send prompt with client-minted ID.
            client_id = "msg_0000000000000001client"
            req_prompt = urllib.request.Request(
                f"http://127.0.0.1:{self.port}/api/session/ses_{CID}/prompt",
                data=json.dumps({"id": client_id, "text": "nächste Runde"}).encode(),
                method="POST",
                headers={"Authorization": self._auth(), "Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req_prompt, timeout=5) as resp:
                queued = json.loads(resp.read().decode())["data"]
                self.assertEqual(queued["id"], client_id)

            # While fake-agy sleeps 0.35s, /api/session/active lists the session.
            time.sleep(0.08)
            req_active = urllib.request.Request(
                f"http://127.0.0.1:{self.port}/api/session/active",
                headers={"Authorization": self._auth()},
            )
            with urllib.request.urlopen(req_active, timeout=5) as resp:
                active = json.loads(resp.read().decode())["data"]
                self.assertEqual(active.get(f"ses_{CID}"), {"type": "running"})

            # Blocking /wait settles when fake-agy completes.
            req_wait = urllib.request.Request(
                f"http://127.0.0.1:{self.port}/api/experimental/session/ses_{CID}/wait",
                data=b"{}", method="POST",
                headers={"Authorization": self._auth(), "Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req_wait, timeout=10) as resp:
                self.assertEqual(resp.status, 204)

            events = []
            while True:
                evt = read_event()
                events.append(evt)
                if evt["type"] == "session.status" and evt["data"]["status"]["type"] == "idle":
                    break
            types = [e["type"] for e in events]
            self.assertIn("session.inbox.enqueued", types)
            self.assertIn("session.execution.started", types)
            self.assertIn("session.text.delta", types)
            self.assertIn("session.execution.succeeded", types)
            enq = next(e["data"] for e in events if e["type"] == "session.inbox.enqueued")
            self.assertEqual(enq["inboxID"], client_id)
        finally:
            sse_conn.close()

    def test_interrupt_stops_running_prompt(self):
        with open(self.fake, "w", encoding="utf-8") as handle:
            handle.write("#!/usr/bin/env python3\nimport time\ntime.sleep(30)\n")
        os.chmod(self.fake, 0o755)
        channel = self.server.connector_state.events.subscribe(["session.*"])
        try:
            req = urllib.request.Request(
                f"http://127.0.0.1:{self.port}/api/session/ses_{CID}/prompt",
                data=json.dumps({"text": "langsam"}).encode(),
                method="POST",
                headers={"Authorization": self._auth(), "Content-Type": "application/json"},
            )
            urllib.request.urlopen(req, timeout=5).read()
            time.sleep(0.15)
            req_int = urllib.request.Request(
                f"http://127.0.0.1:{self.port}/api/session/ses_{CID}/interrupt",
                data=b"{}", method="POST",
                headers={"Authorization": self._auth(), "Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req_int, timeout=5) as resp:
                self.assertEqual(json.loads(resp.read().decode()), {"interrupted": True})

            seen = []
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                evt = json.loads(channel.get(timeout=5)[len("data: "):].strip())
                seen.append(evt["type"])
                if evt["type"] == "session.execution.interrupted":
                    break
            self.assertIn("session.execution.interrupted", seen)
        finally:
            self.server.connector_state.events.unsubscribe(channel)

    def test_tui_bridge_injects_into_pty_and_streams_db_turn(self):
        r_fd, w_fd = os.pipe()
        tui = tui_bridge.TuiControlServer(
            master_fd=w_fd, cid=CID, directory=self.tui_dir.name, submit_delay=0.01
        )
        channel = self.server.connector_state.events.subscribe(["session.*"])
        try:
            req = urllib.request.Request(
                f"http://127.0.0.1:{self.port}/api/session/ses_{CID}/prompt",
                data=json.dumps({"text": "nächste Runde"}).encode(),
                method="POST",
                headers={"Authorization": self._auth(), "Content-Type": "application/json"},
            )
            urllib.request.urlopen(req, timeout=5).read()

            # Read injected bytes from the TUI PTY master side.
            deadline = time.monotonic() + 5.0
            pty_bytes = b""
            while time.monotonic() < deadline and not pty_bytes.endswith(b"\r"):
                chunk = os.read(r_fd, 4096)
                pty_bytes += chunk
            self.assertIn(b"\x1b[200~", pty_bytes)
            self.assertIn("nächste Runde".encode("utf-8"), pty_bytes)
            self.assertTrue(pty_bytes.endswith(b"\r"))

            # Simulate the live TUI executing and persisting the turn to SQLite.
            con = sqlite3.connect(self.db_path)
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) "
                "VALUES (?, ?, 3, ?, ?)",
                (2, 14, _pb_string(1, "nächste Runde"),
                 _pb_timestamp(self.T0 // 1000 + 10)),
            )
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) "
                "VALUES (?, ?, 3, ?, ?)",
                (3, 15, _pb_string(1, "Ergebnis aus der TUI"),
                 _pb_timestamp(self.T0 // 1000 + 11)),
            )
            con.commit()
            con.close()

            req_wait = urllib.request.Request(
                f"http://127.0.0.1:{self.port}/api/experimental/session/ses_{CID}/wait",
                data=b"{}", method="POST",
                headers={"Authorization": self._auth(), "Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req_wait, timeout=10) as resp:
                self.assertEqual(resp.status, 204)

            events = []
            while not channel.empty():
                events.append(json.loads(channel.get_nowait()[len("data: "):].strip()))
            types = [e["type"] for e in events]
            self.assertIn("session.text.delta", types)
            self.assertIn("session.execution.succeeded", types)
            ended = next(e["data"] for e in events if e["type"] == "session.text.ended")
            self.assertEqual(ended["text"], "Ergebnis aus der TUI")
        finally:
            self.server.connector_state.events.unsubscribe(channel)
            tui.close()
            os.close(r_fd)
            os.close(w_fd)

    def test_scan_log_for_cid_tracks_resumed_and_created_conversations(self):
        log_file = os.path.join(self.tmp.name, "cli-guard.log")
        with open(log_file, "w", encoding="utf-8") as handle:
            handle.write("I1214 13:32:46 common.go:539] Resuming conversation " + CID + "\n")
        found, offset = tui_bridge.scan_log_for_cid(log_file, 0)
        self.assertEqual(found, CID)
        self.assertGreater(offset, 0)
        other = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
        with open(log_file, "a", encoding="utf-8") as handle:
            handle.write("I1214 13:33:00 server.go:1451] Starting conversation update stream for " + other + "\n")
        found2, _ = tui_bridge.scan_log_for_cid(log_file, offset)
        self.assertEqual(found2, other)


def _pb_varint_field(field, value):
    return _varint((field << 3) | 0) + _varint(value)


def _pb_msg(field, inner_bytes):
    return _varint((field << 3) | 2) + _varint(len(inner_bytes)) + inner_bytes


def _pb_step15_f20(visible_text="", thinking_text="", tools=()):
    """Realistic Antigravity step_type=15 payload using f20.{f1,f3,f7,f8}."""
    inner = bytearray()
    if visible_text:
        inner += _pb_string(1, visible_text)
    if thinking_text:
        inner += _pb_string(3, thinking_text)
    for call_id, name, args_json in tools:
        t_inner = _pb_string(1, call_id) + _pb_string(2, name) + _pb_string(3, args_json)
        inner += _pb_msg(7, t_inner)
    if visible_text:
        inner += _pb_string(8, visible_text)
    return _pb_varint_field(1, 15) + _pb_varint_field(4, 3) + _pb_msg(20, bytes(inner))


def _pb_step14_f19(prompt_text, context_blob=""):
    """Realistic Antigravity step_type=14 payload using f19.f2 + optional context."""
    inner = bytearray(_pb_string(2, prompt_text))
    if context_blob:
        inner += _pb_msg(12, _pb_string(1, context_blob))
    return _pb_varint_field(1, 14) + _pb_varint_field(4, 3) + _pb_msg(19, bytes(inner))


def _pb_step132_tool(call_id, name, args_json, status=3, output_text=""):
    """Realistic Antigravity step_type=132 payload using f5.f4 + f140.f2."""
    f4_inner = _pb_string(1, call_id) + _pb_string(2, name) + _pb_string(3, args_json)
    f5_inner = _pb_msg(4, f4_inner)
    out = bytearray(_pb_varint_field(1, 132) + _pb_varint_field(4, status) + _pb_msg(5, f5_inner))
    if output_text:
        f140_inner = _pb_msg(2, _pb_string(1, output_text))
        out += _pb_msg(140, bytes(f140_inner))
    return bytes(out)


class TestFidelityToolsAndPromptOrder(unittest.TestCase):
    """Popperian TDD tests for TUI fidelity: no thinking leaks, tools surfaced, stable user order."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.conv_dir = os.path.join(self.tmp.name, "convs")
        self.state_dir = tempfile.TemporaryDirectory()
        self.tui_dir = tempfile.TemporaryDirectory()
        os.makedirs(self.conv_dir)
        self.summaries = os.path.join(self.tmp.name, "conversation_summaries.db")
        self.db_path = os.path.join(self.conv_dir, f"{CID}.db")
        self.T0 = 1797253000000
        _steps_db(self.db_path, [
            (0, 14, _pb_step14_f19("Hallo", "huge context " * 80), _pb_timestamp(self.T0 // 1000)),
            (1, 15, _pb_step15_f20(
                visible_text="Kurze deutsche TUI-Antwort.",
                thinking_text="Very long internal English reasoning monologue that must stay hidden. " * 15,
            ), _pb_timestamp(self.T0 // 1000 + 1)),
        ])
        _summaries_db(self.summaries, [
            (CID, "Test", "Hallo", 2, "2026-12-14 13:00:00+00:00",
             "file:///tmp/ws", "proj1"),
        ])
        self.server = serve(
            port=0,
            password="pw",
            conv_dir=self.conv_dir,
            state_dir=self.state_dir.name,
            agy_command=["true"],
        )
        self.connector_state = self.server.connector_state
        self.connector_state.source = AntigravitySource(
            conv_dir=self.conv_dir, summaries_db=self.summaries
        )
        self.connector_state._watch_interval = 0.05
        self.connector_state.tui_dir = self.tui_dir.name
        self.connector_state._tui_poll_interval = 0.05
        self.connector_state._tui_settle_seconds = 0.2
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.thread.start()
        time.sleep(0.05)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tui_dir.cleanup()
        self.state_dir.cleanup()
        self.tmp.cleanup()

    def _auth(self):
        return "Basic " + b64encode(b"opencode:pw").decode()

    def _get(self, path):
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            headers={"Authorization": self._auth()},
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read().decode())

    def _post(self, path, body):
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=json.dumps(body).encode(),
            method="POST",
            headers={"Authorization": self._auth(), "Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            raw = resp.read().decode()
            return resp.status, (json.loads(raw) if raw else None)

    def test_step15_hides_english_thinking_and_thinking_only_turns(self):
        # Append a thinking-only step_type=15 (f20.f3 without f20.f1/f20.f8)
        con = sqlite3.connect(self.db_path)
        con.execute(
            "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 15, 3, ?, ?)",
            (2, _pb_step15_f20(
                visible_text="",
                thinking_text="Pure internal English thoughts before calling a tool, zero TUI output.",
                tools=[("call_x", "read_file", '{"Path":"/a"}')],
            ), _pb_timestamp(self.T0 // 1000 + 2)),
        )
        con.commit()
        con.close()

        turns = self.connector_state.source.turns(CID)
        texts = [t["text"] for t in turns]
        self.assertEqual(texts[0], "Hallo")
        self.assertEqual(texts[1], "Kurze deutsche TUI-Antwort.")
        self.assertFalse(
            any("internal English" in t for t in texts),
            f"Internal thinking leaked into turns: {texts}",
        )
        self.assertFalse(
            any("huge context" in t for t in texts),
            f"Context blob leaked into user turn: {texts}",
        )

    def test_step132_tool_calls_surface_in_messages_endpoint(self):
        con = sqlite3.connect(self.db_path)
        con.execute(
            "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 132, 3, ?, ?)",
            (2, _pb_step132_tool("call_42", "run_command", '{"CommandLine":"echo ok"}',
                                 status=3, output_text="ok\n"),
             _pb_timestamp(self.T0 // 1000 + 2)),
        )
        con.execute(
            "INSERT INTO steps (idx, step_type, status, error_details, step_payload, metadata) "
            "VALUES (?, 132, 7, ?, ?, ?)",
            (3, _pb_string(2, "file does not exist"),
             _pb_step132_tool("call_43", "read_file", '{"Path":"/missing"}', status=7),
             _pb_timestamp(self.T0 // 1000 + 3)),
        )
        con.execute(
            "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 15, 3, ?, ?)",
            (4, _pb_step15_f20(
                visible_text="Befehl fertig.",
                thinking_text="Done running echo ok and verified read error. " * 20,
            ), _pb_timestamp(self.T0 // 1000 + 4)),
        )
        con.commit()
        con.close()

        res = self._get(f"/api/session/ses_{CID}/message?order=asc&limit=50")
        msgs = res["data"]
        all_parts = [
            p for m in msgs if m["type"] == "assistant" for p in m["content"]
        ]
        tool_parts = [p for p in all_parts if p["type"] == "tool"]
        text_parts = [p["text"] for p in all_parts if p["type"] == "text"]

        self.assertIn("Kurze deutsche TUI-Antwort.", text_parts)
        self.assertIn("Befehl fertig.", text_parts)
        self.assertFalse(any("internal English" in t or "Done running echo ok" in t for t in text_parts))

        by_id = {p["id"]: p for p in tool_parts}
        self.assertIn("call_42", by_id, f"Completed tool call missing from messages: {msgs}")
        self.assertEqual(by_id["call_42"]["name"], "run_command")
        self.assertEqual(by_id["call_42"]["state"]["status"], "completed")
        self.assertEqual(by_id["call_42"]["state"]["input"], {"CommandLine": "echo ok"})
        self.assertEqual(by_id["call_42"]["state"]["content"][0]["text"], "ok")

        self.assertIn("call_43", by_id, f"Errored tool call missing from messages: {msgs}")
        self.assertEqual(by_id["call_43"]["name"], "read_file")
        self.assertEqual(by_id["call_43"]["state"]["status"], "error")
        self.assertIn("file does not exist", by_id["call_43"]["state"]["error"]["message"])

    def test_prompt_id_reconciled_and_never_reappears_at_bottom(self):
        r_fd, w_fd = os.pipe()
        tui = tui_bridge.TuiControlServer(
            master_fd=w_fd, cid=CID, directory=self.tui_dir.name, submit_delay=0.01
        )
        channel = self.connector_state.events.subscribe(["session.*"])
        client_id = "msg_client_custom_999"
        try:
            status, posted = self._post(
                f"/api/session/ses_{CID}/prompt",
                {"id": client_id, "text": "nächste Runde"},
            )
            self.assertEqual(status, 200)
            self.assertEqual(posted["data"]["id"], client_id)

            # Drain PTY write from bridge.
            deadline = time.monotonic() + 5.0
            pty_bytes = b""
            while time.monotonic() < deadline and not pty_bytes.endswith(b"\r"):
                pty_bytes += os.read(r_fd, 4096)

            # TUI persists user message, thinking-only step + tool call, and German reply.
            con = sqlite3.connect(self.db_path)
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 14, 3, ?, ?)",
                (2, _pb_step14_f19("nächste Runde", "context " * 50),
                 _pb_timestamp(self.T0 // 1000 + 10)),
            )
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 15, 3, ?, ?)",
                (3, _pb_step15_f20(
                    visible_text="",
                    thinking_text="Should run ls first internally.",
                ), _pb_timestamp(self.T0 // 1000 + 11)),
            )
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 132, 3, ?, ?)",
                (4, _pb_step132_tool("call_live_1", "run_command", '{"CommandLine":"ls"}',
                                     status=3, output_text="file.txt"),
                 _pb_timestamp(self.T0 // 1000 + 12)),
            )
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 15, 3, ?, ?)",
                (5, _pb_step15_f20(
                    visible_text="Hier ist die Ausgabe.",
                    thinking_text="Internal long English summary of ls output. " * 20,
                ), _pb_timestamp(self.T0 // 1000 + 13)),
            )
            con.commit()
            con.close()

            wait_status, _ = self._post(f"/api/experimental/session/ses_{CID}/wait", {})
            self.assertEqual(wait_status, 204)

            # Check GET /message: the user message MUST keep `client_id` and sit ABOVE the reply.
            res = self._get(f"/api/session/ses_{CID}/message?order=asc&limit=50")
            msgs = res["data"]
            user_msgs = [m for m in msgs if m["type"] == "user" and m["text"] == "nächste Runde"]
            self.assertEqual(len(user_msgs), 1, f"Expected single user msg, got: {user_msgs}")
            self.assertEqual(
                user_msgs[0]["id"], client_id,
                f"User msg lost client-admitted ID (causes App local row to stick at bottom): {user_msgs[0]}",
            )
            u_pos = next(i for i, m in enumerate(msgs) if m["id"] == client_id)
            a_pos = next(
                i for i, m in enumerate(msgs)
                if m["type"] == "assistant"
                and any(p.get("type") == "text" and "Hier ist die Ausgabe." in p.get("text", "")
                        for p in m["content"])
            )
            self.assertLess(u_pos, a_pos, "User message must appear strictly before newer agent reply")

            # Live events must include tool lifecycle and NEVER duplicate inbox events after turn or emit thinking.
            events = []
            while not channel.empty():
                events.append(json.loads(channel.get_nowait()[len("data: "):].strip()))
            types = [e["type"] for e in events]
            self.assertIn("session.tool.called", types, f"Missing live tool event in {types}")
            self.assertIn("session.tool.success", types, f"Missing live tool completion in {types}")
            self.assertEqual(
                sum(1 for e in events if e["type"] == "session.inbox.enqueued"), 1,
                f"Duplicate inbox.enqueued events: {events}",
            )
            self.assertEqual(
                sum(1 for e in events if e["type"] == "session.inbox.delivered"), 1,
                f"Duplicate inbox.delivered events: {events}",
            )
            self.assertNotIn("session.revert.committed", types)
            text_ended = [e["data"]["text"] for e in events if e["type"] == "session.text.ended"]
            self.assertFalse(any("Internal long English" in t for t in text_ended))

            # Trigger watch loop after another autonomous assistant message arrives: MUST NOT re-emit user inbox.
            while not channel.empty():
                channel.get_nowait()
            con = sqlite3.connect(self.db_path)
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 15, 3, ?, ?)",
                (6, _pb_step15_f20(visible_text="Noch eine Antwort.", thinking_text="more thinking " * 20),
                 _pb_timestamp(self.T0 // 1000 + 20)),
            )
            con.commit()
            con.close()
            time.sleep(0.25)
            later_events = []
            while not channel.empty():
                later_events.append(json.loads(channel.get_nowait()[len("data: "):].strip()))
            later_types = [e["type"] for e in later_events]
            self.assertNotIn("session.inbox.enqueued", later_types)
            self.assertNotIn("session.inbox.delivered", later_types)
            self.assertNotIn("session.revert.committed", later_types)
            self.assertIn("session.text.ended", later_types)
        finally:
            self.connector_state.events.unsubscribe(channel)
            tui.close()
            os.close(r_fd)
            os.close(w_fd)

    def test_watch_loop_streams_external_tools_without_false_revert(self):
        # Start watching via GET /message
        self._get(f"/api/session/ses_{CID}/message?order=desc&limit=30")
        channel = self.connector_state.events.subscribe(["session.*"])
        try:
            # External TUI starts a running tool call (status=2) then completes it (status=3).
            con = sqlite3.connect(self.db_path)
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 132, 2, ?, ?)",
                (2, _pb_step132_tool("call_ext_1", "edit_file", '{"Path":"/x"}', status=2),
                 _pb_timestamp(self.T0 // 1000 + 5)),
            )
            con.commit()
            con.close()
            time.sleep(0.15)

            con = sqlite3.connect(self.db_path)
            con.execute(
                "UPDATE steps SET status = 3, step_payload = ? WHERE idx = 2",
                (_pb_step132_tool("call_ext_1", "edit_file", '{"Path":"/x"}',
                                  status=3, output_text="edited"),),
            )
            con.commit()
            con.close()
            time.sleep(0.2)

            events = []
            while not channel.empty():
                events.append(json.loads(channel.get_nowait()[len("data: "):].strip()))
            types = [e["type"] for e in events]
            self.assertIn("session.tool.called", types, f"Watcher missed tool.called: {types}")
            self.assertIn("session.tool.success", types, f"Watcher missed tool.success: {types}")
            self.assertNotIn("session.revert.committed", types,
                             f"Tool completion must NOT trigger false revert: {events}")

            # Streaming step_type=15 (status=2 -> status=3) must also update in place without revert.
            while not channel.empty():
                channel.get_nowait()
            con = sqlite3.connect(self.db_path)
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 15, 2, ?, ?)",
                (3, _pb_step15_f20(visible_text="Teil 1", thinking_text="internal 1 " * 20),
                 _pb_timestamp(self.T0 // 1000 + 6)),
            )
            con.commit()
            con.close()
            time.sleep(0.15)
            con = sqlite3.connect(self.db_path)
            con.execute(
                "UPDATE steps SET status = 3, step_payload = ? WHERE idx = 3",
                (_pb_step15_f20(visible_text="Teil 1 und Teil 2.", thinking_text="internal 2 " * 20),),
            )
            con.commit()
            con.close()
            time.sleep(0.2)
            stream_events = []
            while not channel.empty():
                stream_events.append(json.loads(channel.get_nowait()[len("data: "):].strip()))
            stream_types = [e["type"] for e in stream_events]
            self.assertNotIn("session.revert.committed", stream_types,
                             f"Streaming step_type=15 caused false revert: {stream_events}")
            ended_texts = [e["data"]["text"] for e in stream_events if e["type"] == "session.text.ended"]
            self.assertIn("Teil 1 und Teil 2.", ended_texts)
            self.assertFalse(any("internal" in t for t in ended_texts))
        finally:
            self.connector_state.events.unsubscribe(channel)

    def test_prompt_reconciles_with_terminal_draft_prefix(self):
        """If the PC terminal held draft chars (e.g. 'ü'), client_id still binds to step 14."""
        r_fd, w_fd = os.pipe()
        tui = tui_bridge.TuiControlServer(
            master_fd=w_fd, cid=CID, directory=self.tui_dir.name, submit_delay=0.01
        )
        client_id = "msg_client_prefix_777"
        try:
            status, _ = self._post(
                f"/api/session/ses_{CID}/prompt",
                {"id": client_id, "text": "okay diese Nachricht wurde in der App gesendet"},
            )
            self.assertEqual(status, 200)
            deadline = time.monotonic() + 5.0
            pty_bytes = b""
            while time.monotonic() < deadline and not pty_bytes.endswith(b"\r"):
                pty_bytes += os.read(r_fd, 4096)

            con = sqlite3.connect(self.db_path)
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 14, 3, ?, ?)",
                (2, _pb_step14_f19("üokay diese Nachricht wurde in der App gesendet", "ctx"),
                 _pb_timestamp(self.T0 // 1000 + 10)),
            )
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 15, 3, ?, ?)",
                (3, _pb_step15_f20(visible_text="Antwort nach Terminal-Präfix."),
                 _pb_timestamp(self.T0 // 1000 + 11)),
            )
            con.commit()
            con.close()

            wait_status, _ = self._post(f"/api/experimental/session/ses_{CID}/wait", {})
            self.assertEqual(wait_status, 204)

            res = self._get(f"/api/session/ses_{CID}/message?order=asc&limit=50")
            msgs = res["data"]
            user_msgs = [m for m in msgs if m["type"] == "user" and "diese Nachricht wurde in der App gesendet" in m["text"]]
            self.assertEqual(len(user_msgs), 1)
            self.assertEqual(
                user_msgs[0]["id"], client_id,
                f"Prefixed user turn lost client_id (leaves local row pinned at bottom): {user_msgs[0]}",
            )
        finally:
            tui.close()
            os.close(r_fd)
            os.close(w_fd)

    def test_immediate_inbox_get_after_prompt_has_no_delivered_race(self):
        """Immediate GET /inbox after idle POST /prompt (resume=True) must not resurrect pending."""
        # Slow down worker startup deterministically inside _run_prompt by holding conv_lock?
        # Even simpler: check both resume=True (idle -> immediate empty inbox) and resume=False (stays queued).
        res_queued_id = "msg_resume_false_1"
        st_q, _ = self._post(
            f"/api/session/ses_{CID}/prompt",
            {"id": res_queued_id, "text": "später ausführen", "resume": False},
        )
        self.assertEqual(st_q, 200)
        inbox_q = self._get(f"/api/session/ses_{CID}/inbox")["data"]
        self.assertEqual([x["id"] for x in inbox_q], [res_queued_id])

        # Clean pending state and test immediate resume=True on an idle session under lock contention.
        self.connector_state.mark_inbox_delivered(f"ses_{CID}", res_queued_id)
        conv_lock = self.connector_state.conversation_lock(CID)
        conv_lock.acquire()
        try:
            imm_id = "msg_immediate_race_2"
            st_i, _ = self._post(
                f"/api/session/ses_{CID}/prompt",
                {"id": imm_id, "text": "sofort starten"},
            )
            self.assertEqual(st_i, 200)
            inbox_i = self._get(f"/api/session/ses_{CID}/inbox")["data"]
            self.assertEqual(
                inbox_i, [],
                f"Immediate GET /inbox after resume=True prompt must not return delivered-bound item: {inbox_i}",
            )
        finally:
            conv_lock.release()
            self._post(f"/api/experimental/session/ses_{CID}/wait", {})


class TestOpenCodeDirectoryBrowseAndProjectFlow(unittest.TestCase):
    """Directory browser (`fs.list`), project registration (`location`), and worktrees."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = tempfile.TemporaryDirectory()
        self.conv_dir = os.path.join(self.tmp.name, "convs")
        self.ws_dir = os.path.join(self.tmp.name, "workspace_a")
        self.sibling_dir = os.path.join(self.tmp.name, "workspace_b")
        os.makedirs(self.conv_dir)
        os.makedirs(self.ws_dir)
        os.makedirs(self.sibling_dir)
        with open(os.path.join(self.ws_dir, "local.txt"), "w") as handle:
            handle.write("hello")
        with open(os.path.join(self.sibling_dir, "sib.txt"), "w") as handle:
            handle.write("sibling")

        _steps_db(os.path.join(self.conv_dir, f"{CID}.db"), [
            (0, 14, _pb_string(1, CID) + _pb_string(5, "Hallo Projekt"), _pb_timestamp(1_700_000_000)),
            (1, 15, _pb_string(1, "Alles klar"), _pb_timestamp(1_700_000_001)),
        ])
        self.summaries = os.path.join(self.tmp.name, "summaries.db")
        _summaries_db(self.summaries, [
            (CID, "Workspace A", "Hallo Projekt", 2, "2026-12-13 09:00:00+00:00",
             json.dumps([f"file://{self.ws_dir}"]), ""),
        ])
        self.server = serve(
            port=0,
            password="pw",
            conv_dir=self.conv_dir,
            summaries_db=self.summaries,
            state_dir=self.state.name,
        )
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()
        self.state.cleanup()

    def _req(self, path, method="GET", body=None):
        headers = {
            "Authorization": "Basic " + b64encode(b":pw").decode(),
        }
        data = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", data=data, headers=headers, method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                raw = resp.read()
                return resp.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as err:
            raw = err.read()
            return err.code, (json.loads(raw) if raw else None)

    def test_fs_list_browses_root_parent_and_sibling_while_fs_read_stays_confined(self):
        loc_q = quote(self.ws_dir, safe="")
        st_root, pl_root = self._req(f"/api/fs/list?location%5Bdirectory%5D={loc_q}&path=%2F")
        self.assertEqual(st_root, 200)
        self.assertEqual(pl_root["location"]["directory"], self.ws_dir)
        dir_entries = [e for e in pl_root["data"] if e["type"] == "directory"]
        self.assertTrue(len(dir_entries) > 0)
        self.assertTrue(all(e["path"].endswith("/") for e in dir_entries))

        st_parent, pl_parent = self._req(f"/api/fs/list?location%5Bdirectory%5D={loc_q}&path=..")
        self.assertEqual(st_parent, 200)
        names = [e["path"] for e in pl_parent["data"]]
        self.assertTrue(any("workspace_b/" in p for p in names))

        st_escape, _ = self._req(f"/api/fs/read/../workspace_b/sib.txt?location%5Bdirectory%5D={loc_q}")
        self.assertEqual(st_escape, 404)

    def test_new_project_pick_git_repo_and_worktree_and_persist_across_restart(self):
        import subprocess
        git_proj = os.path.join(self.tmp.name, "picked_repo")
        os.makedirs(git_proj)
        subprocess.run(["git", "-C", git_proj, "init"], check=True, capture_output=True)
        subprocess.run(["git", "-C", git_proj, "config", "user.email", "t@example.com"], check=True)
        subprocess.run(["git", "-C", git_proj, "config", "user.name", "Test"], check=True)
        with open(os.path.join(git_proj, "README.md"), "w") as handle:
            handle.write("hi\n")
        subprocess.run(["git", "-C", git_proj, "add", "README.md"], check=True)
        subprocess.run(["git", "-C", git_proj, "commit", "-m", "init"], check=True, capture_output=True)

        q = quote(git_proj, safe="")
        st_loc, pl_loc = self._req(f"/api/location?location%5Bdirectory%5D={q}")
        self.assertEqual(st_loc, 200)
        pid = pl_loc["project"]["id"]

        st_prj, pl_prj = self._req("/api/project")
        self.assertEqual(st_prj, 200)
        matched = [p for p in pl_prj if p["id"] == pid]
        self.assertEqual(len(matched), 1)
        self.assertEqual(matched[0]["canonical"], git_proj)
        self.assertEqual(matched[0]["vcs"], "git")

        st_ses, pl_ses = self._req(
            "/api/session",
            method="POST",
            body={"title": "Picked Session", "location": {"directory": git_proj}},
        )
        self.assertEqual(st_ses, 200)
        self.assertEqual(pl_ses["data"]["location"]["directory"], git_proj)
        self.assertEqual(pl_ses["data"]["projectID"], pid)
        created_sid = pl_ses["data"]["id"]

        st_wt0, pl_wt0 = self._req(f"/api/worktree?projectID={pid}")
        self.assertEqual(st_wt0, 200)
        self.assertIn(git_proj, [w["directory"] for w in pl_wt0])

        wt_dir = os.path.join(self.tmp.name, "wt_feature")
        st_wt_new, pl_wt_new = self._req(
            "/api/worktree",
            method="POST",
            body={"projectID": pid, "branch": "feat-1", "directory": wt_dir},
        )
        self.assertEqual(st_wt_new, 200)
        self.assertEqual(pl_wt_new["directory"], wt_dir)
        self.assertTrue(os.path.isdir(wt_dir))

        st_wt1, pl_wt1 = self._req(f"/api/worktree?projectID={pid}")
        self.assertIn(os.path.realpath(wt_dir), [os.path.realpath(w["directory"]) for w in pl_wt1])

        st_wt_del, _ = self._req(
            "/api/worktree",
            method="DELETE",
            body={"projectID": pid, "directory": wt_dir, "force": True},
        )
        self.assertEqual(st_wt_del, 204)

        self.server.shutdown()
        self.server.server_close()
        self.server = serve(
            port=0,
            password="pw",
            conv_dir=self.conv_dir,
            summaries_db=self.summaries,
            state_dir=self.state.name,
        )
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

        st_prj2, pl_prj2 = self._req("/api/project")
        self.assertEqual(st_prj2, 200)
        self.assertIn(pid, [p["id"] for p in pl_prj2])
        st_sget, pl_sget = self._req(f"/api/session/{created_sid}")
        self.assertEqual(st_sget, 200)
        self.assertEqual(pl_sget["data"]["title"], "Picked Session")


class TestOpenCodeRenameArchiveForkAndRoutes(unittest.TestCase):
    """Verify persistent rename, archive, delete, SQLite fork, and extended parity routes."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = tempfile.TemporaryDirectory()
        self.conv_dir = os.path.join(self.tmp.name, "convs")
        self.ws_dir = os.path.join(self.tmp.name, "proj")
        self.other_dir = os.path.join(self.tmp.name, "other_proj")
        self.skills_root = os.path.join(self.tmp.name, "skills")
        os.makedirs(self.conv_dir)
        os.makedirs(self.ws_dir)
        os.makedirs(self.other_dir)
        sample_skill = os.path.join(self.skills_root, "demo-skill")
        os.makedirs(sample_skill)
        with open(os.path.join(sample_skill, "SKILL.md"), "w") as handle:
            handle.write("---\nname: demo-skill\ndescription: Demo\n---\nBody\n")
        with open(os.path.join(sample_skill, "helper.txt"), "w") as handle:
            handle.write("skill-helper-data")

        db_path = os.path.join(self.conv_dir, f"{CID}.db")
        _steps_db(db_path, [
            (0, 14, _pb_string(1, CID) + _pb_string(5, "Erste Frage"), _pb_timestamp(1_700_000_000)),
            (1, 15, _pb_string(1, "Erste Antwort"), _pb_timestamp(1_700_000_001)),
            (2, 14, _pb_string(1, CID) + _pb_string(5, "Zweite Frage"), _pb_timestamp(1_700_000_002)),
            (3, 15, _pb_string(1, "Zweite Antwort"), _pb_timestamp(1_700_000_003)),
        ])
        con = sqlite3.connect(db_path)
        con.execute("CREATE TABLE trajectory_meta (trajectory_id text, cascade_id text)")
        con.execute("INSERT INTO trajectory_meta (trajectory_id, cascade_id) VALUES (?, ?)", ("traj-1", CID))
        con.commit()
        con.close()

        self.summaries = os.path.join(self.tmp.name, "summaries.db")
        _summaries_db(self.summaries, [
            (CID, "Alter Titel", "Erste Frage", 4, "2026-12-13 09:00:00+00:00",
             json.dumps([f"file://{self.ws_dir}"]), ""),
        ])
        self.server = serve(
            port=0,
            password="pw",
            conv_dir=self.conv_dir,
            summaries_db=self.summaries,
            state_dir=self.state.name,
            skill_dirs=[self.skills_root],
        )
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()
        self.state.cleanup()

    def _req(self, path, method="GET", body=None):
        headers = {"Authorization": "Basic " + b64encode(b":pw").decode()}
        data = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", data=data, headers=headers, method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                raw = resp.read()
                return resp.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as err:
            raw = err.read()
            return err.code, (json.loads(raw) if raw else None)

    def _collect_sse_during(self, fn):
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/api/event",
            headers={"Authorization": "Basic " + b64encode(b":pw").decode()},
        )
        events = []
        ready = threading.Event()

        def reader():
            with urllib.request.urlopen(req, timeout=5) as resp:
                ready.set()
                while True:
                    line = resp.readline()
                    if not line:
                        break
                    text = line.decode("utf-8", errors="replace").strip()
                    if text.startswith("data: "):
                        evt = json.loads(text[6:])
                        events.append(evt)
                        if evt.get("type") == "sentinel":
                            break

        t = threading.Thread(target=reader, daemon=True)
        t.start()
        ready.wait(timeout=3)
        time.sleep(0.05)
        result = fn()
        time.sleep(0.08)
        self.server.connector_state.events.publish("sentinel", {})
        t.join(timeout=2)
        return result, events

    def test_rename_persists_across_restart_and_emits_session_renamed(self):
        def do_rename():
            return self._req(
                f"/api/session/ses_{CID}",
                method="PATCH",
                body={"title": "Mein Umbenannter Chat"},
            )

        (st, _), events = self._collect_sse_during(do_rename)
        self.assertEqual(st, 204)
        renamed = [e for e in events if e.get("type") == "session.renamed"]
        self.assertEqual(len(renamed), 1)
        self.assertEqual(renamed[0]["data"], {"sessionID": f"ses_{CID}", "title": "Mein Umbenannter Chat"})

        _, info = self._req(f"/api/session/ses_{CID}")
        self.assertEqual(info["data"]["title"], "Mein Umbenannter Chat")

        self.server.shutdown()
        self.server.server_close()
        self.server = serve(
            port=0,
            password="pw",
            conv_dir=self.conv_dir,
            summaries_db=self.summaries,
            state_dir=self.state.name,
            skill_dirs=[self.skills_root],
        )
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

        _, info2 = self._req(f"/api/session/ses_{CID}")
        self.assertEqual(info2["data"]["title"], "Mein Umbenannter Chat")
        _, lst = self._req("/api/session")
        self.assertEqual(lst["data"][0]["title"], "Mein Umbenannter Chat")

        st_regen, _ = self._req(f"/api/session/ses_{CID}", method="PATCH", body={"title": ""})
        self.assertEqual(st_regen, 204)
        _, info3 = self._req(f"/api/session/ses_{CID}")
        self.assertEqual(info3["data"]["title"], "Erste Frage")

    def test_archive_unarchive_metadata_and_delete(self):
        st_arch, _ = self._req(
            f"/api/session/ses_{CID}", method="PATCH", body={"archived": True, "metadata": {"pin": True}},
        )
        self.assertEqual(st_arch, 204)
        _, active_list = self._req("/api/session?archived=false")
        self.assertEqual(active_list["data"], [])
        _, archived_list = self._req("/api/session?archived=true")
        self.assertEqual(len(archived_list["data"]), 1)
        self.assertEqual(archived_list["data"][0]["metadata"], {"pin": True})

        st_unarch, _ = self._req(f"/api/session/ses_{CID}", method="PATCH", body={"archived": False})
        self.assertEqual(st_unarch, 204)
        _, active2 = self._req("/api/session?archived=false")
        self.assertEqual(len(active2["data"]), 1)

        st_del, _ = self._req(f"/api/session/ses_{CID}", method="DELETE")
        self.assertEqual(st_del, 204)
        self.assertEqual(self._req(f"/api/session/ses_{CID}")[0], 404)

    def test_fork_full_and_partial_before_message_clones_sqlite_db(self):
        _, orig_msgs_payload = self._req(f"/api/session/ses_{CID}/message?order=asc&limit=20")
        orig_msgs = orig_msgs_payload["data"]
        second_user_id = next(m["id"] for m in orig_msgs if m["type"] == "user" and m["text"] == "Zweite Frage")
        first_msg_id = orig_msgs[0]["id"]

        def do_partial():
            return self._req(f"/api/session/ses_{CID}/fork", method="POST", body={"before": second_user_id})

        (st_p, pl_p), ev_p = self._collect_sse_during(do_partial)
        self.assertEqual(st_p, 200)
        fork_info = pl_p["data"]
        self.assertNotIn("parentID", fork_info)
        self.assertEqual(fork_info["fork"]["sessionID"], f"ses_{CID}")
        self.assertEqual(fork_info["fork"]["boundary"], {"type": "before", "messageID": second_user_id})
        self.assertTrue(fork_info["title"].endswith("(fork #1)"))
        self.assertTrue(any(e["type"] == "session.forked" and e["data"]["sessionID"] == fork_info["id"] for e in ev_p))

        _, fork_msgs = self._req(f"/api/session/{fork_info['id']}/message?order=asc&limit=20")
        texts = [m.get("text") or m["content"][0]["text"] for m in fork_msgs["data"] if m["type"] in ("user", "assistant")]
        self.assertEqual(texts, ["Erste Frage", "Erste Antwort"])

        fork_cid = fork_info["id"][4:]
        con = sqlite3.connect(os.path.join(self.conv_dir, f"{fork_cid}.db"))
        cascade = con.execute("SELECT cascade_id FROM trajectory_meta").fetchone()[0]
        con.close()
        self.assertEqual(cascade, fork_cid)

        st_f, pl_f = self._req(f"/api/session/{fork_info['id']}/fork", method="POST", body={})
        self.assertEqual(st_f, 200)
        self.assertTrue(pl_f["data"]["title"].endswith("(fork #2)"))

        self.assertEqual(self._req(f"/api/session/ses_{CID}/fork", method="POST", body={"before": first_msg_id})[0], 400)
        self.assertEqual(self._req(f"/api/session/ses_{CID}/fork", method="POST", body={"before": "msg_missing"})[0], 404)
        self.assertEqual(self._req("/api/session/ses_00000000-0000-0000-0000-000000000000/fork", method="POST", body={})[0], 404)

    def test_protocol_parity_endpoints(self):
        st_sec, pl_sec = self._req(
            "/api/experimental/secret",
            method="PUT",
            body={"name": "MY_TEST_SECRET", "value": "supersecret-value", "scope": "global"},
        )
        self.assertEqual(st_sec, 200)
        self.assertEqual(pl_sec["data"]["name"], "MY_TEST_SECRET")
        self.assertNotIn("value", pl_sec["data"])
        _, pl_list = self._req("/api/experimental/secret")
        self.assertEqual([s["name"] for s in pl_list["data"]], ["MY_TEST_SECRET"])

        st_sh, pl_sh = self._req(
            "/api/shell",
            method="POST",
            body={"command": "printf '%s' \"$MY_TEST_SECRET\"", "cwd": self.ws_dir},
        )
        self.assertEqual(st_sh, 200)
        sh_id = pl_sh["data"]["id"]
        deadline = time.time() + 3.0
        output_text = ""
        while time.time() < deadline:
            st_out, pl_out = self._req(f"/api/shell/{sh_id}/output")
            self.assertEqual(st_out, 200)
            if pl_out["data"]["status"] != "running":
                output_text = pl_out["data"]["output"]
                break
            time.sleep(0.05)
        self.assertEqual(output_text, "supersecret-value")
        self.assertEqual(self._req("/api/experimental/secret?name=MY_TEST_SECRET&scope=global", method="DELETE")[0], 204)

        self.assertEqual(self._req("/api/provider")[0], 200)
        self.assertEqual(self._req("/api/provider/antigravity")[0], 200)
        st_sk, pl_sk = self._req("/api/skill")
        self.assertEqual(st_sk, 200)
        self.assertEqual([s["id"] for s in pl_sk["data"]], ["demo-skill"])
        st_skf, pl_skf = self._req("/api/experimental/skill/demo-skill/file/helper.txt")
        self.assertEqual(st_skf, 200)
        self.assertEqual(pl_skf["content"], "skill-helper-data")
        self.assertEqual(self._req("/api/experimental/skill/demo-skill/file/../../etc/passwd")[0], 404)
        self.assertIn("env_secrets", self._req("/api/experimental/flag")[1]["data"])
        self.assertIsNone(self._req("/api/experimental/usage/limits")[1]["data"])
        self.assertEqual(self._req("/api/experimental/config", method="PATCH", body={"theme": "dark"})[1]["data"]["theme"], "dark")

        self.assertEqual(self._req("/api/mcp", method="PUT", body={"name": "localmcp", "command": ["echo"]})[0], 200)
        self.assertEqual(self._req("/api/mcp/localmcp/disable", method="POST")[1]["data"]["status"], "disabled")

        st_exp, pl_exp = self._req(f"/api/experimental/session/ses_{CID}/export")
        self.assertEqual(st_exp, 200)
        self.assertGreaterEqual(len(pl_exp["data"]["messages"]), 4)
        st_imp, pl_imp = self._req("/api/experimental/session/import", method="POST", body=pl_exp["data"])
        self.assertEqual(st_imp, 200)
        imp_id = pl_imp["data"]["id"]
        self.assertGreaterEqual(len(self._req(f"/api/session/{imp_id}/message")[1]["data"]), 4)
        self.assertGreaterEqual(self._req("/api/experimental/session/stats")[1]["data"]["sessions"], 1)

        self.assertEqual(self._req(f"/api/session/ses_{CID}/move", method="POST", body={"location": {"directory": self.other_dir}})[0], 204)
        self.assertEqual(self._req(f"/api/session/ses_{CID}")[1]["data"]["location"]["directory"], self.other_dir)
        self.assertEqual(self._req(f"/api/session/ses_{CID}/agent", method="POST", body={"agent": "plan"})[0], 204)
        self.assertEqual(self._req(f"/api/session/ses_{CID}/model", method="POST", body={"id": "gemini-3", "providerID": "antigravity"})[0], 204)
        self.assertEqual(self._req(f"/api/session/ses_{CID}/environment", method="PUT", body={"FOO": "bar"})[1]["data"], {"FOO": "bar"})
        self.assertEqual(self._req(f"/api/session/ses_{CID}/context")[0], 200)

        st_pc, pl_pc = self._req(f"/api/session/ses_{CID}/permission", method="POST", body={"action": "bash", "resources": ["/tmp"]})
        self.assertEqual(st_pc, 200)
        req_id = pl_pc["data"]["id"]
        self.assertEqual(self._req(f"/api/session/ses_{CID}/permission/{req_id}", method="POST", body={"decision": "always"})[0], 204)
        self.assertEqual(len(self._req("/api/permission/saved")[1]["data"]), 1)

        q_ws = quote(self.ws_dir, safe="")
        self.assertEqual(self._req(f"/api/experimental/fs/write?location%5Bdirectory%5D={q_ws}", method="POST", body={"path": "new.txt", "content": "ok"})[0], 204)
        self.assertEqual(self._req(f"/api/experimental/fs/write?location%5Bdirectory%5D={q_ws}", method="POST", body={"path": "../escape.txt", "content": "no"})[0], 403)


class TestTuiDraftBufferAndIsolation(unittest.TestCase):
    """Terminal user draft input must never merge with App-injected prompts."""

    def test_draft_buffer_tracks_utf8_backspace_ctrl_u_and_escape_sequences(self):
        buf = tui_bridge.TuiDraftBuffer()
        buf.feed("ü".encode("utf-8"))
        self.assertEqual(buf.text(), "ü")
        buf.feed(b"abc\x7f\x1b[A!")  # backspace deletes c, arrow-up ignored cleanly
        self.assertEqual(buf.text(), "üab!")
        buf.feed(b"\x15neu")  # Ctrl+U clears draft, then user types 'neu'
        self.assertEqual(buf.text(), "neu")
        buf.feed(b"\r")  # Submit clears draft
        self.assertEqual(buf.text(), "")

    def test_inject_isolated_prompt_clears_and_restores_terminal_draft_over_pty(self):
        import select
        import tty

        master_fd, slave_fd = pty.openpty()
        tty.setraw(slave_fd)
        tmp = tempfile.TemporaryDirectory()
        server = tui_bridge.TuiControlServer(
            master_fd=master_fd,
            cid=CID,
            directory=tmp.name,
            submit_delay=0.01,
            clear_delay=0.01,
            restore_delay=0.01,
        )
        try:
            # Simulate user typing 'ü' in the Terminal TUI before App sends a prompt
            server.write_user_bytes("ü".encode("utf-8"))
            self.assertEqual(server.draft_text(), "ü")

            ok, err = tui_bridge.send_tui_prompt(
                CID, "Nachricht aus der App", directory=tmp.name
            )
            self.assertTrue(ok, err)
            self.assertIsNone(err)

            # Drain whatever bytes were written to master_fd (read from raw slave_fd).
            chunks = []
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline:
                r, _, _ = select.select([slave_fd], [], [], 0.1)
                if not r:
                    if chunks:
                        break
                    continue
                chunks.append(os.read(slave_fd, 4096))
            raw = b"".join(chunks)
            # Clear happened before the bracketed App prompt + '\r', and 'ü' was restored after '\r'
            self.assertIn(b"\x1b[200~Nachricht aus der App\x1b[201~\r", raw)
            idx_prompt = raw.index(b"\x1b[200~Nachricht aus der App\x1b[201~\r")
            prefix = raw[:idx_prompt]
            suffix = raw[idx_prompt + len(b"\x1b[200~Nachricht aus der App\x1b[201~\r"):]
            self.assertIn(b"\x15", prefix)
            self.assertIn("ü".encode("utf-8"), suffix)
            self.assertEqual(server.draft_text(), "ü")
        finally:
            server.close()
            os.close(master_fd)
            os.close(slave_fd)
            tmp.cleanup()


class TestToolDiffTodoAndSubagentNormalization(unittest.TestCase):
    """Tool calls for edit/write/update_steps/task_boundary/invoke_subagent match OpenCode UI."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, f"{CID}.db")
        _steps_db(self.db_path, [
            (0, 14, _pb_string(1, CID) + _pb_string(5, "Bitte Code ändern und Tasks pflegen")),
            (1, 132, _pb_step132_tool(
                "call_edit_1", "replace_file_content",
                json.dumps({
                    "TargetFile": "/tmp/demo.py",
                    "TargetContent": "old_line = 1\nkeep = 2",
                    "ReplacementContent": "new_line = 99\nkeep = 2",
                }),
                output_text="Updated /tmp/demo.py", status=3,
            )),
            (2, 132, _pb_step132_tool(
                "call_write_1", "write_file",
                json.dumps({
                    "Path": "/tmp/new_mod.py",
                    "Content": "print('hi')\nprint('bye')\n",
                }),
                output_text="Created /tmp/new_mod.py", status=3,
            )),
            (3, 132, _pb_step132_tool(
                "call_todo_1", "update_steps",
                json.dumps({
                    "steps": [
                        {"title": "Diffs normalisieren", "status": "done"},
                        {"title": "Tasks in App anzeigen", "status": "in_progress"},
                        {"title": "Queue testen", "status": "pending"},
                    ]
                }),
                output_text="OK", status=3,
            )),
            (4, 132, _pb_step132_tool(
                "call_sub_1", "invoke_subagent",
                json.dumps({"Role": "Test Reviewer", "Prompt": "Prüfe den Diff"}),
                output_text="Sieht gut aus", status=3,
            )),
        ])
        self.server = serve(
            port=0, password="pw", conv_dir=self.tmp.name,
            state_dir=self.state.name, agy_command=["true"],
        )
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        time.sleep(0.1)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()
        self.state.cleanup()

    def _get(self, path):
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}")
        req.add_header("Authorization", "Basic " + b64encode(b"opencode:pw").decode())
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read().decode())

    def test_messages_expose_edit_diffs_write_todowrite_and_subagent(self):
        msgs = self._get(f"/api/session/ses_{CID}/message")["data"]
        tools = {}
        for m in msgs:
            if m.get("type") == "assistant":
                for p in m.get("content") or []:
                    if p.get("type") == "tool":
                        tools[p["id"]] = p

        # Edit tool: unified diff metadata + oldString/newString
        edit_part = tools["call_edit_1"]
        self.assertEqual(edit_part["name"], "edit")
        self.assertEqual(edit_part["state"]["input"]["path"], "/tmp/demo.py")
        self.assertEqual(edit_part["state"]["input"]["oldString"], "old_line = 1\nkeep = 2")
        self.assertEqual(edit_part["state"]["input"]["newString"], "new_line = 99\nkeep = 2")
        files_meta = edit_part["state"]["metadata"].get("files") or []
        self.assertEqual(len(files_meta), 1)
        self.assertEqual(files_meta[0]["additions"], 1)
        self.assertEqual(files_meta[0]["deletions"], 1)
        self.assertIn("-old_line = 1", files_meta[0]["patch"])
        self.assertIn("+new_line = 99", files_meta[0]["patch"])

        # Write tool: path/content + added file metadata
        write_part = tools["call_write_1"]
        self.assertEqual(write_part["name"], "write")
        self.assertEqual(write_part["state"]["input"]["path"], "/tmp/new_mod.py")
        self.assertIn("print('hi')", write_part["state"]["input"]["content"])
        self.assertEqual(write_part["state"]["metadata"]["files"][0]["status"], "added")

        # Todo tool (`update_steps` -> `todowrite`) matching OpenCode SessionTodoPill
        todo_part = tools["call_todo_1"]
        self.assertEqual(todo_part["name"], "todowrite")
        todos = todo_part["state"]["input"]["todos"]
        self.assertEqual(todos, [
            {"content": "Diffs normalisieren", "status": "completed"},
            {"content": "Tasks in App anzeigen", "status": "in_progress"},
            {"content": "Queue testen", "status": "pending"},
        ])

        # Subagent normalized
        sub_part = tools["call_sub_1"]
        self.assertEqual(sub_part["name"], "subagent")
        self.assertEqual(sub_part["state"]["input"]["description"], "Test Reviewer")


class TestAccountsCatalogAndModelSelection(unittest.TestCase):
    """Account/provider/model lists and per-session execution routing."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = tempfile.TemporaryDirectory()
        _steps_db(os.path.join(self.tmp.name, f"{CID}.db"), [
            (0, 14, _pb_string(1, CID) + _pb_string(5, "Hallo")),
        ])
        # Mock OpenCode Go Gateway `/v1beta/models` endpoint
        class _GoHandler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                return

            def do_GET(self):
                if self.path == "/v1beta/models":
                    payload = json.dumps({
                        "models": [
                            {"name": "models/kimi-k3", "displayName": "Kimi K3"},
                            {"name": "models/glm-5.3", "displayName": "GLM 5.3"},
                        ]
                    }).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                else:
                    self.send_response(404)
                    self.end_headers()

        self.go_server = HTTPServer(("127.0.0.1", 0), _GoHandler)
        go_port = self.go_server.server_address[1]
        threading.Thread(target=self.go_server.serve_forever, daemon=True).start()

        self.accounts_file = os.path.join(self.tmp.name, "accounts.json")
        with open(self.accounts_file, "w", encoding="utf-8") as fh:
            json.dump({
                "_active": 0,
                "accounts": [
                    {"name": "alice@gmail.com", "provider": "google", "env": {"HOME": os.path.join(self.tmp.name, "alice")}},
                    {"name": "bob@gmail.com", "provider": "google", "env": {"HOME": os.path.join(self.tmp.name, "bob")}},
                    {
                        "name": "opencode-go",
                        "provider": "custom",
                        "model": "deepseek-v4.1-flash",
                        "base_url": f"http://127.0.0.1:{go_port}/v1",
                    },
                ],
            }, fh)

        self.settings_file = os.path.join(self.tmp.name, "settings.json")
        with open(self.settings_file, "w", encoding="utf-8") as fh:
            json.dump({"model": "gemini-4-hydrogen-medium"}, fh)

        self.calls_log = os.path.join(self.tmp.name, "exec_calls.jsonl")
        self.fake = os.path.join(self.tmp.name, "fake-agy")
        with open(self.fake, "w", encoding="utf-8") as fh:
            fh.write(
                "#!/usr/bin/env python3\n"
                "import json, os, sys\n"
                f"with open({self.calls_log!r}, 'a') as f:\n"
                "    f.write(json.dumps({'argv': sys.argv[1:], 'agy_model': os.environ.get('AGY_MODEL'), 'home': os.environ.get('HOME')}) + '\\n')\n"
                "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'response': 'ok'}}))\n"
            )
        os.chmod(self.fake, 0o755)

        self.server = serve(
            port=0, password="pw", conv_dir=self.tmp.name,
            state_dir=self.state.name, agy_command=[self.fake],
            accounts_path=self.accounts_file, settings_path=self.settings_file,
            enable_live_probes=True,
        )
        # Ensure live Go probe hits our mock Go server (skip subprocess `agy models`).
        self.server.connector_state.catalog._google_cache = (time.monotonic(), [("gemini-3.1-pro", "Gemini 3.1 Pro")])
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        time.sleep(0.1)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.go_server.shutdown()
        self.go_server.server_close()
        self.tmp.cleanup()
        self.state.cleanup()

    def _req(self, path, method="GET", body=None):
        data = None if body is None else json.dumps(body).encode("utf-8")
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", method=method, data=data)
        req.add_header("Authorization", "Basic " + b64encode(b"opencode:pw").decode())
        if data is not None:
            req.add_header("Content-Type", "application/json")
        with urllib.request.urlopen(req, timeout=5) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else None)

    def test_agents_providers_models_and_execution_routing(self):
        _, agents_pl = self._req("/api/agent")
        agent_ids = [a["id"] for a in agents_pl["data"]]
        self.assertEqual(agent_ids, ["auto", "alice@gmail.com", "bob@gmail.com", "opencode-go"])
        self.assertNotIn("antigravity", agent_ids)

        _, prov_pl = self._req("/api/provider")
        prov_ids = [p["id"] for p in prov_pl["data"]]
        self.assertEqual(prov_ids, ["google", "opencode-go"])

        _, mod_pl = self._req("/api/model")
        model_pairs = {(m["providerID"], m["id"]) for m in mod_pl["data"]}
        self.assertIn(("google", "gemini-4-hydrogen-medium"), model_pairs)
        self.assertIn(("google", "gemini-3.1-pro"), model_pairs)
        self.assertIn(("opencode-go", "kimi-k3"), model_pairs)
        self.assertIn(("opencode-go", "glm-5.3"), model_pairs)
        self.assertIn(("opencode-go", "deepseek-v4.1-flash"), model_pairs)
        self.assertTrue(all((m["time"].get("released") or 0) > 0 for m in mod_pl["data"]))

        # Select opencode-go agent -> auto-switches session model to opencode-go default
        self.assertEqual(self._req(f"/api/session/ses_{CID}/agent", method="POST", body={"agent": "opencode-go"})[0], 204)
        _, ses_info = self._req(f"/api/session/ses_{CID}")
        self.assertEqual(ses_info["data"]["agent"], "opencode-go")
        self.assertEqual(ses_info["data"]["model"]["providerID"], "opencode-go")

        # Choose specific OpenCode Go model `kimi-k3` and execute prompt
        self.assertEqual(
            self._req(f"/api/session/ses_{CID}/model", method="POST", body={"id": "kimi-k3", "providerID": "opencode-go"})[0],
            204,
        )
        self.assertEqual(self._req(f"/api/session/ses_{CID}/prompt", method="POST", body={"text": "Teste Go"})[0], 200)
        self._req(f"/api/experimental/session/ses_{CID}/wait", method="POST", body={})

        # Switch to specific Google account + Gemini model and run another prompt
        self.assertEqual(self._req(f"/api/session/ses_{CID}/agent", method="POST", body={"agent": "bob@gmail.com"})[0], 204)
        self.assertEqual(
            self._req(f"/api/session/ses_{CID}/model", method="POST", body={"id": "gemini-3.1-pro", "providerID": "google"})[0],
            204,
        )
        self.assertEqual(self._req(f"/api/session/ses_{CID}/prompt", method="POST", body={"text": "Teste Google"})[0], 200)
        self._req(f"/api/experimental/session/ses_{CID}/wait", method="POST", body={})

        with open(self.calls_log, encoding="utf-8") as fh:
            calls = [json.loads(line) for line in fh if line.strip()]
        self.assertEqual(len(calls), 2)

        go_argv = calls[0]["argv"]
        self.assertIn("--settings", go_argv)
        self.assertIn("--model", go_argv)
        self.assertEqual(go_argv[go_argv.index("--model") + 1], "kimi-k3")
        settings_path = go_argv[go_argv.index("--settings") + 1]
        with open(settings_path, encoding="utf-8") as sf:
            go_cfg = json.load(sf)
        self.assertEqual(go_cfg["model"], "kimi-k3")
        self.assertIn("kimi-k3", go_cfg["customModelsConfig"]["customModels"])

        google_argv = calls[1]["argv"]
        self.assertNotIn("--settings", google_argv)
        self.assertEqual(google_argv[google_argv.index("--model") + 1], "gemini-3.1-pro")
        self.assertEqual(calls[1]["home"], os.path.join(self.tmp.name, "bob"))


class TestAutoAccountSelectionAndModelNormalization(unittest.TestCase):
    """Auto execution routing skips ineligible slots and normalizes model labels."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.accounts = os.path.join(self.tmp.name, "accounts.json")
        self.quotas = os.path.join(self.tmp.name, "account_quotas.json")
        self.settings = os.path.join(self.tmp.name, "settings.json")
        with open(self.accounts, "w", encoding="utf-8") as fh:
            json.dump({"accounts": [
                {"index": 0, "name": "verify@example.com", "provider": "google",
                 "env": {"TEST_ACCOUNT": "verify"}},
                {"index": 1, "name": "active@example.com", "provider": "google",
                 "env": {"TEST_ACCOUNT": "active"}},
                {"index": 2, "name": "limited@example.com", "provider": "google",
                 "env": {"TEST_ACCOUNT": "limited"}},
                {"index": 3, "name": "nolicense@example.com", "provider": "google",
                 "env": {"TEST_ACCOUNT": "nolicense"}},
                {"index": 4, "name": "opencode-go", "provider": "custom",
                 "model": "deepseek-v4.1-flash", "base_url": "http://127.0.0.1:8849",
                 "env": {"TEST_ACCOUNT": "go"}},
            ]}, fh)
        with open(self.quotas, "w", encoding="utf-8") as fh:
            json.dump({
                "_active": 0,  # unlicensed active slot must be skipped for auto
                "0": {"index": 0, "name": "verify@example.com", "provider": "google",
                      "exhausted_until": 0.0,
                      "rt_quota": {"is_licensed": False, "error": "subscription_required",
                                   "details": "VALIDATION_REQUIRED", "buckets": []}},
                "1": {"index": 1, "name": "active@example.com", "provider": "google",
                      "exhausted_until": 0.0,
                      "rt_quota": {"is_licensed": True, "pct": 81.0,
                                   "buckets": [{"window": "5h", "pct": 81.0},
                                               {"window": "weekly", "pct": 69.0}]}},
                "2": {"index": 2, "name": "limited@example.com", "provider": "google",
                      "exhausted_until": time.time() + 3600.0,
                      "rt_quota": {"is_licensed": True, "pct": 0.7,
                                   "buckets": [{"window": "5h", "pct": 0.7}]}},
                "3": {"index": 3, "name": "nolicense@example.com", "provider": "google",
                      "exhausted_until": 0.0,
                      "rt_quota": {"is_licensed": False, "error": "subscription_required",
                                   "details": "SUBSCRIPTION_REQUIRED", "buckets": []}},
                "4": {"index": 4, "name": "opencode-go", "provider": "custom",
                      "exhausted_until": 0.0,
                      "rt_quota": {"is_licensed": True, "pct": 77.0,
                                   "buckets": [{"window": "rolling", "pct": 87.0},
                                               {"window": "weekly", "pct": 87.0},
                                               {"window": "monthly", "pct": 77.0}]}},
            }, fh)
        with open(self.settings, "w", encoding="utf-8") as fh:
            json.dump({"model": "Gemini 3.8 Flash (Medium)"}, fh)
        self.catalog = accounts_catalog.AccountsCatalog(
            accounts_path=self.accounts,
            quotas_path=self.quotas,
            settings_path=self.settings,
            enable_live_probes=False,
        )

    def tearDown(self):
        self.tmp.cleanup()

    def test_auto_skips_ineligible_slot_and_normalizes_stale_model_label(self):
        flags, env = self.catalog.resolve_execution(
            agent_id="auto (no license)",
            model_id="Gemini 3.8 Flash (Medium)",
            provider_id="google",
            base_env={},
        )
        self.assertEqual(env.get("TEST_ACCOUNT"), "active",
                         f"auto picked an ineligible account: {env}")
        model_arg = flags[flags.index("--model") + 1] if "--model" in flags else None
        self.assertEqual(model_arg, "gemini-4-hydrogen-medium")
        self.assertEqual(env.get("AGY_MODEL"), "gemini-4-hydrogen-medium")
        _, default_model, _ = self.catalog.default_selection()
        self.assertEqual(default_model, "gemini-4-hydrogen-medium")
        model_ids = [m["id"] for m in self.catalog.list_models()]
        self.assertNotIn("Gemini 3.8 Flash (Medium)", model_ids)
        self.assertIn("gemini-4-hydrogen-medium", model_ids)

    def test_explicit_account_and_go_provider_are_honored(self):
        flags, env = self.catalog.resolve_execution(
            agent_id="limited@example.com (5h 1% · limit)",
            model_id="gemini-4-hydrogen-high",
            provider_id="google",
            base_env={},
        )
        self.assertEqual(env.get("TEST_ACCOUNT"), "limited")
        self.assertEqual(flags[flags.index("--model") + 1], "gemini-4-hydrogen-high")

        flags_go, env_go = self.catalog.resolve_execution(
            agent_id="opencode-go (5h 87% · W 87% · M 77%)",
            model_id="kimi-k3",
            provider_id="opencode-go",
            base_env={},
        )
        self.assertEqual(env_go.get("TEST_ACCOUNT"), "go")
        self.assertIn("--settings", flags_go)
        self.assertEqual(flags_go[flags_go.index("--model") + 1], "kimi-k3")

        flags_auto_go, env_auto_go = self.catalog.resolve_execution(
            agent_id="auto", model_id="kimi-k3", provider_id="opencode-go",
            base_env={},
        )
        self.assertEqual(env_auto_go.get("TEST_ACCOUNT"), "go")
        self.assertIn("--settings", flags_auto_go)


class TestAutoAccountQuotaExhaustion(unittest.TestCase):
    """Auto account selection must never pick a Google slot at 0% remaining quota.

    Regression: a slot whose Gemini weekly bucket was 0% (with a disabled 5h
    bucket ~100% or a second 3P model group at 100%) was considered eligible and
    scored by its first 5h bucket, so the OpenCode App's "auto" agent selected
    the exhausted account and hit HTTP 429 instead of the healthy one.
    """

    def _catalog(self, active_idx=4):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        accounts = os.path.join(tmp.name, "accounts.json")
        quotas = os.path.join(tmp.name, "account_quotas.json")
        settings = os.path.join(tmp.name, "settings.json")
        with open(accounts, "w", encoding="utf-8") as fh:
            json.dump({"accounts": [
                {"index": 0, "name": "exhausted@example.com", "provider": "google",
                 "env": {"TEST_ACCOUNT": "exhausted"}},
                {"index": 1, "name": "healthy@example.com", "provider": "google",
                 "env": {"TEST_ACCOUNT": "healthy"}},
                {"index": 2, "name": "opencode-go", "provider": "custom",
                 "model": "deepseek-v4.1-flash", "base_url": "http://127.0.0.1:8849",
                 "env": {"TEST_ACCOUNT": "go"}},
            ]}, fh)
        with open(quotas, "w", encoding="utf-8") as fh:
            json.dump({
                "_active": active_idx,
                "0": {"index": 0, "name": "exhausted@example.com", "provider": "google",
                      "exhausted_until": 0.0,
                      "rt_quota": {"is_licensed": True, "pct": 0.0, "buckets": [
                          {"window": "weekly", "pct": 0.0},
                          {"window": "5h", "pct": 99.98},
                          {"window": "weekly", "pct": 100.0},
                          {"window": "5h", "pct": 100.0},
                      ]}},
                "1": {"index": 1, "name": "healthy@example.com", "provider": "google",
                      "exhausted_until": 0.0,
                      "rt_quota": {"is_licensed": True, "pct": 82.0, "buckets": [
                          {"window": "weekly", "pct": 93.1},
                          {"window": "5h", "pct": 82.0},
                          {"window": "weekly", "pct": 100.0},
                          {"window": "5h", "pct": 100.0},
                      ]}},
                "2": {"index": 2, "name": "opencode-go", "provider": "custom",
                      "exhausted_until": 0.0,
                      "rt_quota": {"is_licensed": True, "pct": 91.0, "buckets": [
                          {"window": "rolling", "pct": 91.0},
                          {"window": "weekly", "pct": 95.0},
                          {"window": "monthly", "pct": 96.0},
                      ]}},
            }, fh)
        with open(settings, "w", encoding="utf-8") as fh:
            json.dump({"model": "gemini-4-hydrogen-medium"}, fh)
        return accounts_catalog.AccountsCatalog(
            accounts_path=accounts,
            quotas_path=quotas,
            settings_path=settings,
            enable_live_probes=False,
        )

    def test_auto_skips_zero_pct_slot_even_with_high_5h_bucket(self):
        catalog = self._catalog(active_idx=2)  # active state is OpenCode Go
        flags, env = catalog.resolve_execution(
            agent_id="auto",
            model_id="gemini-4-hydrogen-medium",
            provider_id="google",
            base_env={},
        )
        self.assertEqual(env.get("TEST_ACCOUNT"), "healthy", env)
        self.assertEqual(flags[flags.index("--model") + 1], "gemini-4-hydrogen-medium")

        # The auto badge must advertise the same healthy account.
        agents = catalog.list_agents()
        auto_id = agents[0]["id"]
        self.assertIn("healthy", auto_id)
        self.assertNotIn("exhausted", auto_id)

    def test_auto_skips_exhausted_active_slot(self):
        catalog = self._catalog(active_idx=0)  # active points at the 0% account
        _, env = catalog.resolve_execution(
            agent_id="auto",
            model_id="gemini-4-hydrogen-medium",
            provider_id="google",
            base_env={},
        )
        self.assertEqual(env.get("TEST_ACCOUNT"), "healthy", env)
        auto_id = catalog.list_agents()[0]["id"]
        self.assertIn("healthy", auto_id)
        self.assertNotIn("exhausted", auto_id)

    def test_bucket_fallback_detects_zero_weekly_without_pct_field(self):
        slot = {
            "name": "bucket-only@example.com",
            "rt_quota": {"is_licensed": True, "buckets": [
                {"window": "weekly", "pct": 0.0},
                {"window": "5h", "pct": 100.0},
            ]},
        }
        self.assertEqual(accounts_catalog._slot_remaining_pct(slot), 0.0)
        self.assertFalse(accounts_catalog.AccountsCatalog._slot_eligible(slot, time.time()))


class TestSessionInboxQueueCancelAndSteer(unittest.TestCase):
    """Queueing (`delivery=queue`), cancel (`DELETE`), and Send-Now (`PATCH delivery=steer`)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = tempfile.TemporaryDirectory()
        _steps_db(os.path.join(self.tmp.name, f"{CID}.db"), [
            (0, 14, _pb_string(1, CID) + _pb_string(5, "Start")),
        ])
        self.gate = os.path.join(self.tmp.name, "gate.go")
        self.calls_log = os.path.join(self.tmp.name, "queue_calls.jsonl")
        self.fake = os.path.join(self.tmp.name, "fake-agy-gate")
        with open(self.fake, "w", encoding="utf-8") as fh:
            fh.write(
                "#!/usr/bin/env python3\n"
                "import json, sys, time, os\n"
                "args = sys.argv[1:]\n"
                "prompt = args[args.index('--print') + 1]\n"
                "if prompt == 'Turn1':\n"
                f"    while not os.path.exists({self.gate!r}):\n"
                "        time.sleep(0.02)\n"
                f"with open({self.calls_log!r}, 'a') as f:\n"
                "    f.write(prompt + '\\n')\n"
                "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'response': 'done ' + prompt}}))\n"
            )
        os.chmod(self.fake, 0o755)
        self.server = serve(
            port=0, password="pw", conv_dir=self.tmp.name,
            state_dir=self.state.name, agy_command=[self.fake],
        )
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        time.sleep(0.1)

    def tearDown(self):
        with open(self.gate, "w", encoding="utf-8") as fh:
            fh.write("unblock")
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()
        self.state.cleanup()

    def _req(self, path, method="GET", body=None):
        data = None if body is None else json.dumps(body).encode("utf-8")
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", method=method, data=data)
        req.add_header("Authorization", "Basic " + b64encode(b"opencode:pw").decode())
        if data is not None:
            req.add_header("Content-Type", "application/json")
        with urllib.request.urlopen(req, timeout=5) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else None)

    def test_queue_fifo_cancel_and_steer_send_now(self):
        # Start blocking Turn 1
        self.assertEqual(self._req(f"/api/session/ses_{CID}/prompt", method="POST", body={"id": "m1", "text": "Turn1"})[0], 200)
        # Wait briefly until Turn1 is actively running
        deadline = time.monotonic() + 2.0
        while not self.server.connector_state.is_session_running(f"ses_{CID}") and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertTrue(self.server.connector_state.is_session_running(f"ses_{CID}"))

        # Enqueue Q1, Q2, Q3 while Turn 1 is active
        self.assertEqual(self._req(f"/api/session/ses_{CID}/prompt", method="POST", body={"id": "q1", "text": "Q1", "delivery": "queue"})[0], 200)
        self.assertEqual(self._req(f"/api/session/ses_{CID}/prompt", method="POST", body={"id": "q2", "text": "Q2", "delivery": "queue"})[0], 200)
        self.assertEqual(self._req(f"/api/session/ses_{CID}/prompt", method="POST", body={"id": "q3", "text": "Q3", "delivery": "queue"})[0], 200)

        inbox = self._req(f"/api/session/ses_{CID}/inbox")[1]["data"]
        self.assertEqual([item["id"] for item in inbox], ["q1", "q2", "q3"])

        # Cancel Q2
        self.assertEqual(self._req(f"/api/session/ses_{CID}/inbox/q2", method="DELETE")[0], 204)
        inbox = self._req(f"/api/session/ses_{CID}/inbox")[1]["data"]
        self.assertEqual([item["id"] for item in inbox], ["q1", "q3"])

        # Promote Q3 via PATCH ("Jetzt senden" / steer) ahead of Q1
        self.assertEqual(self._req(f"/api/session/ses_{CID}/inbox/q3", method="PATCH", body={"delivery": "steer"})[0], 204)

        # Unblock Turn1 and await queue drain
        with open(self.gate, "w", encoding="utf-8") as fh:
            fh.write("go")
        self._req(f"/api/experimental/session/ses_{CID}/wait", method="POST", body={})

        with open(self.calls_log, encoding="utf-8") as fh:
            executed = [line.strip() for line in fh if line.strip()]
        self.assertEqual(executed, ["Turn1", "Q3", "Q1"])

    def test_parked_resume_false_starts_immediately_on_patch_steer(self):
        self.assertEqual(
            self._req(f"/api/session/ses_{CID}/prompt", method="POST", body={"id": "p1", "text": "Parked", "delivery": "queue", "resume": False})[0],
            200,
        )
        time.sleep(0.15)
        self.assertFalse(os.path.exists(self.calls_log))
        self.assertEqual(self._req(f"/api/session/ses_{CID}/inbox/p1", method="PATCH", body={"delivery": "steer"})[0], 204)
        self._req(f"/api/experimental/session/ses_{CID}/wait", method="POST", body={})
        with open(self.calls_log, encoding="utf-8") as fh:
            executed = [line.strip() for line in fh if line.strip()]
        self.assertEqual(executed, ["Parked"])


def _history_db(path: str, sessions: list, events: list, plans: list = (), tasks: list = ()):
    con = sqlite3.connect(path)
    con.executescript(
        """
        CREATE TABLE sessions (
            session_id TEXT PRIMARY KEY,
            workspace TEXT,
            project TEXT,
            title TEXT,
            preview TEXT,
            start_time TEXT,
            end_time TEXT,
            step_count INTEGER DEFAULT 0,
            patch_count INTEGER DEFAULT 0,
            task_count INTEGER DEFAULT 0,
            subagent_count INTEGER DEFAULT 0,
            last_prompt TEXT,
            status TEXT
        );
        CREATE TABLE events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT,
            step_index INTEGER,
            timestamp TEXT,
            source TEXT,
            type TEXT,
            content TEXT,
            thinking TEXT,
            tool_calls TEXT,
            search_text TEXT
        );
        CREATE TABLE plans (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT,
            plan_type TEXT,
            file_path TEXT,
            title TEXT,
            content TEXT,
            mtime REAL,
            size INTEGER,
            indexed_at TEXT
        );
        CREATE TABLE tasks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT,
            task_id TEXT,
            subject TEXT,
            status TEXT,
            depth INTEGER DEFAULT 0
        );
        CREATE TABLE artifacts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT,
            filename TEXT,
            file_path TEXT,
            summary TEXT,
            user_facing INTEGER DEFAULT 1,
            content TEXT,
            size INTEGER,
            mtime REAL,
            indexed_at TEXT
        );
        """
    )
    con.executemany(
        "INSERT INTO sessions (session_id, workspace, project, title, preview, start_time, end_time, last_prompt) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        sessions,
    )
    con.executemany(
        "INSERT INTO events (session_id, step_index, timestamp, source, type, content, search_text) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        events,
    )
    if plans:
        con.executemany(
            "INSERT INTO plans (session_id, plan_type, file_path, title, content, mtime) VALUES (?, ?, ?, ?, ?, ?)",
            plans,
        )
    if tasks:
        con.executemany(
            "INSERT INTO tasks (session_id, task_id, subject, status, depth) VALUES (?, ?, ?, ?, ?)",
            tasks,
        )
    con.commit()
    con.close()


class TestHistorySearchTitlesPaginationAndStreaming(unittest.TestCase):
    """Meaningful titles, history.db keyword search, viewport pagination, and streaming."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = tempfile.TemporaryDirectory()
        self.brain = os.path.join(self.tmp.name, "brain")
        os.makedirs(self.brain, exist_ok=True)
        self.summaries = os.path.join(self.tmp.name, "conversation_summaries.db")
        self.history_db = os.path.join(self.tmp.name, "history.db")

        self.cids = [f"0000000{i}-1111-4000-8000-00000000000{i}" for i in range(1, 8)]
        # c1: empty title/preview, substantive brain task.md heading & Alpha keyword
        c1 = self.cids[0]
        os.makedirs(os.path.join(self.brain, c1), exist_ok=True)
        with open(os.path.join(self.brain, c1, "task.md"), "w", encoding="utf-8") as fh:
            fh.write("# Task — Mobile Lock & Auto-Release Pipeline\n- [x] Fix gate\n")
        _steps_db(os.path.join(self.tmp.name, f"{c1}.db"), [
            (0, 14, _pb_string(1, c1) + _pb_string(5, "nächste Runde")),
        ])

        # c2: resume boilerplate preview in summaries, substantive second user turn in .db
        c2 = self.cids[1]
        _steps_db(os.path.join(self.tmp.name, f"{c2}.db"), [
            (0, 14, _pb_string(1, c2) + _pb_string(5, "setze Claude session 904aa300 fort")),
            (1, 14, _pb_string(1, c2) + _pb_string(5, "Optimize FlashAttention kernel for OpenChrome")),
        ])

        # c3: smoke-test boilerplate only -> workspace JSON fallback without brackets
        c3 = self.cids[2]
        _steps_db(os.path.join(self.tmp.name, f"{c3}.db"), [
            (0, 14, _pb_string(1, c3) + _pb_string(5, "Antworte nur mit: OK")),
        ])

        # c4..c7: normal titles + some shared Alpha keyword for pagination & streaming tests
        for idx, title in [
            (3, "Alpha GPU Scheduler"),
            (4, "Bravo Kernel Tuning"),
            (5, "Alpha Audio Latency"),
            (6, "Delta Fresh Unindexed LiveTurn"),
        ]:
            cid = self.cids[idx]
            turns = [(0, 14, _pb_string(1, cid) + _pb_string(5, f"Prompt for {title}"))]
            if idx == 6:
                turns.append((1, 14, _pb_string(1, cid) + _pb_string(5, "Alpha LiveTailToken unindexed keyword")))
            _steps_db(os.path.join(self.tmp.name, f"{cid}.db"), turns)

        _summaries_db(self.summaries, [
            (c1, "", "", 1, "2026-12-10 10:00:00+00:00", '["file:///tmp/mobiledex"]', "p1"),
            (c2, "", "setze Claude session 904aa300 fort", 2, "2026-12-11 10:00:00+00:00", "file:///tmp/openchrome", "p2"),
            (c3, "", "Antworte nur mit: OK", 1, "2026-12-12 10:00:00+00:00", '["file:///tmp/myproj"]', "p3"),
            (self.cids[3], "Alpha GPU Scheduler", "gpu", 1, "2026-12-13 10:00:00+00:00", "/tmp/w1", "p4"),
            (self.cids[4], "Bravo Kernel Tuning", "kernel", 1, "2026-12-13 12:00:00+00:00", "/tmp/w2", "p5"),
            (self.cids[5], "Alpha Audio Latency", "audio", 1, "2026-12-13 14:00:00+00:00", "/tmp/w3", "p6"),
            (self.cids[6], "Delta Fresh Unindexed", "live", 2, "2026-12-14 16:00:00+00:00", "/tmp/w4", "p7"),
        ])

        _history_db(
            self.history_db,
            sessions=[
                (c1, "/tmp/mobiledex", "mobiledex", "", "", "2026-12-10T09:00:00Z", "2026-12-10T10:00:00Z", ""),
                (c2, "/tmp/openchrome", "openchrome", "", "", "2026-12-11T09:00:00Z", "2026-12-11T10:00:00Z", ""),
                (self.cids[3], "/tmp/w1", "w1", "Alpha GPU Scheduler", "", "2026-12-13T09:00:00Z", "2026-12-13T10:00:00Z", ""),
                (self.cids[4], "/tmp/w2", "w2", "Bravo Kernel Tuning", "", "2026-12-13T11:00:00Z", "2026-12-13T12:00:00Z", ""),
                (self.cids[5], "/tmp/w3", "w3", "Alpha Audio Latency", "", "2026-12-13T13:00:00Z", "2026-12-13T14:00:00Z", ""),
            ],
            events=[
                (c1, 0, "2026-12-10T10:00:00Z", "transcript", "user", "Let us test Alpha FlashAttention and E5010 driver", "Let us test Alpha FlashAttention and E5010 driver"),
                (c2, 1, "2026-12-11T10:00:00Z", "transcript", "assistant", "Measured OpenChrome FlashAttention speedup", "Measured OpenChrome FlashAttention speedup"),
                (self.cids[4], 0, "2026-12-13T12:00:00Z", "transcript", "user", "Compare E5010 DMA with Mesa", "Compare E5010 DMA with Mesa"),
            ],
            plans=[
                (self.cids[4], "implementation_plan", "/tmp/p", "Bravo Plan", "Detailed FlashAttention fallback design", 100.0),
            ],
            tasks=[
                (c1, "t1", "Verify FlashAttention alignment", "in_progress", 0),
            ],
        )

        self.server = serve(
            port=0,
            password="pw",
            conv_dir=self.tmp.name,
            summaries_db=self.summaries,
            state_dir=self.state.name,
            history_db_path=self.history_db,
            brain_dirs=[self.brain],
        )
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        time.sleep(0.1)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()
        self.state.cleanup()

    def _get_raw(self, path, headers=None):
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}")
        req.add_header("Authorization", "Basic " + b64encode(b"opencode:pw").decode())
        for k, v in (headers or {}).items():
            req.add_header(k, v)
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, resp.headers.get("Content-Type", ""), resp.read().decode("utf-8")

    def _get_json(self, path):
        _, _, raw = self._get_raw(path)
        return json.loads(raw)

    def test_meaningful_titles_replace_blank_and_boilerplate(self):
        pl = self._get_json("/api/session?limit=20")
        by_id = {item["id"]: item["title"] for item in pl["data"]}
        self.assertEqual(by_id[f"ses_{self.cids[0]}"], "Mobile Lock & Auto-Release Pipeline")
        self.assertEqual(by_id[f"ses_{self.cids[1]}"], "Optimize FlashAttention kernel for OpenChrome")
        c3_title = by_id[f"ses_{self.cids[2]}"]
        self.assertIn("myproj", c3_title)
        self.assertNotIn('"', c3_title)
        self.assertNotIn("]", c3_title)

    def test_history_db_keyword_and_live_tail_search(self):
        # Multi-keyword query across events.search_text + plans.content
        pl = self._get_json("/api/session?search=FlashAttention+E5010&limit=10")
        ids = [item["id"] for item in pl["data"]]
        self.assertEqual(ids, [f"ses_{self.cids[4]}", f"ses_{self.cids[0]}"])
        # c1's title does not contain FlashAttention/E5010, so search adds compact match context...
        self.assertIn("FlashAttention", pl["data"][1]["title"])
        # ...while opening the session itself preserves the clean canonical title.
        canonical = self._get_json(f"/api/session/ses_{self.cids[0]}")["data"]["title"]
        self.assertEqual(canonical, "Mobile Lock & Auto-Release Pipeline")

        # Unindexed newest session turn is also searchable via live tail scan.
        live_pl = self._get_json("/api/session?search=LiveTailToken&limit=10")
        self.assertEqual([item["id"] for item in live_pl["data"]], [f"ses_{self.cids[6]}"])

    def test_session_cursor_pagination_walks_all_pages_without_gaps(self):
        p1 = self._get_json("/api/session?limit=3&order=desc")
        self.assertEqual(len(p1["data"]), 3)
        self.assertIsNone(p1["cursor"]["previous"])
        self.assertIsNotNone(p1["cursor"]["next"])

        p2 = self._get_json(f"/api/session?limit=3&cursor={quote(p1['cursor']['next'])}")
        self.assertEqual(len(p2["data"]), 3)
        self.assertIsNotNone(p2["cursor"]["previous"])
        self.assertIsNotNone(p2["cursor"]["next"])

        p3 = self._get_json(f"/api/session?limit=3&cursor={quote(p2['cursor']['next'])}")
        self.assertEqual(len(p3["data"]), 1)
        self.assertIsNotNone(p3["cursor"]["previous"])
        self.assertIsNone(p3["cursor"]["next"])

        seen = [item["id"] for page in (p1, p2, p3) for item in page["data"]]
        self.assertEqual(len(seen), 7)
        self.assertEqual(len(set(seen)), 7)

        # Walking backwards with cursor.previous recovers page 2 cleanly.
        back2 = self._get_json(f"/api/session?limit=3&cursor={quote(p3['cursor']['previous'])}")
        self.assertEqual([item["id"] for item in back2["data"]], [item["id"] for item in p2["data"]])

        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self._get_json("/api/session?cursor=not-valid")
        self.assertEqual(ctx.exception.code, 400)

    def test_streaming_search_ndjson_and_sse_bounded_pages(self):
        # 4 conversations match "Alpha" (c7 live, c6, c4, c1 history event)
        st, ct, ndjson_body = self._get_raw("/api/session?search=Alpha&limit=2&stream=1")
        self.assertEqual(st, 200)
        self.assertIn("application/x-ndjson", ct)
        lines = [json.loads(line) for line in ndjson_body.splitlines() if line.strip()]
        streamed = [line["data"]["id"] for line in lines if line["type"] == "session"]
        cursor_evt = next(line["cursor"] for line in lines if line["type"] == "cursor")
        self.assertEqual(len(streamed), 2)
        self.assertIsNotNone(cursor_evt["next"])

        # Follow cursor.next for the remaining Alpha hits
        rest = self._get_json(f"/api/session?search=Alpha&limit=10&cursor={quote(cursor_evt['next'])}")
        rest_ids = [item["id"] for item in rest["data"]]
        self.assertEqual(len(rest_ids), 2)
        self.assertEqual(len(set(streamed) | set(rest_ids)), 4)

        # SSE streaming search via Accept: text/event-stream
        st_sse, ct_sse, sse_body = self._get_raw(
            "/api/session?search=Alpha&limit=2",
            headers={"Accept": "text/event-stream"},
        )
        self.assertEqual(st_sse, 200)
        self.assertIn("text/event-stream", ct_sse)
        self.assertEqual(sse_body.count("event: session\n"), 2)
        self.assertIn("event: end\n", sse_body)


class TestQuotaBadgesMultiSubturnStopAndDeepFork(unittest.TestCase):
    """Account quota badges, multi-subturn Stop/Interrupt continuity, and deep user-turn forks."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = tempfile.TemporaryDirectory()
        self.tui_dir = tempfile.TemporaryDirectory()
        self.cid = "c1111111-1111-4000-8000-000000000001"
        self.db_path = os.path.join(self.tmp.name, f"{self.cid}.db")
        _steps_db(self.db_path, [
            (0, 14, _pb_string(1, self.cid) + _pb_string(5, "Erste Nutzerfrage")),
            (1, 15, _pb_string(1, "Erste Antwort")),
            (2, 132, _pb_step132_tool("call_1", "read_file", '{"Path":"/tmp/a"}', status=3, output_text="ok")),
            (3, 15, _pb_string(1, "Erste Antwort Abschluss")),
            (4, 14, _pb_string(1, self.cid) + _pb_string(5, "Zweite Nutzerfrage")),
            (5, 15, _pb_string(1, "Zweite Antwort")),
            (6, 14, _pb_string(1, self.cid) + _pb_string(5, "Dritte Nutzerfrage")),
            (7, 15, _pb_string(1, "Dritte Antwort")),
            (8, 14, _pb_string(1, self.cid) + _pb_string(5, "Vierte Nutzerfrage")),
            (9, 15, _pb_string(1, "Vierte Antwort")),
        ])
        con = sqlite3.connect(self.db_path)
        con.execute("CREATE TABLE trajectory_meta (trajectory_id TEXT PRIMARY KEY, cascade_id TEXT)")
        con.execute("INSERT INTO trajectory_meta VALUES (?, ?)", ("aaaaaaaa-bbbb-4000-8000-000000000001", self.cid))
        con.execute("CREATE TABLE trajectory_metadata_blob (id TEXT PRIMARY KEY, data BLOB)")
        con.execute(
            "INSERT INTO trajectory_metadata_blob VALUES (?, ?)",
            ("main", _pb_string(1, self.cid) + _pb_string(2, "default-cli-project")),
        )
        con.commit()
        con.close()

        self.summaries = os.path.join(self.tmp.name, "conversation_summaries.db")
        _summaries_db(self.summaries, [
            (self.cid, "Multi-Turn Thread", "Erste", 10, "2026-12-14 10:00:00+00:00", "/tmp/proj", "p1"),
        ])

        self.accounts_path = os.path.join(self.tmp.name, "accounts.json")
        with open(self.accounts_path, "w", encoding="utf-8") as fh:
            json.dump({
                "_active": 1,
                "0": {"index": 0, "name": "verify@example.com", "provider": "google"},
                "1": {"index": 1, "name": "active@example.com", "provider": "google"},
                "2": {"index": 2, "name": "limited@example.com", "provider": "google"},
                "3": {"index": 3, "name": "nolicense@example.com", "provider": "google"},
                "4": {"index": 4, "name": "opencode-go", "provider": "custom", "base_url": "http://127.0.0.1:8849", "model": "kimi-k3"},
            }, fh)

        self.quotas_path = os.path.join(self.tmp.name, "account_quotas.json")
        with open(self.quotas_path, "w", encoding="utf-8") as fh:
            json.dump({
                "_active": 1,
                "0": {
                    "index": 0, "name": "verify@example.com", "provider": "google", "exhausted_until": 0.0,
                    "rt_quota": {"is_licensed": False, "error": "subscription_required", "details": "VALIDATION_REQUIRED", "buckets": []},
                },
                "1": {
                    "index": 1, "name": "active@example.com", "provider": "google", "exhausted_until": 0.0,
                    "rt_quota": {"is_licensed": True, "pct": 61.2, "buckets": [{"window": "weekly", "pct": 89.6}, {"window": "5h", "pct": 61.2}]},
                },
                "2": {
                    "index": 2, "name": "limited@example.com", "provider": "google", "exhausted_until": time.time() + 3600.0,
                    "rt_quota": {"is_licensed": True, "pct": 5.4, "buckets": [{"window": "weekly", "pct": 57.3}, {"window": "5h", "pct": 5.4}]},
                },
                "3": {
                    "index": 3, "name": "nolicense@example.com", "provider": "google", "exhausted_until": 0.0,
                    "rt_quota": {"is_licensed": False, "error": "subscription_required", "details": "SUBSCRIPTION_REQUIRED", "buckets": []},
                },
                "4": {
                    "index": 4, "name": "opencode-go", "provider": "custom", "exhausted_until": 0.0,
                    "rt_quota": {"is_licensed": True, "pct": 82.0, "buckets": [{"window": "rolling", "pct": 100.0}, {"window": "weekly", "pct": 99.0}, {"window": "monthly", "pct": 82.0}]},
                },
            }, fh)

        self.server = serve(
            port=0,
            password="pw",
            conv_dir=self.tmp.name,
            summaries_db=self.summaries,
            state_dir=self.state_dir.name,
            accounts_path=self.accounts_path,
            enable_live_probes=False,
        )
        self.server.connector_state.tui_dir = self.tui_dir.name
        self.server.connector_state._watch_interval = 0.05
        self.server.connector_state._tui_poll_interval = 0.05
        self.server.connector_state._tui_settle_seconds = 0.2
        self.server.connector_state._tui_followup_seconds = 1.0
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        time.sleep(0.08)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()
        self.state_dir.cleanup()
        self.tui_dir.cleanup()

    def _req(self, path, method="GET", body=None):
        data = None if body is None else json.dumps(body).encode("utf-8")
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", method=method, data=data)
        req.add_header("Authorization", "Basic " + b64encode(b"opencode:pw").decode())
        if data is not None:
            req.add_header("Content-Type", "application/json")
        with urllib.request.urlopen(req, timeout=5) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else None)

    def test_account_quota_badges_and_canonical_selection(self):
        _, agents = self._req("/api/agent")
        ids = [a["id"] for a in agents["data"]]
        self.assertEqual(ids[0], "auto (active · 5h 61%)")
        self.assertIn("verify@example.com (verify)", ids)
        self.assertIn("active@example.com (5h 61% · W 90%)", ids)
        self.assertIn("limited@example.com (5h 5% · W 57% · limit)", ids)
        self.assertIn("nolicense@example.com (no license)", ids)
        self.assertIn("opencode-go (5h 100% · W 99% · M 82%)", ids)

        # Selecting agent with formatted quota badge pins canonically; updating quotas updates session display.
        self.assertEqual(
            self._req(f"/api/session/ses_{self.cid}/agent", method="POST", body={"agent": "active@example.com (5h 61% · W 90%)"})[0],
            204,
        )
        with open(self.quotas_path, "r", encoding="utf-8") as fh:
            qdata = json.load(fh)
        qdata["1"]["rt_quota"]["buckets"][1]["pct"] = 48.0
        with open(self.quotas_path, "w", encoding="utf-8") as fh:
            json.dump(qdata, fh)

        _, ses_info = self._req(f"/api/session/ses_{self.cid}")
        self.assertEqual(ses_info["data"]["agent"], "active@example.com (5h 48% · W 90%)")

        flags, env = self.server.connector_state.catalog.resolve_execution(
            agent_id="active@example.com (5h 48% · W 90%)",
            model_id="gemini-4-hydrogen-medium",
            provider_id="google",
            base_env={},
        )
        self.assertIsInstance(flags, list)
        self.assertIsInstance(env, dict)

    def test_multi_subturn_keeps_busy_and_interrupt_sends_tui_escape(self):
        written = []
        tui = tui_bridge.TuiControlServer(
            master_fd=0,
            cid=self.cid,
            directory=self.tui_dir.name,
            writer=lambda _fd, data: (written.append(data) or len(data)),
        )
        try:
            # Start watching via GET /message
            self._req(f"/api/session/ses_{self.cid}/message?limit=20")

            # Insert user turn 10 -> subturn 1 (assistant calling `call_9876543` tool) + completed tool 12
            con = sqlite3.connect(self.db_path)
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 14, 3, ?)",
                (10, _pb_string(1, self.cid) + _pb_string(5, "Multi-turn check")),
            )
            con.commit()
            con.close()
            time.sleep(0.18)
            _, active1 = self._req("/api/session/active")
            self.assertIn(f"ses_{self.cid}", active1["data"])

            con = sqlite3.connect(self.db_path)
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 15, 3, ?)",
                (11, _pb_string(1, "Subturn 1") + _pb_string(2, "call_987654321")),
            )
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 132, 3, ?)",
                (12, _pb_step132_tool("call_987654321", "run_command", '{"CommandLine":"pwd"}', status=3, output_text="/tmp")),
            )
            con.commit()
            con.close()
            # Wait longer than settle_seconds (0.2s) -> session MUST remain busy awaiting subturn 2
            time.sleep(0.35)
            _, active2 = self._req("/api/session/active")
            self.assertIn(f"ses_{self.cid}", active2["data"])

            # Clicking Stop in App interrupts live TUI via Escape (`\x1b`) and clears active status
            st_int, int_pl = self._req(f"/api/session/ses_{self.cid}/interrupt", method="POST", body={})
            self.assertEqual(st_int, 200)
            self.assertEqual(int_pl, {"interrupted": True})
            self.assertIn(b"\x1b", written)
            _, active3 = self._req("/api/session/active")
            self.assertEqual(active3["data"], {})

            # Final subturn without call_<id> transitions cleanly to idle once it arrives
            con = sqlite3.connect(self.db_path)
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 14, 3, ?)",
                (13, _pb_string(1, self.cid) + _pb_string(5, "Run two subturns")),
            )
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 15, 3, ?)",
                (14, _pb_string(1, "Thinking") + _pb_string(2, "call_11223344")),
            )
            con.commit()
            con.close()
            time.sleep(0.32)
            self.assertIn(f"ses_{self.cid}", self._req("/api/session/active")[1]["data"])

            con = sqlite3.connect(self.db_path)
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 15, 3, ?)",
                (15, _pb_string(1, "Final clean response without pending tool call.")),
            )
            con.commit()
            con.close()
            time.sleep(0.25)
            self.assertEqual(self._req("/api/session/active")[1]["data"], {})
        finally:
            tui.close()

    def test_fork_from_any_earlier_user_turn_in_multi_turn_history(self):
        _, orig_msgs = self._req(f"/api/session/ses_{self.cid}/message?order=asc&limit=50")
        user_msgs = [m for m in orig_msgs["data"] if m["type"] == "user"]
        self.assertEqual([m["text"] for m in user_msgs], [
            "Erste Nutzerfrage",
            "Zweite Nutzerfrage",
            "Dritte Nutzerfrage",
            "Vierte Nutzerfrage",
        ])

        # Pin active account before forking to check inheritance
        self._req(f"/api/session/ses_{self.cid}/agent", method="POST", body={"agent": "active@example.com (5h 61% · W 90%)"})

        # Fork from earlier user turn #2 via `before`
        st2, pl2 = self._req(f"/api/session/ses_{self.cid}/fork", method="POST", body={"before": user_msgs[1]["id"]})
        self.assertEqual(st2, 200)
        fork2_id = pl2["data"]["id"]
        self.assertEqual(pl2["data"]["agent"], "active@example.com (5h 61% · W 90%)")
        _, f2_msgs = self._req(f"/api/session/{fork2_id}/message?order=asc&limit=50")
        f2_users = [m["text"] for m in f2_msgs["data"] if m["type"] == "user"]
        self.assertEqual(f2_users, ["Erste Nutzerfrage"])
        self.assertEqual(len([m for m in f2_msgs["data"] if m["type"] != "idle"]), 4)

        fork2_cid = fork2_id[4:]
        con = sqlite3.connect(os.path.join(self.tmp.name, f"{fork2_cid}.db"))
        blob = con.execute("SELECT data FROM trajectory_metadata_blob WHERE id='main'").fetchone()[0]
        con.close()
        self.assertIn(fork2_cid.encode("ascii"), blob)
        self.assertNotIn(self.cid.encode("ascii"), blob)

        # Fork from user turn #3 via `messageID` alias
        st3, pl3 = self._req(f"/api/session/ses_{self.cid}/fork", method="POST", body={"messageID": user_msgs[2]["id"]})
        self.assertEqual(st3, 200)
        _, f3_msgs = self._req(f"/api/session/{pl3['data']['id']}/message?order=asc&limit=50")
        f3_users = [m["text"] for m in f3_msgs["data"] if m["type"] == "user"]
        self.assertEqual(f3_users, ["Erste Nutzerfrage", "Zweite Nutzerfrage"])

    def test_prompt_enqueued_before_delivered_and_visible_before_sqlite_flush(self):
        written = []
        tui = tui_bridge.TuiControlServer(
            master_fd=0,
            cid=self.cid,
            directory=self.tui_dir.name,
            writer=lambda _fd, data: (written.append(data) or len(data)),
        )
        sub_q = self.server.connector_state.events.subscribe()
        try:
            cid_msg = "msg_app_delay_01"
            prompt_text = "Delay before SQLite flush"
            st, pl = self._req(
                f"/api/session/ses_{self.cid}/prompt",
                method="POST",
                body={"id": cid_msg, "text": prompt_text},
            )
            self.assertEqual(st, 200)
            self.assertEqual(pl["data"]["id"], cid_msg)

            # Retry with the same client message ID must be idempotent (no duplicate enqueue).
            st_dup, pl_dup = self._req(
                f"/api/session/ses_{self.cid}/prompt",
                method="POST",
                body={"id": cid_msg, "text": prompt_text},
            )
            self.assertEqual(st_dup, 200)
            self.assertEqual(pl_dup["data"]["id"], cid_msg)

            def _extract_event(frame_text: str) -> str:
                for line in frame_text.splitlines():
                    if line.startswith("data:"):
                        try:
                            return str(json.loads(line[5:].strip()).get("type") or "")
                        except Exception:
                            return ""
                return ""

            inbox_events = []
            deadline = time.time() + 1.5
            while time.time() < deadline:
                try:
                    frame = sub_q.get(timeout=0.05)
                except Exception:
                    if len(inbox_events) >= 2:
                        break
                    continue
                ev_name = _extract_event(frame)
                if ev_name in ("session.inbox.enqueued", "session.inbox.delivered") and cid_msg in frame:
                    inbox_events.append(ev_name)
                if len(inbox_events) >= 2:
                    time.sleep(0.05)
                    while not sub_q.empty():
                        extra = sub_q.get_nowait()
                        ex_name = _extract_event(extra)
                        if ex_name in ("session.inbox.enqueued", "session.inbox.delivered") and cid_msg in extra:
                            inbox_events.append(ex_name)
                    break

            self.assertEqual(inbox_events, ["session.inbox.enqueued", "session.inbox.delivered"])
            self.assertTrue(any(prompt_text.encode("utf-8") in chunk for chunk in written))

            # Before SQLite has step_type=14, GET /message MUST already return the delivered prompt.
            _, m1 = self._req(f"/api/session/ses_{self.cid}/message?order=desc&limit=30")
            self.assertEqual(m1["data"][0]["id"], cid_msg)
            self.assertEqual(m1["data"][0]["type"], "user")
            self.assertEqual(m1["data"][0]["text"], prompt_text)

            # Even if an assistant reply lands in SQLite before step_type=14, the user turn stays before it.
            con = sqlite3.connect(self.db_path)
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 15, 3, ?)",
                (10, _pb_string(1, "Working on your delayed prompt.")),
            )
            con.commit()
            con.close()
            _, m2 = self._req(f"/api/session/ses_{self.cid}/message?order=asc&limit=50")
            ids_m2 = [m["id"] for m in m2["data"]]
            asst10_id = [m["id"] for m in m2["data"] if m["type"] == "assistant" and "Working on your delayed prompt." in json.dumps(m)][0]
            self.assertIn(cid_msg, ids_m2)
            self.assertLess(ids_m2.index(cid_msg), ids_m2.index(asst10_id))
            self.assertEqual(ids_m2.count(cid_msg), 1)

            # Once SQLite finally flushes step_type=14, reconcile keeps the exact same msg_id without duplicates.
            con = sqlite3.connect(self.db_path)
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 14, 3, ?)",
                (11, _pb_string(1, self.cid) + _pb_string(5, prompt_text)),
            )
            con.commit()
            con.close()
            _, m3 = self._req(f"/api/session/ses_{self.cid}/message?order=asc&limit=50")
            matched = [m for m in m3["data"] if m["id"] == cid_msg]
            self.assertEqual(len(matched), 1)
            self.assertEqual(matched[0]["text"], prompt_text)
        finally:
            self.server.connector_state.events.unsubscribe(sub_q)
            tui.close()

    def test_desc_page_extends_to_include_user_turn_past_many_tool_steps(self):
        con = sqlite3.connect(self.db_path)
        con.execute(
            "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 14, 3, ?)",
            (10, _pb_string(1, self.cid) + _pb_string(5, "Massive multi-tool request")),
        )
        for i in range(45):
            idx = 11 + i
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 132, 3, ?)",
                (idx, _pb_step132_tool(f"call_{idx}", "read_file", '{"Path":"/tmp/x"}', status=3, output_text="ok")),
            )
        con.execute(
            "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 15, 3, ?)",
            (56, _pb_string(1, "All 45 reads finished.")),
        )
        con.commit()
        con.close()

        # App initial/sync fetches use limit=20..40; page 1 must extend to include the triggering user turn.
        st, p1 = self._req(f"/api/session/ses_{self.cid}/message?order=desc&limit=30")
        self.assertEqual(st, 200)
        p1_users = [m["text"] for m in p1["data"] if m["type"] == "user"]
        self.assertEqual(p1_users, ["Massive multi-tool request"])
        self.assertEqual(p1["data"][-1]["type"], "user")
        self.assertGreater(len(p1["data"]), 30)

        # Scrolling further back with `cursor.next` continues seamlessly at "Vierte Antwort" without duplicates.
        nxt = p1["cursor"]["next"]
        self.assertTrue(nxt)
        st2, p2 = self._req(f"/api/session/ses_{self.cid}/message?cursor={urllib.parse.quote(nxt)}&limit=30")
        self.assertEqual(st2, 200)
        p1_ids = {m["id"] for m in p1["data"]}
        p2_ids = {m["id"] for m in p2["data"]}
        self.assertEqual(p1_ids & p2_ids, set())
        self.assertIn("Vierte Nutzerfrage", [m["text"] for m in p2["data"] if m["type"] == "user"])

        # Explicit small limits (< 15) must remain exact-sized.
        _, small = self._req(f"/api/session/ses_{self.cid}/message?order=desc&limit=3")
        self.assertEqual(len(small["data"]), 3)


class TestRegressionWatchCursorProjectsSearchAndStandalone(unittest.TestCase):
    """Strict regressions for real failures observed in the App."""

    def test_source_signature_changes_on_status_only_update(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, f"{CID}.db")
            _steps_db(path, [(0, 15, _pb_string(1, "status only"))])
            con = sqlite3.connect(path)
            con.execute("UPDATE steps SET status = 2 WHERE idx = 0")
            con.commit()
            con.close()
            source = AntigravitySource(tmp, os.path.join(tmp, "missing-summaries.db"))
            before = source.signature(CID)
            con = sqlite3.connect(path)
            con.execute("UPDATE steps SET status = 3 WHERE idx = 0")
            con.commit()
            con.close()
            after = source.signature(CID)
            self.assertNotEqual(before, after,
                                f"status-only update missed by signature: {before} == {after}")

    def test_cursor_survives_user_id_rebinding_during_scroll_up(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as state_dir:
            path = os.path.join(tmp, f"{CID}.db")
            _steps_db(path, [
                (0, 14, _pb_string(1, "Frage eins"), _pb_timestamp(1_797_000_000)),
                (1, 15, _pb_string(1, "Antwort eins"), _pb_timestamp(1_797_000_001)),
                (2, 14, _pb_string(1, "Frage zwei"), _pb_timestamp(1_797_000_002)),
                (3, 15, _pb_string(1, "Antwort zwei"), _pb_timestamp(1_797_000_003)),
            ])
            server = serve(port=0, password="pw", conv_dir=tmp, state_dir=state_dir)
            port = server.server_address[1]
            threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
            time.sleep(0.1)

            def get_page(query):
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/session/ses_{CID}/message?{query}")
                req.add_header("Authorization", "Basic " + b64encode(b"opencode:pw").decode())
                with urllib.request.urlopen(req, timeout=5) as resp:
                    return json.loads(resp.read().decode())

            try:
                page1 = get_page("order=desc&limit=2")
                self.assertTrue(page1["cursor"]["next"])
                first_ids = {m["id"] for m in page1["data"]}
                # A client-admitted prompt binds the persisted user step to the client ID.
                st = server.connector_state
                with st._lock:
                    st._user_idx_ids[(CID, 2)] = "msg_client_rebound_two"
                page2 = get_page(f"cursor={quote(page1['cursor']['next'])}&limit=2")
                self.assertTrue(page2["data"],
                                "scroll-up cursor became an empty page after user ID binding")
                second_ids = {m["id"] for m in page2["data"]}
                self.assertEqual(first_ids & second_ids, set())
                self.assertTrue(any("eins" in json.dumps(m) for m in page2["data"]),
                                f"older page did not continue at older turns: {page2['data']}")
            finally:
                server.shutdown()
                server.server_close()

    def test_watcher_ignores_completed_text_enrichment_and_user_rebind(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as state_dir:
            path = os.path.join(tmp, f"{CID}.db")
            _steps_db(path, [
                (0, 14, _pb_string(1, "Alte Frage"), _pb_timestamp(1_797_000_000)),
                (1, 15, _pb_string(1, "Alte Antwort"), _pb_timestamp(1_797_000_001)),
            ])
            server = serve(port=0, password="pw", conv_dir=tmp, state_dir=state_dir)
            state = server.connector_state
            state._watch_interval = 0.05
            state.watch_quietly(CID)
            channel = state.events.subscribe(["session.*"])
            state.start_watcher()
            try:
                # Completed assistant text gets enriched in place (same role/idx, prefix extended).
                con = sqlite3.connect(path)
                con.execute(
                    "UPDATE steps SET step_payload = ? WHERE idx = 1",
                    (_pb_string(1, "Alte Antwort erweitert"),),
                )
                con.commit()
                con.close()
                time.sleep(0.25)
                events = []
                while not channel.empty():
                    events.append(json.loads(channel.get_nowait()[len("data: "):].strip()))
                types = [e["type"] for e in events]
                self.assertNotIn("session.revert.committed", types,
                                 f"benign completed enrichment triggered false revert: {events}")

                # Rebinding an already persisted user turn to a client ID must not revert either,
                # even when another external turn arrives in the same watcher tick.
                while not channel.empty():
                    channel.get_nowait()
                with state._lock:
                    state._user_idx_ids[(CID, 0)] = "msg_client_rebound_zero"
                con = sqlite3.connect(path)
                con.execute(
                    "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 14, 3, ?, ?)",
                    (2, _pb_string(1, "Externe Frage"), _pb_timestamp(1_797_000_010)),
                )
                con.execute(
                    "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 15, 3, ?, ?)",
                    (3, _pb_string(1, "Externe Antwort"), _pb_timestamp(1_797_000_011)),
                )
                con.commit()
                con.close()
                time.sleep(0.3)
                later = []
                while not channel.empty():
                    later.append(json.loads(channel.get_nowait()[len("data: "):].strip()))
                later_types = [e["type"] for e in later]
                self.assertNotIn("session.revert.committed", later_types,
                                 f"user ID rebind triggered false revert: {later}")
                self.assertIn("session.text.ended", later_types)
            finally:
                state.events.unsubscribe(channel)
                server.server_close()

    def test_placeholder_project_ids_do_not_collapse_distinct_folders(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as state_dir:
            dirs = {}
            for name in ("elektron-net", "riemann", "openchrome"):
                d = os.path.join(tmp, name)
                os.makedirs(d, exist_ok=True)
                dirs[name] = d
            cids = [f"a000000{i}-1111-4000-8000-00000000000{i}" for i in range(1, 4)]
            rows_summary = []
            for i, name in enumerate(("elektron-net", "riemann", "openchrome")):
                cid = cids[i]
                _steps_db(os.path.join(tmp, f"{cid}.db"), [
                    (0, 14, _pb_string(1, cid) + _pb_string(5, f"Arbeit an {name}")),
                ])
                rows_summary.append((
                    cid, "", "", 1, f"2026-12-1{i + 1} 10:00:00+00:00",
                    json.dumps([f"file://{dirs[name]}"]), "default-cli-project",
                ))
            summaries = os.path.join(tmp, "summaries.db")
            _summaries_db(summaries, rows_summary)
            history = os.path.join(tmp, "history.db")
            _history_db(
                history,
                sessions=[
                    (cids[1], dirs["riemann"], "riemann", "", "", "2026-12-12T09:00:00Z",
                     "2026-12-12T10:00:00Z", "Baue eine Nullstellensuche für Riemann"),
                    (cids[0], dirs["elektron-net"], "elektron-net", "", "", "2026-12-11T09:00:00Z",
                     "2026-12-11T10:00:00Z", ""),
                ],
                events=[],
            )
            server = serve(
                port=0, password="pw", conv_dir=tmp, summaries_db=summaries,
                state_dir=state_dir, history_db_path=history, brain_dirs=[],
            )
            port = server.server_address[1]
            threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
            time.sleep(0.1)

            def req(path, method="GET", body=None):
                data = None if body is None else json.dumps(body).encode()
                r = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, data=data)
                r.add_header("Authorization", "Basic " + b64encode(b"opencode:pw").decode())
                if data is not None:
                    r.add_header("Content-Type", "application/json")
                with urllib.request.urlopen(r, timeout=5) as resp:
                    raw = resp.read().decode()
                    return resp.status, (json.loads(raw) if raw else None)

            try:
                _, projects = req("/api/project")
                names = {p.get("name") for p in projects}
                self.assertTrue({"elektron-net", "riemann", "openchrome"}.issubset(names),
                                f"projects collapsed or misnamed: {projects}")
                pids = {p["id"] for p in projects if p.get("name") in {"elektron-net", "riemann", "openchrome"}}
                self.assertEqual(len(pids), 3)
                self.assertNotIn("default-cli-project", {p["id"] for p in projects})
                _, sessions = req("/api/session?limit=20")
                by_cid = {s["id"]: s for s in sessions["data"]}
                session_pids = {by_cid[f"ses_{cid}"]["projectID"] for cid in cids}
                self.assertEqual(len(session_pids), 3,
                                 f"distinct folders share one projectID: {by_cid}")
                self.assertNotIn("default-cli-project", session_pids)
                riemann_title = by_cid[f"ses_{cids[1]}"]["title"]
                self.assertIn("Nullstellensuche", riemann_title)
                self.assertNotIn("· Session", riemann_title)

                # Rename works and stays attached to the correct canonical project.
                st, _ = req(f"/api/session/ses_{cids[0]}", method="PATCH", body={"title": "Wallet Fix"})
                self.assertEqual(st, 204)
                _, renamed = req(f"/api/session/ses_{cids[0]}")
                self.assertEqual(renamed["data"]["title"], "Wallet Fix")
                self.assertEqual(renamed["data"]["location"]["directory"], dirs["elektron-net"])
            finally:
                server.shutdown()
                server.server_close()

    def test_search_starts_recent_and_deepens_on_repeated_polling(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as state_dir:
            recent = "b0000001-1111-4000-8000-000000000001"
            old = "b0000002-1111-4000-8000-000000000002"
            for cid in (recent, old):
                _steps_db(os.path.join(tmp, f"{cid}.db"), [
                    (0, 14, _pb_string(1, "Prompt")),
                ])
            summaries = os.path.join(tmp, "summaries.db")
            _summaries_db(summaries, [
                (recent, "Recent Zeta Project", "zeta", 1, "2026-12-13 12:00:00+00:00",
                 '["file:///tmp/recent"]', "p1"),
                (old, "Ancient Zeta Archive", "zeta", 1, "2026-10-01 12:00:00+00:00",
                 '["file:///tmp/ancient"]', "p2"),
            ])
            history = os.path.join(tmp, "history.db")
            _history_db(history, sessions=[
                (recent, "/tmp/recent", "recent", "Recent Zeta Project", "", "2026-12-13T11:00:00Z",
                 "2026-12-13T12:00:00Z", ""),
                (old, "/tmp/ancient", "ancient", "Ancient Zeta Archive", "", "2026-10-01T11:00:00Z",
                 "2026-10-01T12:00:00Z", "Alte Zeta Arbeit"),
            ], events=[])
            server = serve(
                port=0, password="pw", conv_dir=tmp, summaries_db=summaries,
                state_dir=state_dir, history_db_path=history, brain_dirs=[],
            )
            server.connector_state.source._search_now_ms = 1_797_206_400_000  # 2026-12-14T00:00Z
            port = server.server_address[1]
            threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
            time.sleep(0.1)

            def search():
                r = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/session?search=Zeta&limit=10")
                r.add_header("Authorization", "Basic " + b64encode(b"opencode:pw").decode())
                with urllib.request.urlopen(r, timeout=5) as resp:
                    return json.loads(resp.read().decode())["data"]

            try:
                first = search()
                self.assertEqual([s["id"] for s in first], [f"ses_{recent}"],
                                 f"initial search should start with recent 7-day window: {first}")
                second = search()
                self.assertEqual([s["id"] for s in second], [f"ses_{recent}", f"ses_{old}"],
                                 f"repeated polling search did not deepen to older conversations: {second}")
            finally:
                server.shutdown()
                server.server_close()

    def test_standalone_service_interrupt_kills_child_process_group(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as state_dir:
            cid = "c0000001-1111-4000-8000-000000000001"
            _steps_db(os.path.join(tmp, f"{cid}.db"), [
                (0, 14, _pb_string(1, "Start")),
            ])
            log_path = os.path.join(tmp, "calls.log")
            fake = os.path.join(tmp, "fake-agy")
            with open(fake, "w", encoding="utf-8") as fh:
                fh.write(
                    "#!/usr/bin/env python3\n"
                    "import json, subprocess, sys, time\n"
                    "prompt = sys.argv[sys.argv.index('--print') + 1]\n"
                    f"open({log_path!r}, 'a').write(prompt + '\\n')\n"
                    "if prompt == 'StopMe':\n"
                    "    subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(8)'])\n"
                    "    print(json.dumps({'event': 'init', 'init': {}}), flush=True)\n"
                    "    print(json.dumps({'event': 'step_update', 'step_update': "
                    "{'step_type': 'agent_response', 'text_delta': 'Start'}}), flush=True)\n"
                    "    time.sleep(30)\n"
                    "else:\n"
                    "    print(json.dumps({'event': 'result', 'result': "
                    "{'status': 'SUCCESS', 'response': 'done ' + prompt}}), flush=True)\n"
                )
            os.chmod(fake, 0o755)
            tui_dir = os.path.join(tmp, "no-tui")
            os.makedirs(tui_dir, exist_ok=True)
            server = serve(
                port=0, password="pw", conv_dir=tmp, state_dir=state_dir,
                agy_command=[fake],
            )
            server.connector_state.tui_dir = tui_dir
            port = server.server_address[1]
            threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
            time.sleep(0.1)

            def req(path, method="GET", body=None):
                data = None if body is None else json.dumps(body).encode()
                r = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, data=data)
                r.add_header("Authorization", "Basic " + b64encode(b"opencode:pw").decode())
                if data is not None:
                    r.add_header("Content-Type", "application/json")
                with urllib.request.urlopen(r, timeout=5) as resp:
                    raw = resp.read().decode()
                    return resp.status, (json.loads(raw) if raw else None)

            try:
                st, _ = req(f"/api/session/ses_{cid}/prompt", method="POST",
                            body={"id": "stop-1", "text": "StopMe"})
                self.assertEqual(st, 200)
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    _, active = req("/api/session/active")
                    if f"ses_{cid}" in active["data"]:
                        break
                    time.sleep(0.03)
                _, stopped = req(f"/api/session/ses_{cid}/interrupt", method="POST", body={})
                self.assertEqual(stopped, {"interrupted": True})
                deadline = time.monotonic() + 2.5
                active_now = {"data": {"x": {}}}
                while time.monotonic() < deadline:
                    _, active_now = req("/api/session/active")
                    if f"ses_{cid}" not in active_now["data"]:
                        break
                    time.sleep(0.05)
                self.assertNotIn(f"ses_{cid}", active_now["data"],
                                 "standalone print run stayed active after Stop (child held stdout open)")
                self.assertFalse(server.connector_state.is_session_running(f"ses_{cid}"))
            finally:
                server.shutdown()
                server.server_close()

    def test_new_app_session_runs_standalone_without_tui_and_binds_created_conversation(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as state_dir:
            conv_dir = os.path.join(tmp, "convs")
            workspace = os.path.join(tmp, "workspace")
            tui_dir = os.path.join(tmp, "no-tui")
            os.makedirs(conv_dir)
            os.makedirs(workspace)
            os.makedirs(tui_dir)
            created_cid = "e0000001-1111-4000-8000-000000000001"
            calls_log = os.path.join(tmp, "calls.jsonl")
            cfg_path = os.path.join(tmp, "fake-cfg.json")
            with open(cfg_path, "w", encoding="utf-8") as fh:
                json.dump({
                    "created_cid": created_cid,
                    "conv_dir": conv_dir,
                    "create_db": True,
                    "user_payload": (_pb_string(1, "Erste App-Frage")).hex(),
                    "assistant_payload": (_pb_string(1, "Antwort vom Dienst")).hex(),
                    "reply": "Antwort vom Dienst",
                }, fh)
            fake = os.path.join(tmp, "fake-agy")
            with open(fake, "w", encoding="utf-8") as fh:
                fh.write(
                    "#!/usr/bin/env python3\n"
                    "import json, os, sqlite3, sys\n"
                    "args = sys.argv[1:]\n"
                    "prompt = args[args.index('--print') + 1]\n"
                    "conv = args[args.index('--conversation') + 1] if '--conversation' in args else None\n"
                    f"open({calls_log!r}, 'a').write(json.dumps({{'argv': args, 'prompt': prompt, 'conversation': conv}}) + chr(10))\n"
                    f"cfg = json.load(open({cfg_path!r}))\n"
                    "cid = conv or cfg['created_cid']\n"
                    "if cfg.get('create_db') and conv is None:\n"
                    f"    con = sqlite3.connect(os.path.join(cfg['conv_dir'], cid + '.db'))\n"
                    "    con.execute('CREATE TABLE steps (idx integer PRIMARY KEY, step_type integer NOT NULL DEFAULT 0, status integer NOT NULL DEFAULT 0, has_subtrajectory numeric NOT NULL DEFAULT false, metadata blob, error_details blob, permissions blob, task_details blob, render_info blob, step_payload blob, step_format integer NOT NULL DEFAULT 0)')\n"
                    "    con.execute('INSERT INTO steps (idx, step_type, status, step_payload) VALUES (0, 14, 3, ?)', (bytes.fromhex(cfg['user_payload']),))\n"
                    "    con.execute('INSERT INTO steps (idx, step_type, status, step_payload) VALUES (1, 15, 3, ?)', (bytes.fromhex(cfg['assistant_payload']),))\n"
                    "    con.commit(); con.close()\n"
                    "print(json.dumps({'event': 'init', 'init': {'conversation_id': cid}}), flush=True)\n"
                    "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'response': cfg['reply'], 'conversation_id': cid}}), flush=True)\n"
                )
            os.chmod(fake, 0o755)
            server = serve(
                port=0, password="pw", conv_dir=conv_dir, state_dir=state_dir,
                agy_command=[fake],
            )
            server.connector_state.tui_dir = tui_dir
            port = server.server_address[1]
            threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
            time.sleep(0.1)

            def req(path, method="GET", body=None):
                data = None if body is None else json.dumps(body).encode()
                r = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, data=data)
                r.add_header("Authorization", "Basic " + b64encode(b"opencode:pw").decode())
                if data is not None:
                    r.add_header("Content-Type", "application/json")
                with urllib.request.urlopen(r, timeout=5) as resp:
                    raw = resp.read().decode()
                    return resp.status, (json.loads(raw) if raw else None)

            try:
                st_create, created = req(
                    "/api/session", method="POST",
                    body={"title": "Neue Service-Session", "location": {"directory": workspace}},
                )
                self.assertEqual(st_create, 200, created)
                sid = created["data"]["id"]
                self.assertTrue(os.path.isdir(tui_dir) and not tui_dir.endswith("sock"))

                st_prompt, _ = req(
                    f"/api/session/{sid}/prompt", method="POST",
                    body={"id": "msg_first", "text": "Erste App-Frage"},
                )
                self.assertEqual(st_prompt, 200)
                st_wait, _ = req(f"/api/experimental/session/{sid}/wait", method="POST", body={})
                self.assertEqual(st_wait, 204)

                with open(calls_log, encoding="utf-8") as fh:
                    first_call = json.loads(fh.readline())
                self.assertIsNone(
                    first_call["conversation"],
                    f"new App session must not pass a non-existent --conversation to agy: {first_call}",
                )

                st_get, got = req(f"/api/session/{sid}")
                self.assertEqual(st_get, 200, got)
                self.assertEqual(got["data"]["id"], sid,
                                 "binding an actual conversation must keep the stable App session ID")
                self.assertEqual(got["data"]["location"]["directory"], workspace)

                st_msgs, msgs = req(f"/api/session/{sid}/message?order=asc&limit=50")
                self.assertEqual(st_msgs, 200, msgs)
                joined = json.dumps(msgs["data"], ensure_ascii=False)
                self.assertIn("Erste App-Frage", joined)
                self.assertIn("Antwort vom Dienst", joined)

                st_prompt2, _ = req(
                    f"/api/session/{sid}/prompt", method="POST",
                    body={"id": "msg_second", "text": "Zweite Frage"},
                )
                self.assertEqual(st_prompt2, 200)
                st_wait2, _ = req(f"/api/experimental/session/{sid}/wait", method="POST", body={})
                self.assertEqual(st_wait2, 204)
                with open(calls_log, encoding="utf-8") as fh:
                    calls = [json.loads(line) for line in fh if line.strip()]
                self.assertGreaterEqual(len(calls), 2)
                self.assertEqual(calls[1]["conversation"], created_cid,
                                 f"second prompt must continue the created agy conversation: {calls}")
                self.assertEqual(calls[1]["prompt"], "Zweite Frage")
            finally:
                server.shutdown()
                server.server_close()

    def test_new_app_session_without_sqlite_db_keeps_fallback_transcript(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as state_dir:
            conv_dir = os.path.join(tmp, "convs")
            tui_dir = os.path.join(tmp, "no-tui")
            os.makedirs(conv_dir)
            os.makedirs(tui_dir)
            fake = os.path.join(tmp, "fake-agy")
            with open(fake, "w", encoding="utf-8") as fh:
                fh.write(
                    "#!/usr/bin/env python3\n"
                    "import json, sys\n"
                    "args = sys.argv[1:]\n"
                    "prompt = args[args.index('--print') + 1]\n"
                    "print(json.dumps({'event': 'result', 'result': "
                    "{'status': 'SUCCESS', 'response': 'Fallback ' + prompt}}), flush=True)\n"
                )
            os.chmod(fake, 0o755)
            server = serve(
                port=0, password="pw", conv_dir=conv_dir, state_dir=state_dir,
                agy_command=[fake],
            )
            server.connector_state.tui_dir = tui_dir
            port = server.server_address[1]
            threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
            time.sleep(0.1)

            def req(path, method="GET", body=None):
                data = None if body is None else json.dumps(body).encode()
                r = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, data=data)
                r.add_header("Authorization", "Basic " + b64encode(b"opencode:pw").decode())
                if data is not None:
                    r.add_header("Content-Type", "application/json")
                with urllib.request.urlopen(r, timeout=5) as resp:
                    raw = resp.read().decode()
                    return resp.status, (json.loads(raw) if raw else None)

            try:
                st_create, created = req("/api/session", method="POST", body={"title": "Ohne DB"})
                self.assertEqual(st_create, 200, created)
                sid = created["data"]["id"]
                st_prompt, _ = req(
                    f"/api/session/{sid}/prompt", method="POST",
                    body={"id": "msg_fb", "text": "Hallo"},
                )
                self.assertEqual(st_prompt, 200)
                st_wait, _ = req(f"/api/experimental/session/{sid}/wait", method="POST", body={})
                self.assertEqual(st_wait, 204)
                st_msgs, msgs = req(f"/api/session/{sid}/message?order=asc&limit=50")
                self.assertEqual(st_msgs, 200, msgs)
                joined = json.dumps(msgs["data"], ensure_ascii=False)
                self.assertIn("Hallo", joined)
                self.assertIn("Fallback Hallo", joined)
            finally:
                server.shutdown()
                server.server_close()


class TestPeerPairingAndRemoteContinuation(unittest.TestCase):
    """Two connector instances pair over LAN and continue each other's conversations."""

    def test_pair_list_read_and_continue_peer_conversation(self):
        from agy_modules.connector import lan, pairing

        with tempfile.TemporaryDirectory() as tmp_a, tempfile.TemporaryDirectory() as state_a, \
                tempfile.TemporaryDirectory() as tmp_b, tempfile.TemporaryDirectory() as state_b:
            cid_a = "d0000001-1111-4000-8000-000000000001"
            cid_b = "d0000002-1111-4000-8000-000000000002"
            _steps_db(os.path.join(tmp_a, f"{cid_a}.db"), [
                (0, 14, _pb_string(1, "Lokale Frage A"), _pb_timestamp(1_797_000_000)),
                (1, 15, _pb_string(1, "Lokale Antwort A"), _pb_timestamp(1_797_000_001)),
            ])
            _steps_db(os.path.join(tmp_b, f"{cid_b}.db"), [
                (0, 14, _pb_string(1, "Tablet Frage B"), _pb_timestamp(1_797_000_000)),
                (1, 15, _pb_string(1, "Tablet Antwort B"), _pb_timestamp(1_797_000_001)),
            ])
            sum_a = os.path.join(tmp_a, "summaries.db")
            sum_b = os.path.join(tmp_b, "summaries.db")
            _summaries_db(sum_a, [
                (cid_a, "Lokaler Chat", "A", 2, "2026-12-13 09:00:00+00:00",
                 '["file:///tmp/pcproj"]', "p1"),
            ])
            _summaries_db(sum_b, [
                (cid_b, "Tablet Chat", "B", 2, "2026-12-13 10:00:00+00:00",
                 '["file:///tmp/tabletproj"]', "p2"),
            ])
            # B's fake agy appends the continued turn to the conversation DB.
            calls_b = os.path.join(tmp_b, "calls.log")
            payload_file = os.path.join(tmp_b, "payloads.json")
            with open(payload_file, "w", encoding="utf-8") as fh:
                json.dump({
                    "cid_b": cid_b,
                    "user_payload": (_pb_string(1, cid_b) + _pb_string(5, "Weiter vom PC")).hex(),
                    "assistant_payload": _pb_string(1, "Antwort vom Tablet").hex(),
                }, fh)
            fake_b = os.path.join(tmp_b, "fake-agy")
            with open(fake_b, "w", encoding="utf-8") as fh:
                fh.write(
                    "#!/usr/bin/env python3\n"
                    "import json, sqlite3, sys\n"
                    "args = sys.argv[1:]\n"
                    "prompt = args[args.index('--print') + 1]\n"
                    "cid = args[args.index('--conversation') + 1]\n"
                    f"open({calls_b!r}, 'a').write(cid + '|' + prompt + '\\n')\n"
                    f"cfg = json.load(open({payload_file!r}))\n"
                    f"con = sqlite3.connect({os.path.join(tmp_b, cid_b + '.db')!r})\n"
                    "max_idx = con.execute('SELECT COALESCE(MAX(idx), -1) FROM steps').fetchone()[0]\n"
                    "con.execute('INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 14, 3, ?)',"
                    " (max_idx + 1, bytes.fromhex(cfg['user_payload'])))\n"
                    "con.execute('INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 15, 3, ?)',"
                    " (max_idx + 2, bytes.fromhex(cfg['assistant_payload'])))\n"
                    "con.commit(); con.close()\n"
                    "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'response': 'Antwort vom Tablet'}}), flush=True)\n"
                )
            os.chmod(fake_b, 0o755)
            fake_a = os.path.join(tmp_a, "fake-agy")
            with open(fake_a, "w", encoding="utf-8") as fh:
                fh.write(
                    "#!/usr/bin/env python3\n"
                    "import json, sys\n"
                    "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'response': 'ok'}}), flush=True)\n"
                )
            os.chmod(fake_a, 0o755)

            server_b = serve(
                port=0, password="pw-b", conv_dir=tmp_b, summaries_db=sum_b,
                state_dir=state_b, agy_command=[fake_b],
            )
            port_b = server_b.server_address[1]
            url_b = f"http://127.0.0.1:{port_b}"
            threading.Thread(target=server_b.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
            time.sleep(0.1)

            # Reserve an address for A and prepare a local pairing token for B to call back.
            import http.server as _hs
            probe = _hs.HTTPServer(("127.0.0.1", 0), _hs.BaseHTTPRequestHandler)
            port_a = probe.server_address[1]
            probe.server_close()
            url_a = f"http://127.0.0.1:{port_a}"
            token_a = pairing.issue_session("pw-a")
            token_b_init = pairing.issue_session("pw-b")

            def req(port, path, method="GET", body=None, auth=None):
                data = None if body is None else json.dumps(body).encode()
                r = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, data=data)
                if auth is not None:
                    r.add_header("Authorization", "Basic " + b64encode(("opencode:" + auth).encode()).decode())
                if data is not None:
                    r.add_header("Content-Type", "application/json")
                try:
                    with urllib.request.urlopen(r, timeout=8) as resp:
                        raw = resp.read().decode()
                        return resp.status, (json.loads(raw) if raw else None)
                except urllib.error.HTTPError as exc:
                    raw = exc.read().decode()
                    return exc.code, (json.loads(raw) if raw else None)

            server_a = None
            try:
                # Pair B <- A across the LAN APIs: one-time invite code + callback peer record.
                st_inv, invite = req(port_b, "/api/connector/peer/invite", method="POST",
                                     body={}, auth="pw-b")
                self.assertEqual(st_inv, 200, invite)
                claim_body = {
                    "code": invite["code"],
                    "name": "pc",
                    "url": url_a,
                    "token": token_a,
                }
                st_claim, claimed = req(port_b, "/api/connector/peer/claim", method="POST",
                                        body=claim_body)
                self.assertEqual(st_claim, 200, claimed)
                peer_token_b = claimed["data"]["token"]
                self.assertTrue(peer_token_b)

                # Persisted peer record is 0600 and contains the token without exposing it elsewhere.
                store_b = os.path.join(state_b, "peers.json")
                if os.path.exists(store_b):
                    self.assertEqual(os.stat(store_b).st_mode & 0o777, 0o600)
                _, peers_b = req(port_b, "/api/connector/peers", auth="pw-b")
                peer_names_b = {p["name"] for p in peers_b["data"]}
                self.assertIn("pc", peer_names_b)

                # Store B in A's peer store file and reload at runtime.
                store_a_path = os.path.join(state_a, "peers.json")
                store_a = lan.PeerStore(path=store_a_path)
                store_a.add(url_b, "tablet", peer_token_b)
                self.assertEqual(os.stat(store_a_path).st_mode & 0o777, 0o600)
                self.assertNotIn(peer_token_b, repr(store_a.list()))

                server_a = serve(
                    port=port_a, password="pw-a", conv_dir=tmp_a, summaries_db=sum_a,
                    state_dir=state_a, agy_command=[fake_a],
                )
                threading.Thread(target=server_a.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
                time.sleep(0.1)
                st_reload, _ = req(port_a, "/api/connector/peer/reload", method="POST",
                                   body={}, auth="pw-a")
                self.assertEqual(st_reload, 204)

                # A lists B's session qualified and tagged as peer.
                st_list, listed = req(port_a, "/api/session?parentID=null&archived=false&order=desc&limit=50", auth="pw-a")
                self.assertEqual(st_list, 200)
                remote_id = f"ses_tablet~{cid_b}"
                by_id = {s["id"]: s for s in listed["data"]}
                self.assertIn(remote_id, by_id, f"peer session missing: {listed}")
                self.assertEqual(by_id[remote_id]["metadata"]["peer"], "tablet")

                # B also sees A's local session because claim stored the callback peer.
                st_b_list, b_listed = req(port_b, "/api/session?parentID=null&archived=false&order=desc&limit=50", auth="pw-b")
                self.assertEqual(st_b_list, 200)
                self.assertIn(f"ses_pc~{cid_a}", {s["id"] for s in b_listed["data"]},
                              f"bidirectional pairing missing A on B: {b_listed}")

                # Read remote session and messages through A.
                st_get, got = req(port_a, f"/api/session/{remote_id}", auth="pw-a")
                self.assertEqual(st_get, 200, got)
                self.assertEqual(got["data"]["id"], remote_id)
                self.assertEqual(got["data"]["location"]["directory"], "/tmp/tabletproj")
                st_msg, msgs = req(port_a, f"/api/session/{remote_id}/message?order=desc&limit=20", auth="pw-a")
                self.assertEqual(st_msg, 200, msgs)
                self.assertTrue(any(m.get("text") == "Tablet Antwort B" or
                                    any(p.get("text") == "Tablet Antwort B" for p in (m.get("content") or [])
                                        if isinstance(p, dict))
                                    for m in msgs["data"]))

                # Continue the tablet-owned conversation from the PC through A.
                st_prompt, _ = req(port_a, f"/api/session/{remote_id}/prompt", method="POST",
                                   body={"id": "msg_from_pc", "text": "Weiter vom PC"}, auth="pw-a")
                self.assertEqual(st_prompt, 200)
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline and not os.path.exists(calls_b):
                    time.sleep(0.05)
                self.assertTrue(os.path.exists(calls_b))
                self.assertIn(f"{cid_b}|Weiter vom PC", open(calls_b, encoding="utf-8").read())
                # Wait on B through the proxy, then read the new turn through A.
                st_wait, _ = req(port_a, f"/api/experimental/session/{remote_id}/wait", method="POST",
                                 body={}, auth="pw-a")
                self.assertEqual(st_wait, 204)
                _, msgs2 = req(port_a, f"/api/session/{remote_id}/message?order=asc&limit=50", auth="pw-a")
                joined = json.dumps(msgs2["data"], ensure_ascii=False)
                self.assertIn("Weiter vom PC", joined)
                self.assertIn("Antwort vom Tablet", joined)

                # Unknown peer namespace is rejected cleanly.
                st_unknown, _ = req(port_a, f"/api/session/ses_ghost~{cid_b}", auth="pw-a")
                self.assertEqual(st_unknown, 404)
            finally:
                if server_a is not None:
                    server_a.shutdown()
                    server_a.server_close()
                server_b.shutdown()
                server_b.server_close()


    def test_new_remote_app_session_is_proxied_with_ses_prefix(self):
        """A session created in the App on a peer has no SQLite DB yet.

        Forwarding must keep its `ses_` session id, otherwise the peer sees a
        bare UUID, misses the local session map and answers 404 until the
        first prompt has bound a conversation.
        """
        from agy_modules.connector import lan

        with tempfile.TemporaryDirectory() as tmp_b, tempfile.TemporaryDirectory() as state_a, \
                tempfile.TemporaryDirectory() as state_b:
            fake_b = os.path.join(tmp_b, "fake-agy")
            with open(fake_b, "w", encoding="utf-8") as fh:
                fh.write(
                    "#!/usr/bin/env python3\n"
                    "import json, sys\n"
                    "print(json.dumps({'event': 'result', 'result': "
                    "{'status': 'SUCCESS', 'response': 'Remote ok'}}), flush=True)\n"
                )
            os.chmod(fake_b, 0o755)

            server_b = serve(
                port=0, password="pw-b", conv_dir=tmp_b,
                state_dir=state_b, agy_command=[fake_b],
            )
            port_b = server_b.server_address[1]
            url_b = f"http://127.0.0.1:{port_b}"
            threading.Thread(target=server_b.serve_forever,
                             kwargs={"poll_interval": 0.05}, daemon=True).start()

            store_a = lan.PeerStore(path=os.path.join(state_a, "peers.json"))
            store_a.add(url_b, "tablet", "pw-b")
            server_a = serve(
                port=0, password="pw-a", conv_dir=os.path.join(tmp_b, "a-conv"),
                state_dir=state_a,
            )
            port_a = server_a.server_address[1]
            threading.Thread(target=server_a.serve_forever,
                             kwargs={"poll_interval": 0.05}, daemon=True).start()
            time.sleep(0.1)

            def req(port, path, method="GET", body=None, auth=None):
                data = None if body is None else json.dumps(body).encode()
                r = urllib.request.Request(f"http://127.0.0.1:{port}{path}",
                                           method=method, data=data)
                if auth is not None:
                    r.add_header("Authorization", "Basic " +
                                 b64encode(("opencode:" + auth).encode()).decode())
                if data is not None:
                    r.add_header("Content-Type", "application/json")
                try:
                    with urllib.request.urlopen(r, timeout=8) as resp:
                        raw = resp.read().decode()
                        return resp.status, (json.loads(raw) if raw else None)
                except urllib.error.HTTPError as exc:
                    raw = exc.read().decode()
                    return exc.code, (json.loads(raw) if raw else None)

            try:
                st_create, created = req(port_b, "/api/session", method="POST",
                                        body={"title": "Remote App Session"},
                                        auth="pw-b")
                self.assertEqual(st_create, 200, created)
                local_sid = created["data"]["id"]
                self.assertTrue(local_sid.startswith("ses_"), local_sid)
                remote_sid = f"ses_tablet~{local_sid[len('ses_'):]}"

                st_get, got = req(port_a, f"/api/session/{remote_sid}", auth="pw-a")
                self.assertEqual(st_get, 200, got)
                self.assertEqual(got["data"]["id"], remote_sid)

                st_msgs, msgs = req(port_a, f"/api/session/{remote_sid}/message?order=desc&limit=10",
                                    auth="pw-a")
                self.assertEqual(st_msgs, 200, msgs)

                st_prompt, _ = req(port_a, f"/api/session/{remote_sid}/prompt",
                                   method="POST", body={"id": "msg_remote_new", "text": "Hallo Remote"},
                                   auth="pw-a")
                self.assertEqual(st_prompt, 200)
                st_wait, _ = req(port_a, f"/api/experimental/session/{remote_sid}/wait",
                                 method="POST", body={}, auth="pw-a")
                self.assertEqual(st_wait, 204)
                st_msgs2, msgs2 = req(port_a, f"/api/session/{remote_sid}/message?order=asc&limit=20",
                                      auth="pw-a")
                self.assertEqual(st_msgs2, 200, msgs2)
                self.assertIn("Remote ok", json.dumps(msgs2["data"], ensure_ascii=False))
            finally:
                server_a.shutdown()
                server_a.server_close()
                server_b.shutdown()
                server_b.server_close()


class TestServiceOnlyForkRenameRevert(unittest.TestCase):
    """Strict regressions for fork visibility, rename sync and real revert rewind.

    These tests exercise the connector service alone (HTTP API + SQLite +
    conversation DBs), with no console/TUI session open, against schemas that
    mirror the live Antigravity index tables.
    """

    PARENT_CID = "a1111111-2222-4333-8444-555555555555"
    FORK_CID = "b2222222-3333-4444-8555-666666666666"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = tempfile.TemporaryDirectory()
        self.conv_dir = os.path.join(self.tmp.name, "conversations")
        self.ws_dir = os.path.join(self.tmp.name, "workspace")
        os.makedirs(self.conv_dir)
        os.makedirs(self.ws_dir)
        self.summaries = os.path.join(self.tmp.name, "summaries.db")
        self.cid = self.PARENT_CID
        self.parent_db = os.path.join(self.conv_dir, f"{self.cid}.db")
        base_rows = [
            (0, 14, _pb_string(1, self.cid) + _pb_string(5, "Erste Frage"),
             _pb_timestamp(1_700_000_000)),
            (1, 15, _pb_string(1, "Erste Antwort"),
             _pb_timestamp(1_700_000_001)),
            (2, 14, _pb_string(1, self.cid) + _pb_string(5, "Zweite Frage"),
             _pb_timestamp(1_700_000_002)),
            (3, 15, _pb_string(1, "Zweite Antwort"),
             _pb_timestamp(1_700_000_003)),
        ]
        _rich_steps_db(
            self.parent_db, base_rows, cid=self.cid,
            trajectory_id="traj-parent",
            workspace=self.ws_dir,
            last_user_idx=2,
        )
        self.ws_uris = json.dumps([f"file://{self.ws_dir}"])
        self.base_raw = _raw_summary_blob(
            "Erste Frage", 4, "Alter Titel", 2, workspace=self.ws_dir,
            project_id="proj-1",
        )
        _rich_summaries_db(self.summaries, [
            _summary_row(
                self.cid, "Alter Titel", "Erste Frage", 4,
                "2026-12-13 09:00:00.000000000+00:00", self.ws_uris,
                "proj-1", last_user_idx=2, raw_summary=self.base_raw,
            ),
        ], _base_fts_rows(
            self.cid, "Alter Titel", self.ws_dir, "proj-1", 4,
            chunks=[
                (0, 0, 1, "Erste Frage", "Erste Antwort"),
                (1, 2, 3, "Zweite Frage", "Zweite Antwort"),
            ],
            header_ns=1_600_000_000_000_000_000,
        ))
        self.fake = os.path.join(self.tmp.name, "fake-agy.py")
        self._server = None

    def tearDown(self):
        self._stop_server()
        self.tmp.cleanup()
        self.state_dir.cleanup()

    # -- helpers ---------------------------------------------------------

    def _write_fake_agy(self, created_cid=None, no_db=False, reported_cid=None):
        script = f"""#!/usr/bin/env python3
import json, os, sqlite3, sys, uuid

CONV_DIR = {self.conv_dir!r}
SUMMARIES = {self.summaries!r}
WORKSPACE = {self.ws_dir!r}
CREATED_CID = {created_cid!r}
REPORTED_CID = {reported_cid!r}
NO_DB = {bool(no_db)!r}

def varint(v):
    out = bytearray()
    while True:
        b = v & 0x7f
        v >>= 7
        if v:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)

def pb(field, text):
    data = text.encode("utf-8")
    return varint((field << 3) | 2) + varint(len(data)) + data

def pb_bytes(field, payload):
    return varint((field << 3) | 2) + varint(len(payload)) + payload

def pb_ts(seconds):
    inner = b"\\x08" + varint(int(seconds))
    return varint((1 << 3) | 2) + varint(len(inner)) + inner

args = sys.argv[1:]
text = ""
conv = None
i = 0
while i < len(args):
    if args[i] == "--conversation" and i + 1 < len(args):
        conv = args[i + 1]
        i += 2
    elif args[i] == "--print" and i + 1 < len(args):
        text = args[i + 1]
        i += 2
    else:
        i += 1

if NO_DB:
    print(json.dumps({{"event": "init", "init": {{}}}}), flush=True)
    print(json.dumps({{"event": "result", "result": {{
        "status": "SUCCESS", "response": "Fallback " + text,
    }}}}), flush=True)
    sys.exit(0)

if conv is None:
    conv = CREATED_CID or str(uuid.uuid4())
    new = True
else:
    new = not os.path.exists(os.path.join(CONV_DIR, conv + ".db"))

os.makedirs(CONV_DIR, exist_ok=True)
path = os.path.join(CONV_DIR, conv + ".db")
con = sqlite3.connect(path)
if new:
    con.execute(
        "CREATE TABLE steps (idx integer PRIMARY KEY, step_type integer NOT NULL DEFAULT 0, "
        "status integer NOT NULL DEFAULT 0, has_subtrajectory numeric NOT NULL DEFAULT false, "
        "metadata blob, error_details blob, permissions blob, task_details blob, "
        "render_info blob, step_payload blob, step_format integer NOT NULL DEFAULT 0)"
    )
    con.execute("CREATE TABLE trajectory_meta (trajectory_id text, cascade_id text)")
    con.execute("INSERT INTO trajectory_meta VALUES (?, ?)", ("traj-" + conv[:8], conv))
    con.execute("CREATE TABLE trajectory_metadata_blob (id integer primary key, data blob)")
    con.execute("CREATE TABLE gen_metadata (idx integer, data blob, size integer)")
    con.execute("CREATE TABLE executor_metadata (idx integer, data blob)")
    con.execute("CREATE TABLE parent_references (idx integer, data blob)")
    con.execute("CREATE TABLE battle_mode_infos (idx integer, data blob)")
row = con.execute("SELECT COALESCE(MAX(idx), -1) FROM steps").fetchone()
base = int(row[0] if row and row[0] is not None else -1) + 1
now = 1797000000 + base
reply = "Antwort auf: " + text
con.execute(
    "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, ?, 3, ?, ?)",
    (base, 14, pb_bytes(19, pb(2, text)), pb_ts(now)),
)
con.execute(
    "INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, ?, 3, ?, ?)",
    (base + 1, 15, pb_bytes(20, pb(1, reply)), pb_ts(now + 1)),
)
for table, cols in (
    ("gen_metadata", "(idx, data, size)"),
    ("executor_metadata", "(idx, data)"),
    ("parent_references", "(idx, data)"),
    ("battle_mode_infos", "(idx, data)"),
):
    exists = con.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    if exists:
        for step_idx in (base, base + 1):
            if table == "gen_metadata":
                con.execute("INSERT INTO gen_metadata (idx, data, size) VALUES (?, ?, ?)",
                            (step_idx, b"meta", 4))
            else:
                con.execute(f"INSERT INTO {{table}} {{cols}} VALUES (?, ?)",
                            (step_idx, b"meta"))
con.commit()
con.close()
if os.path.exists(SUMMARIES):
    s = sqlite3.connect(SUMMARIES, timeout=2)
    iso = "2026-12-15 07:00:00.000000000+00:00"
    row = s.execute(
        "SELECT preview FROM conversation_summaries WHERE conversation_id=?", (conv,)
    ).fetchone()
    if row is None:
        raw = pb(1, text[:200]) + varint((2 << 3) | 0) + varint(base + 2) + pb_bytes(15, pb(1, "")) + varint((16 << 3) | 0) + varint(base)
        s.execute(
            "INSERT INTO conversation_summaries (conversation_id, title, preview, step_count, "
            "last_modified_time, workspace_uris, project_id, last_user_input_step_index, raw_summary) "
            "VALUES (?,?,?,?,?,?,?,?,?)",
            (conv, "", text[:100], base + 2, iso,
             json.dumps(["file://" + WORKSPACE]), "proj-1", base, raw),
        )
    else:
        s.execute(
            "UPDATE conversation_summaries SET step_count=?, last_modified_time=?, "
            "last_user_input_step_index=?, preview=CASE WHEN preview IS NULL OR preview='' "
            "THEN ? ELSE preview END WHERE conversation_id=?",
            (base + 2, iso, base, text[:100], conv),
        )
    s.commit()
    s.close()

print(json.dumps({{"event": "init", "init": {{"conversation_id": REPORTED_CID or conv}}}}), flush=True)
print(json.dumps({{"event": "result", "result": {{
    "status": "SUCCESS", "response": reply, "conversation_id": REPORTED_CID or conv,
}}}}), flush=True)
"""
        with open(self.fake, "w", encoding="utf-8") as handle:
            handle.write(script)
        os.chmod(self.fake, 0o755)

    def _start_server(self, agy_command=None):
        if self._server is not None:
            self._stop_server()
        self._server = serve(
            port=0, password="pw", conv_dir=self.conv_dir,
            summaries_db=self.summaries, state_dir=self.state_dir.name,
            agy_command=agy_command or [sys.executable, self.fake],
            history_db_path="", brain_dirs=[],
        )
        self.port = self._server.server_address[1]
        self.thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.05}, daemon=True,
        )
        self.thread.start()
        time.sleep(0.05)

    def _stop_server(self):
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None

    def _req(self, path, method="GET", body=None):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", data=data, method=method,
        )
        req.add_header("Authorization", "Basic " + b64encode(b"opencode:pw").decode())
        if data is not None:
            req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw = resp.read()
                return resp.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as err:
            raw = err.read()
            return err.code, (json.loads(raw) if raw else None)

    @staticmethod
    def _texts(msgs):
        out = []
        for m in msgs:
            if m.get("type") not in ("user", "assistant"):
                continue
            text = m.get("text") or ""
            if not text:
                text = "".join(p.get("text", "") for p in (m.get("content") or []))
            out.append(text)
        return out

    def _messages(self, sid, query="order=asc&limit=100"):
        st, payload = self._req(f"/api/session/{sid}/message?{query}")
        self.assertEqual(st, 200, payload)
        return payload["data"]

    def _summary(self, cid):
        con = sqlite3.connect(self.summaries)
        con.row_factory = sqlite3.Row
        try:
            return con.execute(
                "SELECT * FROM conversation_summaries WHERE conversation_id=?", (cid,)
            ).fetchone()
        finally:
            con.close()

    def _fts_rows(self, cid):
        con = sqlite3.connect(self.summaries)
        con.row_factory = sqlite3.Row
        try:
            return con.execute(
                "SELECT * FROM conversations_fts WHERE conversation_id=? ORDER BY chunk_index",
                (cid,),
            ).fetchall()
        finally:
            con.close()

    def _parents(self):
        con = sqlite3.connect(self.summaries)
        try:
            return con.execute("SELECT conversation_id, parent_id FROM conversation_parents").fetchall()
        finally:
            con.close()

    def _step_indexes(self, cid):
        con = sqlite3.connect(os.path.join(self.conv_dir, f"{cid}.db"))
        try:
            return [r[0] for r in con.execute("SELECT idx FROM steps ORDER BY idx").fetchall()]
        finally:
            con.close()

    def _wait(self, sid):
        st, payload = self._req(
            f"/api/experimental/session/{sid}/wait", method="POST", body={}
        )
        self.assertEqual(st, 204, payload)

    def _drain_events(self, channel):
        events = []
        while not channel.empty():
            frame = channel.get_nowait()
            events.append(json.loads(frame[len("data: "):].strip()))
        return events

    # -- fork visibility -------------------------------------------------

    def test_fork_writes_summary_and_fts_rows_visible_to_tui(self):
        self._write_fake_agy()
        self._start_server()
        st, forked = self._req(
            f"/api/session/ses_{self.cid}/fork", method="POST", body={}
        )
        self.assertEqual(st, 200, forked)
        fork = forked["data"]
        fork_sid = fork["id"]
        fork_cid = fork_sid[4:]
        self.assertTrue(fork["title"].endswith("(fork #1)"))

        row = self._summary(fork_cid)
        self.assertIsNotNone(row, "fork missing from conversation_summaries (invisible in TUI)")
        self.assertEqual(row["title"], fork["title"])
        self.assertEqual(int(row["step_count"]), 4)
        self.assertIn(self.ws_dir, row["workspace_uris"])
        self.assertTrue(row["last_modified_time"])
        raw = bytes(row["raw_summary"])
        self.assertEqual(_pb_field_uint(raw, 2), 4)
        nested = _pb_field_bytes(raw, 15)
        self.assertIsNotNone(nested)
        self.assertEqual(_pb_field_bytes(nested, 1).decode("utf-8"), fork["title"])
        self.assertEqual(_pb_field_bytes(raw, 1).decode("utf-8"), "Erste Frage",
                         "raw_summary field 1 is preview and must not be overwritten by title")
        con = sqlite3.connect(os.path.join(self.conv_dir, f"{fork_cid}.db"))
        fork_traj = con.execute("SELECT trajectory_id FROM trajectory_meta").fetchone()[0]
        con.close()
        self.assertEqual(_pb_field_bytes(raw, 4).decode("utf-8"), fork_traj)

        fts = self._fts_rows(fork_cid)
        headers = [r for r in fts if int(r["chunk_index"]) == -1]
        chunks = [r for r in fts if int(r["chunk_index"]) >= 0]
        self.assertEqual(len(headers), 1, "fork FTS header missing (TUI list query empty)")
        header = headers[0]
        self.assertEqual(header["title"], fork["title"])
        self.assertEqual(int(header["step_count"]), 4)
        self.assertTrue(header["workspace"])
        self.assertTrue(header["project"])
        self.assertGreater(int(header["last_modified_time"]), 1_600_000_000_000_000_000)
        self.assertTrue(chunks)
        self.assertTrue(all((r["title"] or "") == "" for r in chunks),
                        "chunk rows must not duplicate the title")

        parents = {c for c, _ in self._parents()}
        self.assertNotIn(fork_cid, parents,
                         "forks must never be inserted into conversation_parents (hides from TUI)")

        con = sqlite3.connect(self.summaries)
        tui_rows = con.execute(
            "SELECT conversation_id FROM conversations_fts WHERE chunk_index=-1 "
            "AND step_count>0 AND NOT EXISTS (SELECT 1 FROM conversation_parents p "
            "WHERE p.conversation_id=conversations_fts.conversation_id) "
            "ORDER BY last_modified_time DESC"
        ).fetchall()
        con.close()
        tui_ids = [r[0] for r in tui_rows]
        self.assertIn(fork_cid, tui_ids, f"fork not listed by TUI query: {tui_ids}")
        self.assertIn(self.cid, tui_ids)

    def test_partial_fork_trims_steps_and_does_not_leak_reverted_fts(self):
        self._write_fake_agy()
        self._start_server()
        msgs = self._messages(f"ses_{self.cid}")
        second_user = next(m for m in msgs if m.get("type") == "user" and m.get("text") == "Zweite Frage")
        st, forked = self._req(
            f"/api/session/ses_{self.cid}/fork", method="POST",
            body={"before": second_user["id"]},
        )
        self.assertEqual(st, 200, forked)
        fork = forked["data"]
        fork_cid = fork["id"][4:]
        fork_msgs = self._messages(fork["id"])
        self.assertEqual(self._texts(fork_msgs), ["Erste Frage", "Erste Antwort"])

        con = sqlite3.connect(os.path.join(self.conv_dir, f"{fork_cid}.db"))
        step_count = con.execute("SELECT COUNT(*) FROM steps").fetchone()[0]
        con.close()
        self.assertEqual(step_count, 2)

        row = self._summary(fork_cid)
        self.assertIsNotNone(row)
        self.assertEqual(int(row["step_count"]), 2)
        raw = bytes(row["raw_summary"])
        self.assertEqual(_pb_field_uint(raw, 2), 2)
        self.assertEqual(_pb_field_uint(raw, 16), 0)

        chunks = [r for r in self._fts_rows(fork_cid) if int(r["chunk_index"]) >= 0]
        blob = " ".join(f"{r['user_body'] or ''} {r['agent_body'] or ''}" for r in chunks)
        self.assertNotIn("Zweite Frage", blob,
                         f"partial fork FTS leaked reverted suffix: {blob}")
        self.assertNotIn("Zweite Antwort", blob,
                         f"partial fork FTS leaked reverted suffix: {blob}")
        self.assertIn("Erste Frage", blob)

        # Parent stays intact.
        parent_row = self._summary(self.cid)
        self.assertEqual(int(parent_row["step_count"]), 4)
        parent_chunks = " ".join(
            f"{r['user_body'] or ''} {r['agent_body'] or ''}"
            for r in self._fts_rows(self.cid) if int(r["chunk_index"]) >= 0
        )
        self.assertIn("Zweite Frage", parent_chunks)

    # -- rename sync -----------------------------------------------------

    def test_rename_syncs_summary_fts_and_raw_summary_without_clobbering_preview(self):
        self._write_fake_agy()
        self._start_server()
        st, _ = self._req(
            f"/api/session/ses_{self.cid}", method="PATCH",
            body={"title": "Neuer Titel"},
        )
        self.assertEqual(st, 204)
        row = self._summary(self.cid)
        self.assertEqual(row["title"], "Neuer Titel")
        raw = bytes(row["raw_summary"])
        nested = _pb_field_bytes(raw, 15)
        self.assertEqual(_pb_field_bytes(nested, 1).decode("utf-8"), "Neuer Titel")
        self.assertEqual(_pb_field_bytes(raw, 1).decode("utf-8"), "Erste Frage",
                         "rename must not turn preview field 1 into the title")
        fts = self._fts_rows(self.cid)
        header = next(r for r in fts if int(r["chunk_index"]) == -1)
        self.assertEqual(header["title"], "Neuer Titel")
        self.assertTrue(all((r["title"] or "") == "" for r in fts if int(r["chunk_index"]) >= 0))

        # Fork rename also propagates to the Antigravity index.
        st, forked = self._req(
            f"/api/session/ses_{self.cid}/fork", method="POST", body={}
        )
        self.assertEqual(st, 200, forked)
        fork_sid = forked["data"]["id"]
        fork_cid = fork_sid[4:]
        st, _ = self._req(
            f"/api/session/{fork_sid}", method="PATCH",
            body={"title": "Fork Titel Neu"},
        )
        self.assertEqual(st, 204)
        fork_row = self._summary(fork_cid)
        self.assertEqual(fork_row["title"], "Fork Titel Neu")
        fork_header = next(r for r in self._fts_rows(fork_cid) if int(r["chunk_index"]) == -1)
        self.assertEqual(fork_header["title"], "Fork Titel Neu")
        fork_nested = _pb_field_bytes(bytes(fork_row["raw_summary"]), 15)
        self.assertEqual(_pb_field_bytes(fork_nested, 1).decode("utf-8"), "Fork Titel Neu")

    # -- revert stage/commit/clear --------------------------------------

    def test_revert_stage_commit_physically_deletes_and_rewinds(self):
        self._write_fake_agy()
        self._start_server()
        msgs = self._messages(f"ses_{self.cid}")
        second_user = next(m for m in msgs if m.get("type") == "user" and m.get("text") == "Zweite Frage")
        boundary_id = second_user["id"]
        channel = self._server.connector_state.events.subscribe(["session.revert.*"])
        try:
            st, staged = self._req(
                f"/api/session/ses_{self.cid}/revert/stage", method="POST",
                body={"messageID": boundary_id},
            )
            self.assertEqual(st, 200, staged)
            self.assertEqual(staged["data"], {"messageID": boundary_id, "files": []})

            st, _ = self._req(
                f"/api/session/ses_{self.cid}/revert/commit", method="POST", body={}
            )
            self.assertEqual(st, 204)
            events = self._drain_events(channel)
        finally:
            self._server.connector_state.events.unsubscribe(channel)
        committed = [e for e in events if e["type"] == "session.revert.committed"]
        self.assertEqual(len(committed), 1, events)
        self.assertEqual(committed[0]["data"],
                         {"sessionID": f"ses_{self.cid}", "to": boundary_id})

        self.assertEqual(self._step_indexes(self.cid), [0, 1])
        con = sqlite3.connect(self.parent_db)
        for table in ("gen_metadata", "executor_metadata", "parent_references", "battle_mode_infos"):
            remaining = [r[0] for r in con.execute(f"SELECT idx FROM {table} ORDER BY idx")]
            self.assertEqual(remaining, [0, 1], f"{table} kept reverted step rows")
        blob = con.execute("SELECT data FROM trajectory_metadata_blob LIMIT 1").fetchone()[0]
        con.close()
        self.assertEqual(_pb_field_uint(bytes(blob), 16), 0)

        row = self._summary(self.cid)
        self.assertEqual(int(row["step_count"]), 2)
        self.assertEqual(int(row["last_user_input_step_index"]), 0)
        raw = bytes(row["raw_summary"])
        self.assertEqual(_pb_field_uint(raw, 2), 2)
        self.assertEqual(_pb_field_uint(raw, 16), 0)
        header = next(r for r in self._fts_rows(self.cid) if int(r["chunk_index"]) == -1)
        self.assertEqual(int(header["step_count"]), 2)
        chunks_blob = " ".join(
            f"{r['user_body'] or ''} {r['agent_body'] or ''}"
            for r in self._fts_rows(self.cid) if int(r["chunk_index"]) >= 0
        )
        self.assertNotIn("Zweite Frage", chunks_blob)

        self.assertEqual(self._texts(self._messages(f"ses_{self.cid}")),
                         ["Erste Frage", "Erste Antwort"])

        # Next prompt must continue at the cut point, not append at the old tail.
        st, _ = self._req(
            f"/api/session/ses_{self.cid}/prompt", method="POST",
            body={"id": "msg_after_revert", "text": "Dritte Frage"},
        )
        self.assertEqual(st, 200)
        self._wait(f"ses_{self.cid}")
        after_msgs = self._messages(f"ses_{self.cid}")
        texts = self._texts(after_msgs)
        self.assertEqual(texts, ["Erste Frage", "Erste Antwort", "Dritte Frage",
                                 "Antwort auf: Dritte Frage"])
        self.assertNotIn("Zweite", " | ".join(texts))
        self.assertIn(2, self._step_indexes(self.cid))
        self.assertNotIn(4, self._step_indexes(self.cid),
                         "new prompt was appended at the old tail instead of rewinding")
        user_new = [m for m in after_msgs if m.get("type") == "user" and m.get("text") == "Dritte Frage"]
        self.assertEqual(user_new[0]["id"], "msg_after_revert")

    def test_revert_stage_validates_errors_and_rejects_busy(self):
        self._write_fake_agy()
        self._start_server()
        st, payload = self._req(
            f"/api/session/ses_{self.cid}/revert/stage", method="POST",
            body={"messageID": "msg_missing_xyz"},
        )
        self.assertEqual(st, 404)
        self.assertEqual(payload["_tag"], "MessageNotFoundError")
        self.assertEqual(payload["sessionID"], f"ses_{self.cid}")
        self.assertEqual(payload["messageID"], "msg_missing_xyz")

        st, payload = self._req(
            "/api/session/ses_00000000-0000-0000-0000-000000000000/revert/stage",
            method="POST", body={"messageID": "msg_x"},
        )
        self.assertEqual(st, 404)
        self.assertEqual(payload["_tag"], "SessionNotFoundError")

        msgs = self._messages(f"ses_{self.cid}")
        first_user = next(m for m in msgs if m.get("type") == "user")
        state = self._server.connector_state
        state.set_external_busy(f"ses_{self.cid}", self.cid)
        try:
            for path, method, body in (
                (f"/api/session/ses_{self.cid}/revert/stage", "POST",
                 {"messageID": first_user["id"]}),
                (f"/api/session/ses_{self.cid}/revert/commit", "POST", {}),
                (f"/api/session/ses_{self.cid}/revert", "DELETE", None),
            ):
                st, payload = self._req(path, method=method, body=body)
                self.assertEqual(st, 409, (path, payload))
                self.assertEqual(payload["_tag"], "SessionBusyError")
                self.assertEqual(payload["sessionID"], f"ses_{self.cid}")
        finally:
            state.clear_external_busy(f"ses_{self.cid}")

    def test_revert_clear_is_redo_and_keeps_steps(self):
        self._write_fake_agy()
        self._start_server()
        msgs = self._messages(f"ses_{self.cid}")
        second_user = next(m for m in msgs if m.get("type") == "user" and m.get("text") == "Zweite Frage")
        st, staged = self._req(
            f"/api/session/ses_{self.cid}/revert/stage", method="POST",
            body={"messageID": second_user["id"]},
        )
        self.assertEqual(st, 200, staged)
        self.assertTrue(self._server.connector_state.has_staged_revert(f"ses_{self.cid}"))

        channel = self._server.connector_state.events.subscribe(["session.revert.*"])
        try:
            st, _ = self._req(
                f"/api/session/ses_{self.cid}/revert", method="DELETE"
            )
            self.assertEqual(st, 204)
            events = self._drain_events(channel)
        finally:
            self._server.connector_state.events.unsubscribe(channel)
        self.assertTrue(any(e["type"] == "session.revert.cleared" for e in events), events)
        self.assertFalse(self._server.connector_state.has_staged_revert(f"ses_{self.cid}"))
        self.assertEqual(self._step_indexes(self.cid), [0, 1, 2, 3])
        self.assertEqual(self._texts(self._messages(f"ses_{self.cid}")),
                         ["Erste Frage", "Erste Antwort", "Zweite Frage", "Zweite Antwort"])
        # Commit with nothing staged is a no-op.
        st, _ = self._req(
            f"/api/session/ses_{self.cid}/revert/commit", method="POST", body={}
        )
        self.assertEqual(st, 204)
        self.assertEqual(self._step_indexes(self.cid), [0, 1, 2, 3])

    def test_prompt_auto_commits_staged_revert_before_admission(self):
        self._write_fake_agy()
        self._start_server()
        msgs = self._messages(f"ses_{self.cid}")
        second_user = next(m for m in msgs if m.get("type") == "user" and m.get("text") == "Zweite Frage")
        st, _ = self._req(
            f"/api/session/ses_{self.cid}/revert/stage", method="POST",
            body={"messageID": second_user["id"]},
        )
        self.assertEqual(st, 200)
        # No explicit commit: sending the next prompt must settle the revert first.
        st, _ = self._req(
            f"/api/session/ses_{self.cid}/prompt", method="POST",
            body={"id": "msg_auto_revert", "text": "Auto Frage"},
        )
        self.assertEqual(st, 200)
        self._wait(f"ses_{self.cid}")
        msgs_after = self._messages(f"ses_{self.cid}")
        self.assertEqual(self._texts(msgs_after),
                         ["Erste Frage", "Erste Antwort", "Auto Frage",
                          "Antwort auf: Auto Frage"])
        self.assertFalse(self._server.connector_state.has_staged_revert(f"ses_{self.cid}"))
        self.assertEqual(self._step_indexes(self.cid), [0, 1, 2, 3])
        user_auto = [m for m in msgs_after if m.get("type") == "user" and m.get("text") == "Auto Frage"]
        self.assertEqual(user_auto[0]["id"], "msg_auto_revert")

    # -- persistence / restart ------------------------------------------

    def test_client_message_id_binding_survives_restart_for_revert(self):
        self._write_fake_agy()
        self._start_server()
        st, _ = self._req(
            f"/api/session/ses_{self.cid}/prompt", method="POST",
            body={"id": "msg_custom_persist_1", "text": "Persistierte Frage"},
        )
        self.assertEqual(st, 200)
        self._wait(f"ses_{self.cid}")
        msgs = self._messages(f"ses_{self.cid}")
        target = next(m for m in msgs if m.get("type") == "user" and m.get("text") == "Persistierte Frage")
        self.assertEqual(target["id"], "msg_custom_persist_1")
        self.assertEqual(self._step_indexes(self.cid), [0, 1, 2, 3, 4, 5])

        self._stop_server()
        self._start_server()
        # Resolve immediately from the persisted binding, without refetching messages first.
        st, staged = self._req(
            f"/api/session/ses_{self.cid}/revert/stage", method="POST",
            body={"messageID": "msg_custom_persist_1"},
        )
        self.assertEqual(st, 200, staged)
        st, _ = self._req(
            f"/api/session/ses_{self.cid}/revert/commit", method="POST", body={}
        )
        self.assertEqual(st, 204)
        self.assertEqual(self._step_indexes(self.cid), [0, 1, 2, 3])
        self.assertEqual(self._texts(self._messages(f"ses_{self.cid}")),
                         ["Erste Frage", "Erste Antwort", "Zweite Frage", "Zweite Antwort"])

    def test_app_created_session_binding_survives_restart_for_revert(self):
        created_cid = "c3333333-4444-4555-8666-777777777777"
        self._write_fake_agy(created_cid=created_cid)
        self._start_server()
        st, created = self._req(
            "/api/session", method="POST",
            body={"title": "Neue Service-Session", "location": {"directory": self.ws_dir}},
        )
        self.assertEqual(st, 200, created)
        sid = created["data"]["id"]
        st, _ = self._req(
            f"/api/session/{sid}/prompt", method="POST",
            body={"id": "msg_custom_app_new", "text": "App Frage"},
        )
        self.assertEqual(st, 200)
        self._wait(sid)
        msgs = self._messages(sid)
        self.assertEqual(self._texts(msgs), ["App Frage", "Antwort auf: App Frage"])
        self.assertEqual(msgs[0]["id"], "msg_custom_app_new")
        self._stop_server()

        self._start_server()
        st, staged = self._req(
            f"/api/session/{sid}/revert/stage", method="POST",
            body={"messageID": "msg_custom_app_new"},
        )
        self.assertEqual(st, 200, staged)
        st, _ = self._req(
            f"/api/session/{sid}/revert/commit", method="POST", body={}
        )
        self.assertEqual(st, 204)
        self.assertEqual(self._step_indexes(created_cid), [])
        self.assertEqual(self._texts(self._messages(sid)), [])

    def test_client_minted_session_id_create_prompt_and_messages_without_tui(self):
        """Android mints its own non-UUID `ses_<time><random>` IDs on POST /api/session."""
        created_cid = "d4444444-5555-4666-8777-888888888888"
        self._write_fake_agy(created_cid=created_cid)
        self._start_server()
        client_sid = "ses_d875222f5ffe68aTzbR5i0i1x1"

        st, created = self._req(
            "/api/session", method="POST",
            body={"id": client_sid, "location": {"directory": self.ws_dir}},
        )
        self.assertEqual(st, 200, created)
        self.assertEqual(created["data"]["id"], client_sid)
        # Retrying the create with the same client-made ID is idempotent.
        st, again = self._req(
            "/api/session", method="POST",
            body={"id": client_sid, "location": {"directory": self.ws_dir}},
        )
        self.assertEqual(st, 200, again)
        self.assertEqual(again["data"]["id"], client_sid)

        st, bad = self._req(
            "/api/session", method="POST",
            body={"id": "../escape", "location": {"directory": self.ws_dir}},
        )
        self.assertEqual(st, 400, bad)

        st, queued = self._req(
            f"/api/session/{client_sid}/prompt", method="POST",
            body={"id": "msg_client_minted_1", "text": "Erste App-Frage"},
        )
        self.assertEqual(st, 200, queued)
        self._wait(client_sid)
        msgs = self._messages(client_sid)
        self.assertEqual(self._texts(msgs),
                         ["Erste App-Frage", "Antwort auf: Erste App-Frage"])
        self.assertEqual(msgs[0]["id"], "msg_client_minted_1")

        st, fetched = self._req(f"/api/session/{client_sid}")
        self.assertEqual(st, 200, fetched)
        self.assertEqual(fetched["data"]["id"], client_sid)
        st, page = self._req(
            "/api/session?parentID=null&archived=false&order=desc&limit=50"
        )
        self.assertEqual(st, 200)
        self.assertIn(client_sid, [s["id"] for s in page["data"]])

        st, _ = self._req(
            f"/api/session/{client_sid}/prompt", method="POST",
            body={"id": "msg_client_minted_2", "text": "Zweite App-Frage"},
        )
        self.assertEqual(st, 200)
        self._wait(client_sid)
        self.assertEqual(
            self._texts(self._messages(client_sid)),
            ["Erste App-Frage", "Antwort auf: Erste App-Frage",
             "Zweite App-Frage", "Antwort auf: Zweite App-Frage"],
        )
        entry = self._server.connector_state.meta_store.get_session(client_sid)
        self.assertEqual(entry.get("bound_conversation_id"), created_cid)

    def test_client_minted_session_id_without_db_keeps_fallback_transcript(self):
        self._write_fake_agy(no_db=True)
        self._start_server()
        client_sid = "ses_d875222f5ffe68aTzbR5i0i1x2"
        st, created = self._req(
            "/api/session", method="POST",
            body={"id": client_sid, "location": {"directory": self.ws_dir}},
        )
        self.assertEqual(st, 200, created)
        st, _ = self._req(
            f"/api/session/{client_sid}/prompt", method="POST",
            body={"id": "msg_client_minted_fb", "text": "Hallo"},
        )
        self.assertEqual(st, 200)
        self._wait(client_sid)
        self.assertEqual(self._texts(self._messages(client_sid)),
                         ["Hallo", "Fallback Hallo"])

    # -- service-only legacy revert restart / content search -----------

    def test_restart_keeps_valid_legacy_staged_revert_and_prompt_rewinds_fork(self):
        self._write_fake_agy()
        self._start_server()
        st, forked = self._req(
            f"/api/session/ses_{self.cid}/fork", method="POST", body={}
        )
        self.assertEqual(st, 200, forked)
        fork = forked["data"]
        fork_sid = fork["id"]
        fork_cid = fork_sid[4:]
        msgs = self._messages(fork_sid)
        second_user = next(
            m for m in msgs if m.get("type") == "user" and m.get("text") == "Zweite Frage"
        )
        boundary_id = second_user["id"]
        self._stop_server()

        # Simulate a pre-fix connector restart: staged revert persisted without
        # a validated `revert_boundary` entry.
        meta_path = os.path.join(self.state_dir.name, "connector-meta.json")
        with open(meta_path, "r", encoding="utf-8") as handle:
            raw = json.load(handle)
        entry = raw["sessions"].setdefault(fork_cid, {})
        entry["revert"] = {"files": [], "messageID": boundary_id}
        entry.pop("revert_boundary", None)
        with open(meta_path, "w", encoding="utf-8") as handle:
            json.dump(raw, handle)

        self._start_server()
        st, info = self._req(f"/api/session/{fork_sid}")
        self.assertEqual(st, 200, info)
        self.assertEqual(
            (info["data"].get("revert") or {}).get("messageID"),
            boundary_id,
            "valid legacy staged revert was dropped on service restart",
        )

        # Sending the next prompt must first persist the rewind in the fork DB
        # (service-only, no TUI), then continue from the cut point.
        st, _ = self._req(
            f"/api/session/{fork_sid}/prompt", method="POST",
            body={"id": "msg_fork_continue", "text": "Fortsetzung"},
        )
        self.assertEqual(st, 200)
        self._wait(fork_sid)
        texts = self._texts(self._messages(fork_sid))
        self.assertEqual(
            texts,
            ["Erste Frage", "Erste Antwort", "Fortsetzung", "Antwort auf: Fortsetzung"],
        )
        self.assertEqual(self._step_indexes(fork_cid), [0, 1, 2, 3])
        self.assertEqual(self._step_indexes(self.cid), [0, 1, 2, 3],
                         "parent DB must stay untouched by fork revert")
        _, info2 = self._req(f"/api/session/{fork_sid}")
        self.assertNotIn("revert", info2["data"])
        fork_chunks = " ".join(
            f"{r['user_body'] or ''} {r['agent_body'] or ''}"
            for r in self._fts_rows(fork_cid) if int(r["chunk_index"]) >= 0
        )
        self.assertNotIn("Zweite Frage", fork_chunks)

    def test_revert_clear_is_reflected_immediately_in_session_lookup(self):
        """Overrides are derived from connector-meta.json on every read (no stale cache)."""
        self._write_fake_agy()
        self._start_server()
        msgs = self._messages(f"ses_{self.cid}")
        second_user = next(
            m for m in msgs if m.get("type") == "user" and m.get("text") == "Zweite Frage"
        )
        st, _ = self._req(
            f"/api/session/ses_{self.cid}/revert/stage", method="POST",
            body={"messageID": second_user["id"]},
        )
        self.assertEqual(st, 200)
        _, staged_info = self._req(f"/api/session/ses_{self.cid}")
        self.assertIn("revert", staged_info["data"])
        st, _ = self._req(f"/api/session/ses_{self.cid}/revert", method="DELETE")
        self.assertEqual(st, 204)
        _, cleared = self._req(f"/api/session/ses_{self.cid}")
        self.assertNotIn("revert", cleared["data"],
                         "cleared revert stayed visible through stale in-memory session copy")

    def _add_fts_session(self, cid, title, modified_iso, *, user_body="", agent_body="",
                         chunks=None, workspace=None, project="proj-1", parent_id=""):
        ws = workspace or self.ws_dir
        con = sqlite3.connect(self.summaries)
        con.execute(
            "INSERT OR REPLACE INTO conversation_summaries "
            "(conversation_id, title, preview, step_count, last_modified_time, "
            " workspace_uris, project_id, parent_conversation_id) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (cid, title, "", 2, modified_iso, json.dumps([f"file://{ws}"]),
             project, parent_id),
        )
        con.execute("DELETE FROM conversations_fts WHERE conversation_id=?", (cid,))
        header_ns = 1_700_000_000_000_000_000
        con.execute(
            "INSERT INTO conversations_fts (conversation_id, chunk_index, chunk_first_step, "
            "chunk_last_step, last_modified_time, step_count, last_step_created_at, archived, "
            "user_step_byte_offsets, agent_step_byte_offsets, title, workspace, project, "
            "user_body, agent_body) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (cid, -1, 0, 0, header_ns, 2, header_ns, 0, b"", b"", title,
             os.path.basename(ws.rstrip("/")), project, "", ""),
        )
        if chunks is None:
            chunks = [(0, 0, 1, user_body, agent_body)]
        for chunk_idx, first, last, ubody, abody in chunks:
            con.execute(
                "INSERT INTO conversations_fts (conversation_id, chunk_index, chunk_first_step, "
                "chunk_last_step, last_modified_time, step_count, last_step_created_at, archived, "
                "user_step_byte_offsets, agent_step_byte_offsets, title, workspace, project, "
                "user_body, agent_body) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (cid, chunk_idx, first, last, 0, 0, 0, 0, b"", b"", "", "", "", ubody, abody),
            )
        con.commit()
        con.close()

    def test_content_search_progressive_fts_without_scanning_turns(self):
        old_cid = "d1111111-2222-4333-8444-555555555555"
        self._add_fts_session(
            old_cid, "Altes Projekt", "2026-11-01 10:00:00+00:00",
            chunks=[
                (0, 0, 1, "Frage mit Photonenquelle im Text", "Antwort"),
                (1, 2, 3, "Weiterer Verlauf", "Die Kernaussage steht im Agententext"),
            ],
        )
        # Ensure summaries-derived titles are deterministic and isolated.
        self._write_fake_agy()
        self._start_server()
        source = self._server.connector_state.source
        source._search_now_ms = 1_797_210_000_000  # 2026-12-13T10:00Z
        scanned = []
        original_turns = source.turns

        def counted_turns(cid, include_tools=False):
            scanned.append(cid)
            return original_turns(cid, include_tools=include_tools)

        source.turns = counted_turns
        try:
            # Stage 0 = 7-day window: old conversation excluded.
            st, first = self._req("/api/session?search=Photonenquelle+Kernaussage&limit=10")
            self.assertEqual(st, 200, first)
            self.assertEqual(first["data"], [])
            # Stage 1 = 90-day window: multi-token match across FTS chunks appears.
            st, second = self._req("/api/session?search=Photonenquelle+Kernaussage&limit=10")
            self.assertEqual(st, 200, second)
            ids = [item["id"] for item in second["data"]]
            self.assertEqual(ids, [f"ses_{old_cid}"])
            self.assertIn("Photonenquelle", second["data"][0]["title"])
            self.assertNotIn(
                old_cid, scanned,
                "content search parsed the old conversation DB instead of using FTS",
            )
        finally:
            source.turns = original_turns

    def test_content_search_pagination_cursor_preserves_search_and_snippet(self):
        cids = [
            "e1111111-2222-4333-8444-555555555551",
            "e1111111-2222-4333-8444-555555555552",
            "e1111111-2222-4333-8444-555555555553",
        ]
        dates = ["2026-12-10 10:00:00+00:00", "2026-12-11 10:00:00+00:00",
                 "2026-12-12 10:00:00+00:00"]
        for cid, date in zip(cids, dates):
            self._add_fts_session(
                cid, f"Projekt {cid[-2:]}", date,
                agent_body=f"Inhalt mit Neutrinoquelle im Chunk {cid[-1:]}",
            )
        self._write_fake_agy()
        self._start_server()
        source = self._server.connector_state.source
        source._search_now_ms = 1_797_210_000_000
        # A local stale copy (App/register cache) must not overwrite the search hit.
        self._server.connector_state.meta_store.set_session_fields(
            f"ses_{cids[2]}",
            {
                "created_meta": schema.session_info(
                    f"ses_{cids[2]}", self.ws_dir, 1, 2,
                    title="Lokaler Alter Titel", project_id="proj-1",
                ),
                "dir": self.ws_dir,
            },
        )
        st, page1 = self._req(
            "/api/session?search=Neutrinoquelle&limit=1&parentID=null&archived=false&order=desc"
        )
        self.assertEqual(st, 200, page1)
        self.assertEqual([s["id"] for s in page1["data"]], [f"ses_{cids[2]}"])
        self.assertIn("Neutrinoquelle", page1["data"][0]["title"])
        cursor1 = page1["cursor"]["next"]
        self.assertIsNotNone(cursor1)

        # App's After cursor request carries only `cursor` + `limit`; filters and
        # progressive stage must survive in the cursor.
        st, page2 = self._req(f"/api/session?limit=1&cursor={quote(cursor1)}")
        self.assertEqual(st, 200, page2)
        self.assertEqual([s["id"] for s in page2["data"]], [f"ses_{cids[1]}"])
        self.assertIn("Neutrinoquelle", page2["data"][0]["title"])
        cursor2 = page2["cursor"]["next"]
        self.assertIsNotNone(cursor2)
        st, page3 = self._req(f"/api/session?limit=1&cursor={quote(cursor2)}")
        self.assertEqual(st, 200, page3)
        self.assertEqual([s["id"] for s in page3["data"]], [f"ses_{cids[0]}"])
        self.assertIsNone(page3["cursor"]["next"])

    def test_fork_prompt_never_rebinds_to_parent_reported_by_cli(self):
        """Service-only fork continuation must not re-point at CLI-reported parent.

        Regression: after sending a message in a forked conversation the fork
        could be rebound to the parent conversation id reported by the CLI,
        making the unforked state appear and losing the new turn in the fork.
        """
        self._write_fake_agy()
        self._start_server()
        st, forked = self._req(
            f"/api/session/ses_{self.cid}/fork", method="POST", body={}
        )
        self.assertEqual(st, 200, forked)
        fork = forked["data"]
        fork_sid = fork["id"]
        fork_cid = fork_sid[4:]
        self._stop_server()

        # Fake CLI now reports the parent conversation id even though it was
        # invoked with `--conversation <fork_cid>` and appends to the fork DB.
        self._write_fake_agy(reported_cid=self.cid)
        self._start_server()
        st, _ = self._req(
            f"/api/session/{fork_sid}/prompt", method="POST",
            body={"id": "msg_fork_guard", "text": "Fork Frage"},
        )
        self.assertEqual(st, 200)
        self._wait(fork_sid)

        self.assertEqual(
            self._texts(self._messages(fork_sid)),
            ["Erste Frage", "Erste Antwort", "Zweite Frage", "Zweite Antwort",
             "Fork Frage", "Antwort auf: Fork Frage"],
        )
        self.assertEqual(
            self._texts(self._messages(f"ses_{self.cid}")),
            ["Erste Frage", "Erste Antwort", "Zweite Frage", "Zweite Antwort"],
            "parent conversation must not receive fork turn",
        )
        state = self._server.connector_state
        self.assertEqual(
            state.conversation_for_session(fork_sid), fork_cid,
            "fork session must stay pointed at its own conversation, not parent",
        )
        self.assertNotIn("Antwort auf: Fork Frage",
                         " | ".join(self._texts(self._messages(f"ses_{self.cid}"))))
        self.assertIn("Fork Frage", self._texts(self._messages(fork_sid)))

    # -- fallback transcript (no SQLite DB) -----------------------------

    def test_fallback_session_revert_slices_transcript_and_clear_keeps_it(self):
        self._write_fake_agy(no_db=True)
        self._start_server()
        st, created = self._req(
            "/api/session", method="POST", body={"title": "Ohne DB"}
        )
        self.assertEqual(st, 200, created)
        sid = created["data"]["id"]
        for msg_id, text in (("msg_fb_1", "Eins"), ("msg_fb_2", "Zwei")):
            st, _ = self._req(
                f"/api/session/{sid}/prompt", method="POST",
                body={"id": msg_id, "text": text},
            )
            self.assertEqual(st, 200)
            self._wait(sid)
        msgs = self._messages(sid)
        self.assertEqual(self._texts(msgs),
                         ["Eins", "Fallback Eins", "Zwei", "Fallback Zwei"])
        target = next(m for m in msgs if m.get("type") == "user" and m.get("id") == "msg_fb_2")

        st, staged = self._req(
            f"/api/session/{sid}/revert/stage", method="POST",
            body={"messageID": target["id"]},
        )
        self.assertEqual(st, 200, staged)
        st, _ = self._req(f"/api/session/{sid}/revert", method="DELETE")
        self.assertEqual(st, 204)
        self.assertEqual(self._texts(self._messages(sid)),
                         ["Eins", "Fallback Eins", "Zwei", "Fallback Zwei"])

        st, _ = self._req(
            f"/api/session/{sid}/revert/stage", method="POST",
            body={"messageID": target["id"]},
        )
        self.assertEqual(st, 200)
        st, _ = self._req(f"/api/session/{sid}/revert/commit", method="POST", body={})
        self.assertEqual(st, 204)
        self.assertEqual(self._texts(self._messages(sid)),
                         ["Eins", "Fallback Eins"])

    # -- legacy metadata reconciliation at startup ----------------------

    def test_startup_reconciles_legacy_fork_title_and_stale_revert(self):
        parent_cid = self.cid
        fork_cid = self.FORK_CID
        fork_db = os.path.join(self.conv_dir, f"{fork_cid}.db")
        _rich_steps_db(
            fork_db, [
                (0, 14, _pb_string(1, fork_cid) + _pb_string(5, "Erste Frage"),
                 _pb_timestamp(1_700_000_000)),
                (1, 15, _pb_string(1, "Erste Antwort"), _pb_timestamp(1_700_000_001)),
            ],
            cid=fork_cid, trajectory_id="traj-legacy-fork",
            workspace=self.ws_dir, last_user_idx=0,
        )
        meta_path = os.path.join(self.state_dir.name, "connector-meta.json")
        meta_payload = {
            "version": 1,
            "sessions": {
                parent_cid: {
                    "created_meta": schema.session_info(
                        f"ses_{parent_cid}", self.ws_dir, 1, 2,
                        title="Legacy Umbenannt", project_id="proj-1",
                    ),
                    "title": "Legacy Umbenannt",
                    "directory": self.ws_dir,
                    "project_id": "proj-1",
                },
                fork_cid: {
                    "created_meta": schema.session_info(
                        f"ses_{fork_cid}", self.ws_dir, 1, 2,
                        title="Legacy Fork Titel", project_id="proj-1",
                    ),
                    "title": "Legacy Fork Titel",
                    "directory": self.ws_dir,
                    "project_id": "proj-1",
                    "fork_meta": {
                        "sessionID": f"ses_{parent_cid}",
                        "boundary": {"type": "through", "messageID": "msg_old"},
                    },
                    "revert": {"files": [], "messageID": "msg_stale_legacy"},
                },
            },
            "projects": {}, "config": {}, "forms": {}, "permissions": {},
            "saved_permissions": {},
        }
        with open(meta_path, "w", encoding="utf-8") as handle:
            json.dump(meta_payload, handle)

        self._write_fake_agy()
        self._start_server()
        state = self._server.connector_state

        parent_row = self._summary(parent_cid)
        self.assertEqual(parent_row["title"], "Legacy Umbenannt")
        parent_raw = bytes(parent_row["raw_summary"])
        self.assertEqual(_pb_field_bytes(
            _pb_field_bytes(parent_raw, 15), 1).decode("utf-8"), "Legacy Umbenannt")
        self.assertEqual(_pb_field_bytes(parent_raw, 1).decode("utf-8"), "Erste Frage")
        parent_header = next(
            r for r in self._fts_rows(parent_cid) if int(r["chunk_index"]) == -1
        )
        self.assertEqual(parent_header["title"], "Legacy Umbenannt")

        fork_row = self._summary(fork_cid)
        self.assertIsNotNone(fork_row, "legacy fork index row was not backfilled at startup")
        self.assertEqual(fork_row["title"], "Legacy Fork Titel")
        self.assertEqual(int(fork_row["step_count"]), 2)
        fork_headers = [
            r for r in self._fts_rows(fork_cid) if int(r["chunk_index"]) == -1
        ]
        self.assertEqual(len(fork_headers), 1)
        self.assertEqual(fork_headers[0]["title"], "Legacy Fork Titel")
        parents = {c for c, _ in self._parents()}
        self.assertNotIn(fork_cid, parents)
        # Pre-fix staged reverts without a validated boundary must be dropped.
        fork_entry = state.meta_store.get_session(fork_cid)
        self.assertNotIn("revert", fork_entry)
        self.assertNotIn("revert_boundary", fork_entry)


def _summary_row(cid, title, preview, step_count, modified, workspace_uris,
                 project_id, *, last_user_idx=-1, raw_summary=None,
                 parent_id="", status="", source="", agent_name="",
                 nesting_depth=0, not_fully_idle=0, killed=0,
                 app_data_dir="antigravity-cli"):
    return {
        "conversation_id": cid,
        "title": title,
        "preview": preview,
        "step_count": step_count,
        "last_modified_time": modified,
        "workspace_uris": workspace_uris,
        "status": status,
        "source": source,
        "project_id": project_id,
        "agent_name": agent_name,
        "parent_conversation_id": parent_id,
        "nesting_depth": nesting_depth,
        "battle_id": None,
        "winning_conversation_id": None,
        "not_fully_idle": not_fully_idle,
        "killed": killed,
        "last_user_input_time": "2026-12-13 09:00:00+00:00",
        "last_user_input_step_index": last_user_idx,
        "app_data_dir": app_data_dir,
        "raw_summary": raw_summary,
        "group_id": None,
    }


def _base_fts_rows(cid, title, workspace, project, step_count, *, chunks=(),
                   header_ns=1_600_000_000_000_000_000, last_modified_ns=None):
    rows = [(
        cid, -1, 0, 0, int(last_modified_ns if last_modified_ns is not None else header_ns),
        int(step_count), int(header_ns), 0, b"", b"", title,
        workspace.rsplit("/", 1)[-1], project, "", "",
    )]
    for chunk_index, first, last, user_body, agent_body in chunks:
        rows.append((
            cid, int(chunk_index), int(first), int(last), 0, 0, 0, 0, b"", b"",
            "", "", "", user_body, agent_body,
        ))
    return rows


def _rich_summaries_db(path, summary_rows, fts_rows=()):
    con = sqlite3.connect(path)
    con.execute(
        "CREATE TABLE conversation_summaries ("
        "conversation_id text PRIMARY KEY, title text, preview text, "
        "step_count integer, last_modified_time text, workspace_uris text, "
        "status text, source text, project_id text, agent_name text, "
        "parent_conversation_id text, nesting_depth integer, battle_id text, "
        "winning_conversation_id text, not_fully_idle integer, killed integer, "
        "last_user_input_time text, last_user_input_step_index integer, "
        "app_data_dir text, raw_summary blob, group_id text)"
    )
    con.execute(
        "CREATE VIRTUAL TABLE conversations_fts USING fts5("
        "conversation_id UNINDEXED, chunk_index UNINDEXED, chunk_first_step UNINDEXED, "
        "chunk_last_step UNINDEXED, last_modified_time UNINDEXED, step_count UNINDEXED, "
        "last_step_created_at UNINDEXED, archived UNINDEXED, "
        "user_step_byte_offsets UNINDEXED, agent_step_byte_offsets UNINDEXED, "
        "title, workspace, project, user_body, agent_body)"
    )
    con.execute(
        "CREATE TABLE conversation_parents ("
        "conversation_id TEXT PRIMARY KEY, parent_id TEXT NOT NULL) WITHOUT ROWID"
    )
    for row in summary_rows:
        cols = list(row.keys())
        con.execute(
            f"INSERT INTO conversation_summaries ({', '.join(cols)}) "
            f"VALUES ({', '.join('?' for _ in cols)})",
            [row[c] for c in cols],
        )
    for row in fts_rows:
        con.execute(
            "INSERT INTO conversations_fts (conversation_id, chunk_index, "
            "chunk_first_step, chunk_last_step, last_modified_time, step_count, "
            "last_step_created_at, archived, user_step_byte_offsets, "
            "agent_step_byte_offsets, title, workspace, project, user_body, agent_body) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            row,
        )
    con.commit()
    con.close()


def _rich_steps_db(path, rows, *, cid=None, trajectory_id=None,
                   workspace=None, last_user_idx=-1):
    con = sqlite3.connect(path)
    con.execute(
        "CREATE TABLE steps (idx integer PRIMARY KEY, step_type integer NOT NULL DEFAULT 0, "
        "status integer NOT NULL DEFAULT 0, has_subtrajectory numeric NOT NULL DEFAULT false, "
        "metadata blob, error_details blob, permissions blob, task_details blob, "
        "render_info blob, step_payload blob, step_format integer NOT NULL DEFAULT 0)"
    )
    con.execute("CREATE TABLE trajectory_meta (trajectory_id text, cascade_id text)")
    con.execute("CREATE TABLE trajectory_metadata_blob (id integer primary key, data blob)")
    con.execute("CREATE TABLE gen_metadata (idx integer, data blob, size integer)")
    con.execute("CREATE TABLE executor_metadata (idx integer, data blob)")
    con.execute("CREATE TABLE parent_references (idx integer, data blob)")
    con.execute("CREATE TABLE battle_mode_infos (idx integer, data blob)")
    for row in rows:
        idx, step_type, payload = row[0], row[1], row[2]
        metadata = row[3] if len(row) > 3 else None
        con.execute(
            "INSERT INTO steps (idx, step_type, status, step_payload, metadata) "
            "VALUES (?, ?, 3, ?, ?)",
            (idx, step_type, payload, metadata),
        )
        con.execute("INSERT INTO gen_metadata (idx, data, size) VALUES (?, ?, ?)",
                    (idx, b"meta", 4))
        con.execute("INSERT INTO executor_metadata (idx, data) VALUES (?, ?)",
                    (idx, b"meta"))
        con.execute("INSERT INTO parent_references (idx, data) VALUES (?, ?)",
                    (idx, b"meta"))
        con.execute("INSERT INTO battle_mode_infos (idx, data) VALUES (?, ?)",
                    (idx, b"meta"))
    if cid:
        con.execute(
            "INSERT INTO trajectory_meta (trajectory_id, cascade_id) VALUES (?, ?)",
            (trajectory_id or f"traj-{cid[:8]}", cid),
        )
    if workspace is not None:
        blob = (
            _pb_string(1, workspace)
            + _pb_string(3, trajectory_id or f"traj-{(cid or '')[:8]}")
            + _pb_string(6, cid or "")
            + _pb_uint(16, last_user_idx)
        )
        con.execute("INSERT INTO trajectory_metadata_blob (id, data) VALUES (1, ?)",
                    (blob,))
    con.commit()
    con.close()


class TestPromptAttachments(unittest.TestCase):
    """End-to-end attachment support for the OpenCode App wire format.

    Covers inline images (with and without a name), pasted text, PDFs,
    binaries, `media:` refs, `file://` refs, path references with quote/page
    metadata, raw `fs/write` uploads, transcript/inbox/export/import/fork
    propagation, restart persistence, the media route, TUI/print execution,
    peer proxying and size limits.
    """

    PNG_BYTES = base64.b64decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
    )

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = tempfile.TemporaryDirectory()
        self.conv_dir = os.path.join(self.tmp.name, "conversations")
        self.ws_dir = os.path.join(self.tmp.name, "workspace")
        os.makedirs(self.conv_dir)
        os.makedirs(self.ws_dir)
        self.summaries = os.path.join(self.tmp.name, "summaries.db")
        self.log = os.path.join(self.tmp.name, "calls.jsonl")
        self.db_mode = os.path.join(self.tmp.name, "write-db")
        Path(self.db_mode).write_text("1", encoding="utf-8")
        self.fake = os.path.join(self.tmp.name, "fake-agy.py")
        self._write_fake()
        self._reset_dbs()
        self.server = None
        self._start_server()

    def tearDown(self):
        self._stop_server()
        self.tmp.cleanup()
        self.state_dir.cleanup()

    # -- harness ----------------------------------------------------------

    def _write_fake(self):
        script = '''#!/usr/bin/env python3
import json, os, sqlite3, sys

CONV_DIR = __CONV_DIR__
LOG = __LOG__
DB_MODE = __DB_MODE__
CID = __CID__

def varint(value):
    out = bytearray()
    while True:
        b = value & 0x7F
        value >>= 7
        if value:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)

def pb(field, text):
    data = text.encode("utf-8")
    return varint((field << 3) | 2) + varint(len(data)) + data

def pb_bytes(field, payload):
    return varint((field << 3) | 2) + varint(len(payload)) + payload

def pb_ts(seconds):
    inner = b"\\x08" + varint(int(seconds))
    return varint((1 << 3) | 2) + varint(len(inner)) + inner

args = sys.argv[1:]
text = ""
conv = None
add_dirs = []
i = 0
while i < len(args):
    if args[i] == "--conversation" and i + 1 < len(args):
        conv = args[i + 1]
        i += 2
    elif args[i] == "--print" and i + 1 < len(args):
        text = args[i + 1]
        i += 2
    elif args[i] == "--add-dir" and i + 1 < len(args):
        add_dirs.append(args[i + 1])
        i += 2
    else:
        i += 1
with open(LOG, "a", encoding="utf-8") as fh:
    fh.write(json.dumps({"argv": args, "print": text, "conversation": conv, "add_dirs": add_dirs}) + "\\n")

if not os.path.exists(DB_MODE):
    print(json.dumps({"event": "result", "result": {"status": "SUCCESS", "response": "Fallback " + text}}), flush=True)
    sys.exit(0)

if conv is None:
    conv = CID
os.makedirs(CONV_DIR, exist_ok=True)
path = os.path.join(CONV_DIR, conv + ".db")
new = not os.path.exists(path)
con = sqlite3.connect(path)
if new:
    con.execute("CREATE TABLE steps (idx integer PRIMARY KEY, step_type integer NOT NULL DEFAULT 0, status integer NOT NULL DEFAULT 0, has_subtrajectory numeric NOT NULL DEFAULT false, metadata blob, error_details blob, permissions blob, task_details blob, render_info blob, step_payload blob, step_format integer NOT NULL DEFAULT 0)")
row = con.execute("SELECT COALESCE(MAX(idx), -1) FROM steps").fetchone()
base = int(row[0] if row and row[0] is not None else -1) + 1
now = 1797000000 + base
reply = "Antwort auf: " + text
con.execute("INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 14, 3, ?, ?)", (base, pb_bytes(19, pb(2, text)), pb_ts(now)))
con.execute("INSERT INTO steps (idx, step_type, status, step_payload, metadata) VALUES (?, 15, 3, ?, ?)", (base + 1, pb_bytes(20, pb(1, reply)), pb_ts(now + 1)))
con.commit()
con.close()
print(json.dumps({"event": "init", "init": {"conversation_id": conv}}), flush=True)
print(json.dumps({"event": "result", "result": {"status": "SUCCESS", "response": reply, "conversation_id": conv}}), flush=True)
'''
        script = (
            script
            .replace("__CONV_DIR__", repr(self.conv_dir))
            .replace("__LOG__", repr(self.log))
            .replace("__DB_MODE__", repr(self.db_mode))
            .replace("__CID__", repr(CID))
        )
        with open(self.fake, "w", encoding="utf-8") as handle:
            handle.write(script)

    def _reset_dbs(self):
        _rich_steps_db(
            os.path.join(self.conv_dir, f"{CID}.db"),
            [
                (0, 14, _pb_string(1, CID) + _pb_string(5, "Start"),
                 _pb_timestamp(1_700_000_000)),
                (1, 15, _pb_string(1, "Bereit"),
                 _pb_timestamp(1_700_000_001)),
            ],
            cid=CID, trajectory_id="traj-attach", workspace=self.ws_dir,
            last_user_idx=0,
        )
        _rich_summaries_db(self.summaries, [
            _summary_row(
                CID, "Attach-Test", "Start", 2,
                "2026-12-13 09:00:00.000000000+00:00",
                json.dumps([f"file://{self.ws_dir}"]), "proj-attach",
                last_user_idx=0,
                raw_summary=_raw_summary_blob(
                    "Start", 2, "Attach-Test", 0,
                    workspace=self.ws_dir, project_id="proj-attach"),
            ),
        ], _base_fts_rows(
            CID, "Attach-Test", self.ws_dir, "proj-attach", 2,
            chunks=[(0, 0, 1, "Start", "Bereit")],
            header_ns=1_600_000_000_000_000_000,
        ))

    def _start_server(self, peers=None):
        if self.server is not None:
            self._stop_server()
        self.server = serve(
            port=0, password="pw", conv_dir=self.conv_dir,
            summaries_db=self.summaries, state_dir=self.state_dir.name,
            agy_command=[sys.executable, self.fake], peers=peers,
            history_db_path="", brain_dirs=[],
        )
        self.port = self.server.server_address[1]
        try:
            self.server.RequestHandlerClass.log_message = lambda *a, **k: None
        except Exception:
            pass
        threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.05}, daemon=True,
        ).start()
        time.sleep(0.05)

    def _stop_server(self):
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
            self.server = None

    def _req(self, path, method="GET", body=None):
        data = None if body is None else json.dumps(body).encode("utf-8")
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", data=data, method=method)
        req.add_header("Authorization", "Basic " + b64encode(b"opencode:pw").decode())
        if data is not None:
            req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw = resp.read()
                return resp.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as err:
            raw = err.read()
            return err.code, (json.loads(raw) if raw else None)

    def _wait(self, sid):
        st, payload = self._req(
            f"/api/experimental/session/{sid}/wait", method="POST", body={})
        self.assertEqual(st, 204, payload)

    def _messages(self, sid, query="order=asc&limit=100"):
        st, payload = self._req(f"/api/session/{sid}/message?{query}")
        self.assertEqual(st, 200, payload)
        return payload["data"]

    def _last_call(self):
        with open(self.log, "r", encoding="utf-8") as handle:
            lines = [line for line in handle if line.strip()]
        self.assertTrue(lines, "fake agy was never called")
        return json.loads(lines[-1])

    @staticmethod
    def _data_uri(data, mime="image/png"):
        return f"data:{mime};base64,{base64.b64encode(data).decode('ascii')}"

    # -- tests ------------------------------------------------------------

    def test_image_only_prompt_is_materialized_and_kept_in_transcript(self):
        msg_id = "msg_attach_img_1"
        st, queued = self._req(
            f"/api/session/ses_{CID}/prompt", method="POST",
            body={
                "id": msg_id, "text": "",
                "files": [{"uri": self._data_uri(self.PNG_BYTES), "name": "photo.png"}],
            },
        )
        self.assertEqual(st, 200, queued)
        payload = queued["data"]["payload"]
        self.assertEqual(payload["text"], "")
        self.assertEqual(len(payload["files"]), 1)
        self.assertEqual(payload["files"][0]["mime"], "image/png")
        self.assertEqual(payload["files"][0]["name"], "photo.png")
        self.assertEqual(payload["files"][0]["bytes"], len(self.PNG_BYTES))
        self.assertEqual(base64.b64decode(payload["files"][0]["data"]), self.PNG_BYTES)

        self._wait(f"ses_{CID}")
        call = self._last_call()
        self.assertIn("Attached image: `", call["print"])
        self.assertIn("photo.png", call["print"])
        self.assertIn("Use your file-reading tool", call["print"])
        path = call["print"].split("Attached image: `", 1)[1].split("`", 1)[0]
        self.assertTrue(os.path.isfile(path), path)
        self.assertEqual(Path(path).read_bytes(), self.PNG_BYTES)
        self.assertTrue(path.startswith(os.path.realpath(self.ws_dir)), path)
        self.assertEqual(call["add_dirs"], [])

        msgs = self._messages(f"ses_{CID}")
        target = next((m for m in msgs if m["id"] == msg_id), None)
        self.assertIsNotNone(target, msgs)
        self.assertEqual(target["text"], "")
        self.assertEqual(len(target["files"]), 1)
        entry = target["files"][0]
        self.assertEqual(entry["mime"], "image/png")
        self.assertEqual(entry["name"], "photo.png")
        self.assertEqual(entry["bytes"], len(self.PNG_BYTES))
        self.assertEqual(base64.b64decode(entry["data"]), self.PNG_BYTES)

        st, single = self._req(f"/api/session/ses_{CID}/message/{msg_id}")
        self.assertEqual(st, 200, single)
        self.assertEqual(single["data"]["text"], "")
        self.assertEqual(base64.b64decode(single["data"]["files"][0]["data"]), self.PNG_BYTES)

    def test_image_without_name_gets_default_name_and_magic_mime(self):
        msg_id = "msg_nameless"
        st, queued = self._req(
            f"/api/session/ses_{CID}/prompt", method="POST",
            body={
                "id": msg_id, "text": "mit bild",
                "files": [{"uri": self._data_uri(self.PNG_BYTES, "application/octet-stream")}],
            },
        )
        self.assertEqual(st, 200, queued)
        self._wait(f"ses_{CID}")
        call = self._last_call()
        self.assertIn("mit bild", call["print"])
        self.assertIn("Attached image: `", call["print"])
        self.assertIn("image.png", call["print"])
        user = next(m for m in self._messages(f"ses_{CID}") if m["id"] == msg_id)
        self.assertEqual(user["text"], "mit bild")
        self.assertEqual(user["files"][0]["name"], "image.png")
        self.assertEqual(user["files"][0]["mime"], "image/png")
        self.assertEqual(base64.b64decode(user["files"][0]["data"]), self.PNG_BYTES)

    def test_pasted_text_pdf_and_binary_attachments_roundtrip(self):
        pasted = b"Notiz aus dem Clipboard\nZeile 2"
        pdf = b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF"
        binary = bytes(range(256))
        files = [
            {"uri": self._data_uri(pasted, "text/plain"), "name": "Pasted Text"},
            {"uri": self._data_uri(pdf, "application/pdf"), "name": "bericht.pdf"},
            {"uri": self._data_uri(binary, "application/octet-stream"), "name": "daten.bin"},
        ]
        msg_id = "msg_multi"
        st, queued = self._req(
            f"/api/session/ses_{CID}/prompt", method="POST",
            body={"id": msg_id, "text": "Siehe Anhang", "files": files},
        )
        self.assertEqual(st, 200, queued)
        self._wait(f"ses_{CID}")
        call = self._last_call()
        self.assertIn("Attached text file: `", call["print"])
        self.assertIn("Attached file: `", call["print"])
        self.assertIn("bericht.pdf", call["print"])
        self.assertIn("daten.bin", call["print"])
        self.assertNotIn("Use your file-reading tool", call["print"])
        user = next(m for m in self._messages(f"ses_{CID}") if m["id"] == msg_id)
        self.assertEqual(user["text"], "Siehe Anhang")
        self.assertEqual([f["name"] for f in user["files"]],
                         ["Pasted Text", "bericht.pdf", "daten.bin"])
        self.assertEqual([f["mime"] for f in user["files"]],
                         ["text/plain", "application/pdf", "application/octet-stream"])
        self.assertEqual(base64.b64decode(user["files"][0]["data"]), pasted)
        self.assertEqual(base64.b64decode(user["files"][1]["data"]), pdf)
        self.assertEqual(base64.b64decode(user["files"][2]["data"]), binary)

    def test_path_reference_metadata_quotes_and_page_roundtrip(self):
        notes = os.path.join(self.ws_dir, "notizen.txt")
        Path(notes).write_text("wichtige notiz", encoding="utf-8")
        attached_line = f"Attached file: `{notes}`"
        text = f"Bitte lies das\n{attached_line}"
        metadata = {
            "displayText": "Bitte lies das",
            "comments": [{"type": "quote", "text": "Zitat aus dem Text",
                          "comment": "mein Kommentar"}],
            "attachments": [{"name": "notizen.txt", "mime": "text/plain", "path": notes}],
            "page": {"url": "https://example.org/seite", "title": "Beispiel"},
        }
        msg_id = "msg_path_ref"
        st, queued = self._req(
            f"/api/session/ses_{CID}/prompt", method="POST",
            body={"id": msg_id, "text": text, "metadata": metadata},
        )
        self.assertEqual(st, 200, queued)
        self.assertEqual(queued["data"]["payload"]["metadata"], metadata)
        self.assertNotIn("files", queued["data"]["payload"])
        self._wait(f"ses_{CID}")
        call = self._last_call()
        self.assertEqual(call["print"].count(notes), 1)
        user = next(m for m in self._messages(f"ses_{CID}") if m["id"] == msg_id)
        self.assertEqual(user["text"], text)
        self.assertEqual(user["metadata"], metadata)
        self.assertNotIn("files", user)

    def test_metadata_only_prompt_is_accepted(self):
        metadata = {
            "displayText": "",
            "comments": [{"type": "quote", "text": "Nur ein Zitat"}],
        }
        msg_id = "msg_quote_only"
        st, queued = self._req(
            f"/api/session/ses_{CID}/prompt", method="POST",
            body={"id": msg_id, "text": "", "metadata": metadata},
        )
        self.assertEqual(st, 200, queued)
        self._wait(f"ses_{CID}")
        user = next(m for m in self._messages(f"ses_{CID}") if m["id"] == msg_id)
        self.assertEqual(user["metadata"], metadata)

    def test_empty_and_invalid_attachment_prompts_are_rejected(self):
        bad_bodies = [
            {"text": ""},
            {"text": 5},
            {"text": "x", "files": "nope"},
            {"text": "", "files": [{"uri": "http://example.com/x.png"}]},
            {"text": "", "files": [{"uri": "data:image/png;base64,@@@@"}]},
            {"text": "", "files": [{"uri": "media:" + "0" * 64}]},
            {"text": "x", "metadata": "nope"},
        ]
        for body in bad_bodies:
            st, err = self._req(
                f"/api/session/ses_{CID}/prompt", method="POST", body=body)
            self.assertEqual(st, 400, (body, err))
        self.assertFalse(os.path.exists(self.log))

    def test_media_hash_reference_and_media_route(self):
        sha = hashlib.sha256(self.PNG_BYTES).hexdigest()
        st, queued = self._req(
            f"/api/session/ses_{CID}/prompt", method="POST",
            body={"id": "msg_media_1", "text": "erst",
                  "files": [{"uri": self._data_uri(self.PNG_BYTES), "name": "a.png"}]},
        )
        self.assertEqual(st, 200, queued)
        self._wait(f"ses_{CID}")
        st, queued2 = self._req(
            f"/api/session/ses_{CID}/prompt", method="POST",
            body={"id": "msg_media_2", "text": "nochmal",
                  "files": [{"uri": f"media:{sha}", "name": "b.png"}]},
        )
        self.assertEqual(st, 200, queued2)
        self._wait(f"ses_{CID}")
        second = next(m for m in self._messages(f"ses_{CID}") if m["id"] == "msg_media_2")
        self.assertEqual(second["files"][0]["name"], "b.png")
        self.assertEqual(base64.b64decode(second["files"][0]["data"]), self.PNG_BYTES)

        auth = "Basic " + b64encode(b"opencode:pw").decode()
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        conn.request("GET", f"/api/experimental/media/{sha}",
                     headers={"Authorization": auth})
        resp = conn.getresponse()
        body = resp.read()
        headers = {k.lower(): v for k, v in resp.getheaders()}
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertEqual(body, self.PNG_BYTES)
        self.assertEqual(headers.get("content-type"), "image/png")
        self.assertEqual(headers.get("etag"), f'"{sha}"')

        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        conn.request("GET", f"/api/experimental/media/{sha}",
                     headers={"Authorization": auth, "If-None-Match": f'"{sha}"'})
        resp = conn.getresponse()
        resp.read()
        conn.close()
        self.assertEqual(resp.status, 304)

        st, _ = self._req(f"/api/experimental/media/{'1' * 64}")
        self.assertEqual(st, 404)
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        conn.request("GET", f"/api/experimental/media/{sha}")
        resp = conn.getresponse()
        resp.read()
        conn.close()
        self.assertEqual(resp.status, 401)

    def test_attachment_persists_across_server_restart(self):
        msg_id = "msg_restart_img"
        st, queued = self._req(
            f"/api/session/ses_{CID}/prompt", method="POST",
            body={"id": msg_id, "text": "",
                  "files": [{"uri": self._data_uri(self.PNG_BYTES), "name": "persist.png"}]},
        )
        self.assertEqual(st, 200, queued)
        self._wait(f"ses_{CID}")
        self._stop_server()
        self._start_server()
        st, single = self._req(f"/api/session/ses_{CID}/message/{msg_id}")
        self.assertEqual(st, 200, single)
        self.assertEqual(base64.b64decode(single["data"]["files"][0]["data"]), self.PNG_BYTES)
        self.assertEqual(single["data"]["files"][0]["name"], "persist.png")
        msgs = self._messages(f"ses_{CID}")
        user = next(m for m in msgs if m["id"] == msg_id)
        self.assertEqual(base64.b64decode(user["files"][0]["data"]), self.PNG_BYTES)

    def test_fallback_transcript_without_db_keeps_attachments(self):
        os.remove(self.db_mode)
        client_sid = "ses_attach_fb_1"
        st, created = self._req(
            "/api/session", method="POST",
            body={"id": client_sid, "location": {"directory": self.ws_dir}},
        )
        self.assertEqual(st, 200, created)
        msg_id = "msg_fb_img"
        st, queued = self._req(
            f"/api/session/{client_sid}/prompt", method="POST",
            body={"id": msg_id, "text": "",
                  "files": [{"uri": self._data_uri(self.PNG_BYTES), "name": "fb.png"}]},
        )
        self.assertEqual(st, 200, queued)
        self._wait(client_sid)
        call = self._last_call()
        self.assertIn("Attached image: `", call["print"])
        self.assertIn("fb.png", call["print"])
        st, page = self._req(f"/api/session/{client_sid}/message?order=asc&limit=50")
        self.assertEqual(st, 200, page)
        user = next(m for m in page["data"] if m["id"] == msg_id)
        self.assertEqual(user["text"], "")
        self.assertEqual(len(user["files"]), 1)
        self.assertEqual(base64.b64decode(user["files"][0]["data"]), self.PNG_BYTES)
        st, single = self._req(f"/api/session/{client_sid}/message/{msg_id}")
        self.assertEqual(st, 200, single)
        self.assertEqual(single["data"]["files"][0]["name"], "fb.png")

    def test_resume_false_inbox_payload_and_steer_keeps_attachment(self):
        msg_id = "msg_queue_attach"
        st, queued = self._req(
            f"/api/session/ses_{CID}/prompt", method="POST",
            body={
                "id": msg_id, "text": "", "delivery": "queue", "resume": False,
                "files": [{"uri": self._data_uri(self.PNG_BYTES), "name": "spaet.png"}],
            },
        )
        self.assertEqual(st, 200, queued)
        self.assertEqual(len(queued["data"]["payload"]["files"]), 1)
        self.assertFalse(os.path.exists(self.log))
        st, inbox = self._req(f"/api/session/ses_{CID}/inbox")
        self.assertEqual(st, 200, inbox)
        item = next(i for i in inbox["data"] if i["id"] == msg_id)
        self.assertEqual(item["payload"]["files"][0]["name"], "spaet.png")
        st, _ = self._req(
            f"/api/session/ses_{CID}/inbox/{msg_id}", method="PATCH",
            body={"delivery": "steer"},
        )
        self.assertEqual(st, 204)
        self._wait(f"ses_{CID}")
        call = self._last_call()
        self.assertIn("spaet.png", call["print"])
        user = next(m for m in self._messages(f"ses_{CID}") if m["id"] == msg_id)
        self.assertEqual(base64.b64decode(user["files"][0]["data"]), self.PNG_BYTES)

    def test_fs_write_raw_upload_and_json_mode(self):
        st, info = self._req("/api/info")
        self.assertEqual(st, 200, info)
        tmp = info["paths"]["tmp"]
        target = os.path.join(tmp, "uploads", "u1", "notiz.txt")
        q_path = quote(target, safe="")
        q_ws = quote(self.ws_dir, safe="")
        auth = "Basic " + b64encode(b"opencode:pw").decode()
        payload = b"\x00\x01raw-upload-bytes\xff"

        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/api/experimental/fs/write"
            f"?location%5Bdirectory%5D={q_ws}&path={q_path}",
            data=payload, method="POST",
        )
        req.add_header("Authorization", auth)
        req.add_header("Content-Type", "application/octet-stream")
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read().decode())
            self.assertEqual(resp.status, 200)
        self.assertEqual(body["data"]["path"], os.path.realpath(target))
        self.assertEqual(Path(target).read_bytes(), payload)

        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/api/experimental/fs/write"
            f"?location%5Bdirectory%5D={q_ws}&path=raw-rel.txt",
            data=b"rel-data", method="POST",
        )
        req.add_header("Authorization", auth)
        req.add_header("Content-Type", "application/octet-stream")
        with urllib.request.urlopen(req, timeout=10) as resp:
            self.assertEqual(resp.status, 200)
        self.assertEqual(Path(self.ws_dir, "raw-rel.txt").read_bytes(), b"rel-data")

        for bad in ("../escape.txt", "/etc/agy-connector-escape.txt"):
            req = urllib.request.Request(
                f"http://127.0.0.1:{self.port}/api/experimental/fs/write"
                f"?location%5Bdirectory%5D={q_ws}&path={quote(bad, safe='')}",
                data=b"no", method="POST",
            )
            req.add_header("Authorization", auth)
            req.add_header("Content-Type", "application/octet-stream")
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(req, timeout=10)
            self.assertEqual(ctx.exception.code, 403)

        st, _ = self._req(
            f"/api/experimental/fs/write?location%5Bdirectory%5D={q_ws}",
            method="POST", body={"path": "new.txt", "content": "ok"},
        )
        self.assertEqual(st, 204)
        self.assertEqual(Path(self.ws_dir, "new.txt").read_text(encoding="utf-8"), "ok")
        st, _ = self._req(
            f"/api/experimental/fs/write?location%5Bdirectory%5D={q_ws}",
            method="POST", body={"path": "../escape.txt", "content": "no"},
        )
        self.assertEqual(st, 403)

    def test_attachment_and_body_size_limits(self):
        import agy_modules.connector.attachments as attachment_module
        import agy_modules.connector.server as server_module
        old_att = attachment_module.MAX_ATTACHMENT_BYTES
        old_body = server_module.MAX_PROMPT_BODY_BYTES
        try:
            attachment_module.MAX_ATTACHMENT_BYTES = 10
            st, err = self._req(
                f"/api/session/ses_{CID}/prompt", method="POST",
                body={"id": "msg_too_big", "text": "",
                      "files": [{"uri": self._data_uri(self.PNG_BYTES), "name": "big.png"}]},
            )
            self.assertEqual(st, 400, err)
        finally:
            attachment_module.MAX_ATTACHMENT_BYTES = old_att
        try:
            server_module.MAX_PROMPT_BODY_BYTES = 64
            st, err = self._req(
                f"/api/session/ses_{CID}/prompt", method="POST",
                body={"id": "msg_body_big", "text": "x" * 200},
            )
            self.assertEqual(st, 413, err)
        finally:
            server_module.MAX_PROMPT_BODY_BYTES = old_body

    def test_fork_keeps_user_attachment_records(self):
        msg_id = "msg_fork_img"
        st, queued = self._req(
            f"/api/session/ses_{CID}/prompt", method="POST",
            body={"id": msg_id, "text": "Bild",
                  "files": [{"uri": self._data_uri(self.PNG_BYTES), "name": "fork.png"}]},
        )
        self.assertEqual(st, 200, queued)
        self._wait(f"ses_{CID}")
        parent_msgs = self._messages(f"ses_{CID}")
        st, forked = self._req(
            f"/api/session/ses_{CID}/fork", method="POST", body={})
        self.assertEqual(st, 200, forked)
        fork_sid = forked["data"]["id"]
        fork_msgs = self._messages(fork_sid)
        user = next(m for m in fork_msgs if m["type"] == "user" and m["text"] == "Bild")
        self.assertEqual(len(user["files"]), 1)
        self.assertEqual(user["files"][0]["name"], "fork.png")
        self.assertEqual(base64.b64decode(user["files"][0]["data"]), self.PNG_BYTES)

        # Partial fork before the assistant reply still keeps the attachment.
        user_pos = next(i for i, m in enumerate(parent_msgs) if m["id"] == msg_id)
        reply = next(m for m in parent_msgs[user_pos + 1:] if m["type"] == "assistant")
        st, forked_part = self._req(
            f"/api/session/ses_{CID}/fork", method="POST",
            body={"before": reply["id"]},
        )
        self.assertEqual(st, 200, forked_part)
        part_msgs = self._messages(forked_part["data"]["id"])
        part_user = next(m for m in part_msgs if m["type"] == "user" and m["text"] == "Bild")
        self.assertEqual(base64.b64decode(part_user["files"][0]["data"]), self.PNG_BYTES)

    def test_export_import_preserves_attachment_payloads(self):
        msg_id = "msg_export_img"
        st, queued = self._req(
            f"/api/session/ses_{CID}/prompt", method="POST",
            body={"id": msg_id, "text": "Export Bild",
                  "files": [{"uri": self._data_uri(self.PNG_BYTES), "name": "export.png"}]},
        )
        self.assertEqual(st, 200, queued)
        self._wait(f"ses_{CID}")
        st, exported = self._req(f"/api/experimental/session/ses_{CID}/export")
        self.assertEqual(st, 200, exported)
        exported_user = next(
            m for m in exported["data"]["messages"]
            if m["type"] == "user" and m["id"] == msg_id
        )
        self.assertEqual(base64.b64decode(exported_user["files"][0]["data"]), self.PNG_BYTES)
        st, imported = self._req(
            "/api/experimental/session/import", method="POST",
            body=exported["data"],
        )
        self.assertEqual(st, 200, imported)
        imp_sid = imported["data"]["id"]
        st, page = self._req(f"/api/session/{imp_sid}/message?order=asc&limit=50")
        self.assertEqual(st, 200, page)
        imp_user = next(m for m in page["data"] if m["type"] == "user" and m["id"] == msg_id)
        self.assertEqual(imp_user["text"], "Export Bild")
        self.assertEqual(imp_user["files"][0]["name"], "export.png")
        self.assertEqual(base64.b64decode(imp_user["files"][0]["data"]), self.PNG_BYTES)

    def test_tui_bridge_receives_effective_prompt_with_attachment(self):
        from unittest import mock
        state = self.server.connector_state
        old_interval = state._tui_poll_interval
        old_settle = state._tui_settle_seconds
        state._tui_poll_interval = 0.05
        state._tui_settle_seconds = 0.2
        captured = {}
        db_path = os.path.join(self.conv_dir, f"{CID}.db")

        def fake_send(conversation, text, directory=None):
            captured["text"] = text
            con = sqlite3.connect(db_path)
            base = con.execute("SELECT COALESCE(MAX(idx), -1) FROM steps").fetchone()[0] + 1
            now = 1797000000 + base
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) "
                "VALUES (?, 14, 3, ?, ?)",
                (base, _pb_bytes(19, _pb_string(2, text)), _pb_timestamp(now)),
            )
            con.execute(
                "INSERT INTO steps (idx, step_type, status, step_payload, metadata) "
                "VALUES (?, 15, 3, ?, ?)",
                (base + 1, _pb_bytes(20, _pb_string(1, "TUI Antwort")),
                 _pb_timestamp(now + 1)),
            )
            con.commit()
            con.close()
            return True, ""

        msg_id = "msg_tui_img"
        try:
            with mock.patch.object(tui_bridge, "has_live_tui", return_value=True), \
                 mock.patch.object(tui_bridge, "send_tui_prompt", side_effect=fake_send), \
                 mock.patch.object(tui_bridge, "ping_tui", return_value={"pty_busy": False}):
                st, queued = self._req(
                    f"/api/session/ses_{CID}/prompt", method="POST",
                    body={
                        "id": msg_id, "text": "TUI Bild",
                        "files": [{"uri": self._data_uri(self.PNG_BYTES), "name": "tui.png"}],
                    },
                )
                self.assertEqual(st, 200, queued)
                self._wait(f"ses_{CID}")
        finally:
            state._tui_poll_interval = old_interval
            state._tui_settle_seconds = old_settle
        self.assertIn("Attached image: `", captured["text"])
        self.assertIn("tui.png", captured["text"])
        user = next(m for m in self._messages(f"ses_{CID}") if m["id"] == msg_id)
        self.assertEqual(base64.b64decode(user["files"][0]["data"]), self.PNG_BYTES)

    def test_peer_proxy_forwards_attachment_prompt(self):
        captured = {}

        class FakePeer:
            name = "tablet"
            url = "http://tablet:47800"
            timeout = 2.5

            def owns(self, sid):
                return sid.startswith("ses_tablet~")

            def qualify(self, sid):
                return sid.replace("ses_", "ses_tablet~", 1)

            def unqualify(self, sid):
                return "ses_" + sid.split("~", 1)[1]

            def forward(self, method, local_path, query_string="", body=None,
                        content_type=None, timeout=None):
                captured.update({
                    "method": method, "path": local_path, "query": query_string,
                    "body": body, "content_type": content_type, "timeout": timeout,
                })
                return 200, json.dumps({"data": {"id": "ses_data"}}).encode(), "application/json"

        self._stop_server()
        self._start_server(peers=[FakePeer()])
        body = {
            "id": "msg_peer_img", "text": "Ueber Peer",
            "files": [{"uri": self._data_uri(self.PNG_BYTES), "name": "peer.png"}],
        }
        st, payload = self._req(
            f"/api/session/ses_tablet~{CID}/prompt", method="POST", body=body)
        self.assertEqual(st, 200, payload)
        self.assertEqual(captured["method"], "POST")
        self.assertEqual(captured["path"], f"/api/session/ses_{CID}/prompt")
        self.assertEqual(captured["content_type"], "application/json")
        self.assertGreaterEqual(captured["timeout"], 60.0)
        forwarded = json.loads(captured["body"].decode("utf-8"))
        self.assertEqual(forwarded["files"][0]["name"], "peer.png")
        self.assertTrue(forwarded["files"][0]["uri"].startswith("data:image/png;base64,"))

    def test_materialization_outside_workspace_uses_add_dir(self):
        from agy_modules.connector.attachments import AttachmentStore
        store = AttachmentStore(Path(self.state_dir.name) / "direct-store")
        prepared = store.prepare_prompt(
            {"text": "Direkt",
             "files": [{"uri": self._data_uri(self.PNG_BYTES), "name": "outside.png"}]},
            msg_id="msg_direct", conversation=CID, workspace_dir=None,
        )
        self.assertFalse(prepared.materialized_in_workspace)
        self.assertTrue(prepared.materialized_dir and os.path.isdir(prepared.materialized_dir))
        self.assertTrue(os.path.isfile(os.path.join(prepared.materialized_dir, "outside.png")))
        self.assertTrue(prepared.model_text.startswith("Direkt\nAttached image: `"))
        self.assertEqual(store.add_dirs_for_record("msg_direct"), [prepared.materialized_dir])
        tricky = store.prepare_prompt(
            {"text": "Pfad", "files": [{"uri": self._data_uri(self.PNG_BYTES),
                                        "name": "../../evil.png"}]},
            msg_id="msg_tricky", conversation=CID, workspace_dir=None,
        )
        self.assertTrue(os.path.isfile(os.path.join(tricky.materialized_dir, "evil.png")))
        self.assertEqual(os.path.dirname(tricky.materialized_dir), os.path.realpath(
            str(store.materialized_root)))


class TestEmptyConversationVisibility(unittest.TestCase):
    """Empty Antigravity conversations must not show up as ``agy · Session ...``.

    Real failure: leftover empty conversation DBs (``step_count=0``, zero rows
    in ``steps``, blank title/preview) were listed by the connector as many
    untitled ``<project> · Session <8hex>`` sessions although Antigravity's own
    TUI hides them (``step_count>0``). The connector must hide them while
    keeping real conversations and freshly created local App sessions visible.
    """

    REAL = "f0000001-1111-4000-8000-000000000001"
    EMPTY_DB = "f0000002-2222-4000-8000-000000000002"
    EMPTY_NO_DB = "f0000003-3333-4000-8000-000000000003"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = tempfile.TemporaryDirectory()
        self.conv_dir = os.path.join(self.tmp.name, "conversations")
        self.ws_real = os.path.join(self.tmp.name, "workspace-real")
        self.ws_empty = os.path.join(self.tmp.name, "agy")
        os.makedirs(self.conv_dir)
        os.makedirs(self.ws_real)
        os.makedirs(self.ws_empty)
        self.summaries = os.path.join(self.tmp.name, "conversation_summaries.db")
        self.server = None
        self.port = 0

    def tearDown(self):
        self._stop()
        self.tmp.cleanup()
        self.state_dir.cleanup()

    def _start(self, agy_command=None):
        self._stop()
        self.server = serve(
            port=0, password="pw", conv_dir=self.conv_dir,
            summaries_db=self.summaries, state_dir=self.state_dir.name,
            agy_command=agy_command or ["true"],
            history_db_path="", brain_dirs=[],
        )
        self.port = self.server.server_address[1]
        threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.05}, daemon=True,
        ).start()
        time.sleep(0.08)

    def _stop(self):
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
            self.server = None

    def _req(self, path, method="GET", body=None):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", data=data, method=method,
        )
        req.add_header("Authorization", "Basic " + b64encode(b"opencode:pw").decode())
        if data is not None:
            req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw = resp.read()
                return resp.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as err:
            raw = err.read()
            return err.code, (json.loads(raw) if raw else None)

    def test_list_search_stats_projects_and_get_hide_empty_conversations(self):
        _rich_steps_db(os.path.join(self.conv_dir, f"{self.REAL}.db"), [
            (0, 14, _pb_string(1, self.REAL) + _pb_string(5, "Echte Frage")),
            (1, 15, _pb_string(1, "Echte Antwort")),
        ], cid=self.REAL, workspace=self.ws_real, last_user_idx=0)
        # Exactly what the failed/probe `agy` runs left behind: a DB with 0 steps.
        _rich_steps_db(os.path.join(self.conv_dir, f"{self.EMPTY_DB}.db"), [],
                       cid=self.EMPTY_DB, workspace=self.ws_empty, last_user_idx=0)
        real_ws = json.dumps([f"file://{self.ws_real}"])
        empty_ws = json.dumps([f"file://{self.ws_empty}"])
        _rich_summaries_db(
            self.summaries,
            [
                _summary_row(self.REAL, "Echte Unterhaltung", "Echte Frage", 2,
                             "2026-12-13 09:00:00+00:00", real_ws, "p-real"),
                _summary_row(self.EMPTY_DB, "", "", 0,
                             "2026-12-17 20:35:45+00:00", empty_ws, "p-empty"),
                _summary_row(self.EMPTY_NO_DB, "", "", 0,
                             "2026-12-17 20:35:46+00:00", empty_ws, "p-empty"),
            ],
            _base_fts_rows(self.EMPTY_DB, "", self.ws_empty, "agyprobe", 0,
                           header_ns=1_797_206_400_000_000_000)
            + _base_fts_rows(
                self.REAL, "Echte Unterhaltung", self.ws_real, "workspace-real", 2,
                chunks=[(0, 0, 1, "Echte Frage", "Echte Antwort")],
                header_ns=1_797_206_300_000_000_000,
            ),
        )
        self._start()
        try:
            st, listing = self._req("/api/session?limit=50")
            self.assertEqual(st, 200, listing)
            ids = [item["id"] for item in listing["data"]]
            self.assertEqual(ids, [f"ses_{self.REAL}"],
                             f"empty conversations leaked into session list: {listing['data']}")
            self.assertNotIn("· Session", listing["data"][0]["title"])

            # FTS for the empty conversation (project/workspace match) must be filtered too.
            st, searched = self._req("/api/session?search=agyprobe&limit=50")
            self.assertEqual(st, 200, searched)
            self.assertEqual(searched["data"], [],
                             f"empty conversation matched search: {searched['data']}")

            st, stats = self._req("/api/experimental/session/stats")
            self.assertEqual(st, 200, stats)
            self.assertEqual(stats["data"]["sessions"], 1, stats)

            st, projects = self._req("/api/project")
            self.assertEqual(st, 200, projects)
            canonical_dirs = {os.path.abspath(p.get("canonical") or "") for p in projects}
            self.assertIn(os.path.abspath(self.ws_real), canonical_dirs)
            self.assertNotIn(os.path.abspath(self.ws_empty), canonical_dirs,
                             f"project created only by empty conversation: {projects}")

            st, got = self._req(f"/api/session/ses_{self.EMPTY_DB}")
            self.assertEqual(st, 404, got)
        finally:
            self._stop()

    def test_new_app_session_and_summary_lag_stay_visible_while_empty_is_hidden(self):
        lag = "f0000004-4444-4000-8000-000000000004"
        empty = "f0000005-5555-4000-8000-000000000005"
        _steps_db(os.path.join(self.conv_dir, f"{lag}.db"), [
            (0, 14, _pb_string(1, lag) + _pb_string(5, "Späte Frage")),
            (1, 15, _pb_string(1, "Späte Antwort")),
        ])
        _steps_db(os.path.join(self.conv_dir, f"{empty}.db"), [])
        _summaries_db(self.summaries, [
            # Summary index lagged behind the conversation DB (step_count still 0).
            (lag, "", "", 0, "2026-12-18 09:00:00+00:00",
             json.dumps([f"file://{self.ws_real}"]), "p-lag"),
            (empty, "", "", 0, "2026-12-18 09:01:00+00:00",
             json.dumps([f"file://{self.ws_empty}"]), "p-empty"),
        ])
        self._start()
        try:
            st, created = self._req("/api/session", method="POST", body={
                "title": "Neue App-Session",
                "location": {"directory": self.ws_real},
            })
            self.assertEqual(st, 200, created)
            sid = created["data"]["id"]

            # resume:false queues a prompt without starting agy; the fresh local
            # App session must still be visible before any Antigravity turn exists.
            st, queued = self._req(
                f"/api/session/{sid}/prompt", method="POST",
                body={"id": "msg_pending", "text": "Warten",
                      "delivery": "queue", "resume": False},
            )
            self.assertEqual(st, 200, queued)

            st, listing = self._req("/api/session?limit=50")
            self.assertEqual(st, 200, listing)
            ids = {item["id"] for item in listing["data"]}
            self.assertIn(sid, ids,
                          f"new local App session hidden before first turn: {listing['data']}")
            self.assertIn(f"ses_{lag}", ids,
                          f"conversation with DB steps but lagging summary hidden: {listing['data']}")
            self.assertNotIn(f"ses_{empty}", ids,
                             f"empty conversation leaked into listing: {listing['data']}")
            by_id = {item["id"]: item for item in listing["data"]}
            self.assertEqual(by_id[sid]["title"], "Neue App-Session")
            self.assertNotIn("· Session", by_id[sid]["title"])
        finally:
            self._stop()

    def test_empty_conversation_title_never_uses_project_session_fallback(self):
        empty = "f0000006-6666-4000-8000-000000000006"
        low = "f0000007-7777-4000-8000-000000000007"
        _steps_db(os.path.join(self.conv_dir, f"{empty}.db"), [])
        _steps_db(os.path.join(self.conv_dir, f"{low}.db"), [
            (0, 14, _pb_string(1, low) + _pb_string(5, "Antworte nur mit: OK")),
        ])
        ws = json.dumps([f"file://{self.ws_empty}"])
        _summaries_db(self.summaries, [
            (empty, "", "", 0, "2026-12-17 20:35:45+00:00", ws, "p-empty"),
            (low, "", "Antworte nur mit: OK", 1, "2026-12-17 20:35:46+00:00", ws, "p-low"),
        ])
        source = AntigravitySource(
            self.conv_dir, self.summaries, history_db_path="", brain_dirs=[],
        )
        meta = source.meta(empty)
        self.assertIsNotNone(meta)
        title = meta.display_title
        self.assertNotIn("· Session", title,
                         f"empty conversation got invented project·Session title: {title!r}")
        self.assertTrue(title.startswith("Konversation "), title)

        listed = source.list_conversations(limit=10)
        self.assertEqual([m.conversation_id for m in listed], [low],
                         f"empty conversation listed: {[m.conversation_id for m in listed]}")
        low_meta = source.meta(low)
        self.assertIn("agy", low_meta.display_title,
                      f"non-empty low-signal conversation lost project context: "
                      f"{low_meta.display_title!r}")
        self.assertEqual(source.count(), 1)

    def test_failed_prompt_orphan_empty_conversation_stays_hidden_and_untitled(self):
        orphan = "f0000008-8888-4000-8000-000000000008"
        log = os.path.join(self.tmp.name, "calls.jsonl")
        _summaries_db(self.summaries, [])
        fake = os.path.join(self.tmp.name, "fake-agy.py")
        script = """#!/usr/bin/env python3
import json, os, sqlite3, sys
args = sys.argv[1:]
text = args[args.index('--print') + 1]
conv = args[args.index('--conversation') + 1] if '--conversation' in args else None
open(%(log)r, 'a').write(json.dumps({'argv': args, 'conversation': conv}) + chr(10))
cid = conv or %(orphan)r
if conv is None:
    path = os.path.join(%(conv_dir)r, cid + '.db')
    con = sqlite3.connect(path)
    con.execute('CREATE TABLE steps (idx integer PRIMARY KEY, step_type integer NOT NULL DEFAULT 0, status integer NOT NULL DEFAULT 0, has_subtrajectory numeric NOT NULL DEFAULT false, metadata blob, error_details blob, permissions blob, task_details blob, render_info blob, step_payload blob, step_format integer NOT NULL DEFAULT 0)')
    con.commit()
    con.close()
    s = sqlite3.connect(%(summaries)r)
    s.execute('INSERT INTO conversation_summaries (conversation_id, title, preview, step_count, last_modified_time, workspace_uris, project_id) VALUES (?,?,?,?,?,?,?)',
              (cid, '', '', 0, '2026-12-18 10:00:00+00:00', json.dumps(['file://' + %(ws_empty)r]), 'p-empty'))
    s.commit()
    s.close()
print(json.dumps({'event': 'init', 'init': {'conversation_id': cid}}), flush=True)
print(json.dumps({'event': 'result', 'result': {'status': 'ERROR', 'error': 'quota wall', 'conversation_id': cid}}), flush=True)
""" % {"log": log, "orphan": orphan, "conv_dir": self.conv_dir,
       "summaries": self.summaries, "ws_empty": self.ws_empty}
        with open(fake, "w", encoding="utf-8") as fh:
            fh.write(script)
        os.chmod(fake, 0o755)
        self._start(agy_command=[sys.executable, fake])
        try:
            st, created = self._req("/api/session", method="POST", body={
                "location": {"directory": self.ws_real},
            })
            self.assertEqual(st, 200, created)
            sid = created["data"]["id"]
            st, _ = self._req(
                f"/api/session/{sid}/prompt", method="POST",
                body={"id": "msg_fail", "text": "Bitte antworten"},
            )
            self.assertEqual(st, 200)
            st, _ = self._req(f"/api/experimental/session/{sid}/wait", method="POST", body={})
            self.assertEqual(st, 204)

            st, listing = self._req("/api/session?limit=50")
            self.assertEqual(st, 200, listing)
            ids = [item["id"] for item in listing["data"]]
            self.assertEqual(ids, [sid],
                             f"orphan empty conversation surfaced as separate session: "
                             f"{listing['data']}")
            self.assertNotIn("· Session", listing["data"][0]["title"],
                             f"empty bound conversation got project·Session title: "
                             f"{listing['data'][0]}")
            self.assertEqual(listing["data"][0]["title"], "Neue Antigravity-Session")
        finally:
            self._stop()

    def test_service_only_prompts_do_not_surface_orphan_empty_conversations(self):
        created_cid = "f0000009-9999-4000-8000-000000000009"
        log = os.path.join(self.tmp.name, "calls.jsonl")
        _summaries_db(self.summaries, [])
        fake = os.path.join(self.tmp.name, "fake-agy-ok.py")
        script = """#!/usr/bin/env python3
import json, os, sqlite3, sys
args = sys.argv[1:]
prompt = args[args.index('--print') + 1]
conv = args[args.index('--conversation') + 1] if '--conversation' in args else None
open(%(log)r, 'a').write(json.dumps({'argv': args, 'conversation': conv}) + chr(10))
cid = conv or %(created)r
path = os.path.join(%(conv_dir)r, cid + '.db')
new = not os.path.exists(path)
con = sqlite3.connect(path)
if new:
    con.execute('CREATE TABLE steps (idx integer PRIMARY KEY, step_type integer NOT NULL DEFAULT 0, status integer NOT NULL DEFAULT 0, has_subtrajectory numeric NOT NULL DEFAULT false, metadata blob, error_details blob, permissions blob, task_details blob, render_info blob, step_payload blob, step_format integer NOT NULL DEFAULT 0)')
def varint(v):
    out = bytearray()
    while True:
        b = v & 0x7f
        v >>= 7
        if v:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)
def pb(field, text):
    data = text.encode('utf-8')
    return varint((field << 3) | 2) + varint(len(data)) + data
row = con.execute('SELECT COALESCE(MAX(idx), -1) FROM steps').fetchone()
base = int(row[0] if row and row[0] is not None else -1) + 1
con.execute('INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 14, 3, ?)',
            (base, pb(1, cid) + pb(5, prompt)))
con.execute('INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, 15, 3, ?)',
            (base + 1, pb(1, 'Antwort: ' + prompt)))
con.commit()
con.close()
print(json.dumps({'event': 'init', 'init': {'conversation_id': cid}}), flush=True)
print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'response': 'Antwort: ' + prompt, 'conversation_id': cid}}), flush=True)
""" % {"log": log, "created": created_cid, "conv_dir": self.conv_dir}
        with open(fake, "w", encoding="utf-8") as fh:
            fh.write(script)
        os.chmod(fake, 0o755)
        self._start(agy_command=[sys.executable, fake])
        try:
            st, created = self._req("/api/session", method="POST", body={
                "location": {"directory": self.ws_real},
            })
            self.assertEqual(st, 200, created)
            sid = created["data"]["id"]
            for msg_id, text in (("msg_one", "Erste App-Frage"),
                                 ("msg_two", "Zweite App-Frage")):
                st, _ = self._req(
                    f"/api/session/{sid}/prompt", method="POST",
                    body={"id": msg_id, "text": text},
                )
                self.assertEqual(st, 200)
                st, _ = self._req(
                    f"/api/experimental/session/{sid}/wait", method="POST", body={},
                )
                self.assertEqual(st, 204)

            with open(log, encoding="utf-8") as fh:
                calls = [json.loads(line) for line in fh if line.strip()]
            self.assertEqual(len(calls), 2, calls)
            self.assertIsNone(calls[0]["conversation"])
            self.assertEqual(calls[1]["conversation"], created_cid)

            db_files = [n for n in os.listdir(self.conv_dir) if n.endswith(".db")]
            self.assertEqual(db_files, [f"{created_cid}.db"],
                             f"prompts created extra conversation DBs: {db_files}")

            st, listing = self._req("/api/session?limit=50")
            self.assertEqual(st, 200, listing)
            self.assertEqual([item["id"] for item in listing["data"]], [sid],
                             f"service-only prompts surfaced extra sessions: {listing['data']}")
            self.assertNotIn("· Session", listing["data"][0]["title"])
            self.assertEqual(listing["data"][0]["title"], "Erste App-Frage")
        finally:
            self._stop()


class HeadlessPrintFlagsTests(unittest.TestCase):
    """Verify headless flags (`--dangerously-skip-permissions`, no `--server`, stream-json)."""

    def test_stream_json_mode_detection_and_opt_out(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("AGY_CONNECTOR_STREAM_JSON", None)
            self.assertTrue(server._should_use_stream_json(["agy"]))
            self.assertTrue(server._should_use_stream_json(["agy-full"]))
            self.assertFalse(server._should_use_stream_json([sys.executable, "/tmp/fake-agy"]))
            self.assertFalse(server._should_use_stream_json(["/tmp/fake-agy"]))
        with mock.patch.dict(os.environ, {"AGY_CONNECTOR_STREAM_JSON": "0"}):
            self.assertFalse(server._should_use_stream_json(["agy"]))
        with mock.patch.dict(os.environ, {"AGY_CONNECTOR_STREAM_JSON": "1"}):
            self.assertTrue(server._should_use_stream_json([sys.executable, "/tmp/fake-agy"]))

    def test_stream_json_command_never_passes_server_flag(self):
        tmp = tempfile.mkdtemp()
        try:
            srv = serve(
                host="127.0.0.1", port=0, password="pw",
                conv_dir=os.path.join(tmp, "conv"), summaries_db=os.path.join(tmp, "sum.db"),
                state_dir=os.path.join(tmp, "state"), agy_command=["agy"],
                history_db_path="", brain_dirs=[],
            )
            try:
                handler = server.ConnectorHandler.__new__(server.ConnectorHandler)
                handler.state = srv.connector_state
                cmd = handler._build_headless_stream_json_command(
                    exec_flags=["--model", "gemini-3.8-flash"],
                    continue_existing=True,
                    conversation=CID,
                    add_dirs=("/tmp",),
                )
                self.assertIn("--dangerously-skip-permissions", cmd)
                self.assertNotIn("--server", cmd)
                self.assertIn("--input-format", cmd)
                self.assertEqual(cmd[cmd.index("--input-format") + 1], "stream-json")
                self.assertIn("--output-format", cmd)
                self.assertEqual(cmd[cmd.index("--output-format") + 1], "stream-json")
                self.assertIn("--conversation", cmd)
                self.assertIn(CID, cmd)
                self.assertIn("--add-dir", cmd)
                self.assertIn("/tmp", cmd)
                self.assertNotIn("--print", cmd)
            finally:
                srv.server_close()
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_persistent_stream_json_multiturn_reuses_one_process(self):
        tmp = tempfile.mkdtemp()
        try:
            log = os.path.join(tmp, "argv.jsonl")
            fake = os.path.join(tmp, "agy")
            with open(fake, "w", encoding="utf-8") as fh:
                fh.write(
                    "#!/usr/bin/env python3\n"
                    "import json, os, sys\n"
                    f"with open({log!r}, 'a', encoding='utf-8') as out:\n"
                    "    out.write(json.dumps({'argv': sys.argv[1:], 'pid': os.getpid()}) + '\\n')\n"
                    "print(json.dumps({'event': 'init', 'conversation_id': '11111111-2222-3333-4444-555555555555'}), flush=True)\n"
                    "for line in sys.stdin:\n"
                    "    line = line.strip()\n"
                    "    if not line:\n"
                    "        continue\n"
                    "    msg = json.loads(line)\n"
                    "    assert msg.get('event') == 'user', msg\n"
                    "    content = msg.get('message', {}).get('content', '')\n"
                    "    assert isinstance(content, str) and content, msg\n"
                    "    print(json.dumps({'event': 'step_update', 'step_update': {"
                    "        'step_type': 'agent_response', 'text_delta': 'OK:' + content}}), flush=True)\n"
                    "    print(json.dumps({'event': 'result', 'result': {"
                    "        'status': 'SUCCESS', 'response': 'OK:' + content, "
                    "        'conversation_id': '11111111-2222-3333-4444-555555555555'}}), flush=True)\n"
                )
            os.chmod(fake, 0o755)
            conv_dir = os.path.join(tmp, "conversations")
            brain_dir = os.path.join(tmp, "brain")
            state_dir = os.path.join(tmp, "state")
            ws_dir = os.path.join(tmp, "ws")
            os.makedirs(conv_dir, exist_ok=True)
            os.makedirs(brain_dir, exist_ok=True)
            os.makedirs(ws_dir, exist_ok=True)
            srv = serve(
                host="127.0.0.1", port=0, password="pw",
                conv_dir=conv_dir, summaries_db=os.path.join(tmp, "summaries.db"),
                state_dir=state_dir, agy_command=[sys.executable, fake],
                history_db_path="", brain_dirs=[],
            )
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            try:
                port = srv.server_address[1]
                import urllib.request
                def req(path, body):
                    r = urllib.request.Request(
                        f"http://127.0.0.1:{port}{path}",
                        data=json.dumps(body).encode("utf-8"),
                        method="POST",
                        headers={
                            "Authorization": "Basic " + base64.b64encode(b"opencode:pw").decode(),
                            "Content-Type": "application/json",
                        },
                    )
                    with urllib.request.urlopen(r, timeout=10) as resp:
                        raw = resp.read()
                        return json.loads(raw) if raw else None

                with mock.patch.dict(os.environ, {"AGY_CONNECTOR_STREAM_JSON": "1"}):
                    created = req("/api/session", {"location": {"directory": ws_dir}})
                    sid = created["data"]["id"]
                    req(f"/api/session/{sid}/prompt", {"text": "eins"})
                    req(f"/api/experimental/session/{sid}/wait", {})
                    req(f"/api/session/{sid}/prompt", {"text": "zwei"})
                    req(f"/api/experimental/session/{sid}/wait", {})

                with open(log, encoding="utf-8") as fh:
                    invocations = [json.loads(line) for line in fh if line.strip()]
                self.assertEqual(len(invocations), 1, invocations)
                self.assertEqual(invocations[0]["argv"].count("--input-format"), 1)
                self.assertNotIn("--server", invocations[0]["argv"])
                self.assertIn("--dangerously-skip-permissions", invocations[0]["argv"])
                self.assertNotIn("--print", invocations[0]["argv"])
            finally:
                srv.shutdown()
                srv.server_close()
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_print_passes_dangerously_skip_permissions_and_respects_opt_out(self):
        tmp = tempfile.mkdtemp()
        try:
            log = os.path.join(tmp, "argv.jsonl")
            fake = os.path.join(tmp, "agy")
            with open(fake, "w", encoding="utf-8") as fh:
                fh.write(
                    "#!/usr/bin/env python3\n"
                    "import json, sys\n"
                    f"with open({log!r}, 'a', encoding='utf-8') as out:\n"
                    "    out.write(json.dumps(sys.argv[1:]) + '\\n')\n"
                    "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'response': 'ok'}}))\n"
                )
            os.chmod(fake, 0o755)
            conv_dir = os.path.join(tmp, "conversations")
            brain_dir = os.path.join(tmp, "brain")
            state_dir = os.path.join(tmp, "state")
            ws_dir = os.path.join(tmp, "ws")
            os.makedirs(conv_dir, exist_ok=True)
            os.makedirs(brain_dir, exist_ok=True)
            os.makedirs(ws_dir, exist_ok=True)
            summaries_db = os.path.join(tmp, "summaries.db")
            srv = serve(
                host="127.0.0.1", port=0, password="pw",
                conv_dir=conv_dir, summaries_db=summaries_db,
                state_dir=state_dir, agy_command=[sys.executable, fake],
                history_db_path="", brain_dirs=[],
            )
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            try:
                port = srv.server_address[1]
                import urllib.request
                def req(path, body):
                    r = urllib.request.Request(
                        f"http://127.0.0.1:{port}{path}",
                        data=json.dumps(body).encode("utf-8"),
                        method="POST",
                        headers={
                            "Authorization": "Basic " + base64.b64encode(b"opencode:pw").decode(),
                            "Content-Type": "application/json",
                        },
                    )
                    with urllib.request.urlopen(r, timeout=10) as resp:
                        raw = resp.read()
                        return json.loads(raw) if raw else None

                created = req("/api/session", {"location": {"directory": ws_dir}})
                sid = created["data"]["id"]
                req(f"/api/session/{sid}/prompt", {"text": "first"})
                req(f"/api/experimental/session/{sid}/wait", {})
                with mock.patch.dict(os.environ, {"AGY_CONNECTOR_SKIP_PERMISSIONS": "0"}):
                    req(f"/api/session/{sid}/prompt", {"text": "second"})
                    req(f"/api/experimental/session/{sid}/wait", {})

                with open(log, encoding="utf-8") as fh:
                    invocations = [json.loads(line) for line in fh if line.strip()]
                self.assertEqual(len(invocations), 2)
                self.assertIn("--dangerously-skip-permissions", invocations[0])
                self.assertNotIn("--dangerously-skip-permissions", invocations[1])
                for inv in invocations:
                    self.assertNotIn("--server", inv)
            finally:
                srv.shutdown()
                srv.server_close()
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_connector_http_server_adopts_inherited_socket(self):
        import socket as _socket
        sock = _socket.socket(_socket.AF_INET, _socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        sock.listen(5)
        port = sock.getsockname()[1]
        handler = type("DummyHandler", (BaseHTTPRequestHandler,), {
            "do_GET": lambda self: (self.send_response(200), self.end_headers(), self.wfile.write(b"ok")),
            "log_message": lambda *a, **kw: None,
        })
        srv = server._ConnectorHTTPServer(("127.0.0.1", port), handler, inherited_socket=sock)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                self.assertEqual(resp.read(), b"ok")
        finally:
            srv.shutdown()
            srv.server_close()


class TestMediaStreamingAndScratchLinks(unittest.TestCase):
    """Video playback in the App: Range streaming, video MIME and scratch links.

    The App resolves `file://` links written by the agent (typically inside
    Antigravity's per-brain scratch directory) to a basename request against
    the session workspace. These tests pin the streaming contract (Range/206,
    416, 304, HEAD, >8 MiB offsets) and the allow-listed scratch fallback.
    """

    AUTH = {"Authorization": "Basic " + b64encode(b"opencode:pw").decode()}
    MP4_HEADER = b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom"
    VIDEO_BYTES = MP4_HEADER + bytes(range(256)) * 40

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = tempfile.TemporaryDirectory()
        self.conv_dir = os.path.join(self.tmp.name, "conversations")
        self.ws_dir = os.path.join(self.tmp.name, "workspace")
        self.scratch_dir = os.path.join(self.tmp.name, "scratch")
        os.makedirs(self.conv_dir)
        os.makedirs(self.ws_dir)
        os.makedirs(self.scratch_dir)
        self.summaries = os.path.join(self.tmp.name, "summaries.db")
        _rich_steps_db(
            os.path.join(self.conv_dir, f"{CID}.db"),
            [
                (0, 14, _pb_string(1, CID) + _pb_string(5, "Start"),
                 _pb_timestamp(1_700_000_000)),
                (1, 15, _pb_string(1, "Bereit"),
                 _pb_timestamp(1_700_000_001)),
            ],
            cid=CID, trajectory_id="traj-stream", workspace=self.ws_dir,
            last_user_idx=0,
        )
        _rich_summaries_db(self.summaries, [
            _summary_row(
                CID, "Stream-Test", "Start", 2,
                "2026-12-13 09:00:00.000000000+00:00",
                json.dumps([f"file://{self.ws_dir}"]), "proj-stream",
                last_user_idx=0,
                raw_summary=_raw_summary_blob(
                    "Start", 2, "Stream-Test", 0,
                    workspace=self.ws_dir, project_id="proj-stream"),
            ),
        ], _base_fts_rows(
            CID, "Stream-Test", self.ws_dir, "proj-stream", 2,
            chunks=[(0, 0, 1, "Start", "Bereit")],
            header_ns=1_600_000_000_000_000_000,
        ))
        self.env_patch = mock.patch.dict(
            os.environ, {"AGY_CONNECTOR_SCRATCH_ROOT": self.scratch_dir})
        self.env_patch.start()
        self.server = serve(
            port=0, password="pw", conv_dir=self.conv_dir,
            summaries_db=self.summaries, state_dir=self.state_dir.name,
            history_db_path="", brain_dirs=[],
        )
        self.port = self.server.server_address[1]
        try:
            self.server.RequestHandlerClass.log_message = lambda *a, **k: None
        except Exception:
            pass
        threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.05}, daemon=True,
        ).start()
        time.sleep(0.05)

    def tearDown(self):
        self.env_patch.stop()
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()
        self.state_dir.cleanup()

    def _raw(self, path, method="GET", headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            merged = dict(self.AUTH)
            merged.update(headers or {})
            conn.request(method, path, headers=merged)
            resp = conn.getresponse()
            body = resp.read()
            hdrs = {k.lower(): v for k, v in resp.getheaders()}
            return resp.status, hdrs, body
        finally:
            conn.close()

    def _write(self, directory, name, data):
        path = os.path.join(directory, name)
        with open(path, "wb") as handle:
            handle.write(data)
        return path

    # -- /api/fs/read video streaming -------------------------------------

    def test_fs_read_serves_video_mime_and_range_contract(self):
        self._write(self.ws_dir, "clip.mp4", self.VIDEO_BYTES)
        total = len(self.VIDEO_BYTES)
        path = f"/api/fs/read/clip.mp4?location[directory]={quote(self.ws_dir)}"

        status, headers, body = self._raw(path)
        self.assertEqual(status, 200)
        self.assertEqual(body, self.VIDEO_BYTES)
        self.assertEqual(headers.get("content-type"), "video/mp4")
        self.assertEqual(headers.get("accept-ranges"), "bytes")
        self.assertEqual(headers.get("content-length"), str(total))
        self.assertTrue(headers.get("etag"))
        self.assertTrue(headers.get("last-modified"))
        self.assertEqual(headers.get("cache-control"), "private, no-cache, no-transform")
        self.assertIn("media-src 'self'", headers.get("content-security-policy", ""))
        self.assertEqual(headers.get("x-content-type-options"), "nosniff")
        etag = headers["etag"]

        status, headers, body = self._raw(path, headers={"Range": "bytes=0-15"})
        self.assertEqual(status, 206)
        self.assertEqual(headers.get("content-range"), f"bytes 0-15/{total}")
        self.assertEqual(headers.get("content-length"), "16")
        self.assertEqual(body, self.VIDEO_BYTES[:16])

        status, headers, body = self._raw(path, headers={"Range": "bytes=-16"})
        self.assertEqual(status, 206)
        self.assertEqual(headers.get("content-range"), f"bytes {total - 16}-{total - 1}/{total}")
        self.assertEqual(body, self.VIDEO_BYTES[-16:])

        status, headers, body = self._raw(path, headers={"Range": f"bytes={total}-"})
        self.assertEqual(status, 416)
        self.assertEqual(headers.get("content-range"), f"bytes */{total}")
        self.assertEqual(body, b"")
        self.assertEqual(headers.get("content-length"), "0")
        self.assertEqual(headers.get("cache-control"), "private, no-store")

        # Malformed and multi-range headers fall back to a plain 200.
        for bad in ("bytes=abc", "bytes=0-3,6-9", "items=0-1"):
            status, headers, body = self._raw(path, headers={"Range": bad})
            self.assertEqual(status, 200, bad)
            self.assertEqual(body, self.VIDEO_BYTES, bad)

        status, headers, body = self._raw(path, method="HEAD")
        self.assertEqual(status, 200)
        self.assertEqual(body, b"")
        self.assertEqual(headers.get("content-length"), str(total))
        self.assertEqual(headers.get("accept-ranges"), "bytes")
        self.assertEqual(headers.get("content-type"), "video/mp4")

        status, headers, body = self._raw(
            path, method="HEAD", headers={"Range": "bytes=0-15"})
        self.assertEqual(status, 206)
        self.assertEqual(body, b"")
        self.assertEqual(headers.get("content-length"), "16")

        status, headers, body = self._raw(path, headers={"If-None-Match": etag})
        self.assertEqual(status, 304)
        self.assertEqual(body, b"")

        status, headers, body = self._raw(
            path, headers={"Range": "bytes=0-15", "If-Range": '"stale"'})
        self.assertEqual(status, 200)
        self.assertEqual(body, self.VIDEO_BYTES)

        status, headers, body = self._raw(
            path, headers={"Range": "bytes=0-15", "If-Range": etag})
        self.assertEqual(status, 206)
        self.assertEqual(body, self.VIDEO_BYTES[:16])

    def test_fs_read_streams_offsets_beyond_8_mib(self):
        # The old handler read at most 8 MiB and reported that as the file
        # size, so every later Range request (video seek) returned 416.
        size = 9 * 1024 * 1024 + 4096
        target = os.path.join(self.ws_dir, "long.mp4")
        with open(target, "wb") as handle:
            handle.truncate(size)
            handle.seek(9 * 1024 * 1024)
            handle.write(self.MP4_HEADER)
            handle.seek(9 * 1024 * 1024 + 2048)
            handle.write(b"tail-marker")
        path = f"/api/fs/read/long.mp4?location[directory]={quote(self.ws_dir)}"

        status, headers, body = self._raw(path, method="HEAD")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("content-length"), str(size))

        start = 9 * 1024 * 1024 - 16
        status, headers, body = self._raw(path, headers={"Range": f"bytes={start}-{start + 31}"})
        self.assertEqual(status, 206)
        self.assertEqual(headers.get("content-range"), f"bytes {start}-{start + 31}/{size}")
        self.assertEqual(len(body), 32)

        status, headers, body = self._raw(
            path, headers={"Range": f"bytes={9 * 1024 * 1024 + 2048}-{9 * 1024 * 1024 + 2058}"})
        self.assertEqual(status, 206)
        self.assertEqual(body, b"tail-marker")

    def test_fs_read_falls_back_to_allowlisted_scratch_for_bare_basename(self):
        video = self.MP4_HEADER + b"rows" * 500
        scratch_path = self._write(self.scratch_dir, "video_rowing_closeup.mp4", video)
        path = f"/api/fs/read/video_rowing_closeup.mp4?location[directory]={quote(self.ws_dir)}"

        status, headers, body = self._raw(path)
        self.assertEqual(status, 200)
        self.assertEqual(body, video)
        self.assertEqual(headers.get("content-type"), "video/mp4")

        status, headers, body = self._raw(path, headers={"Range": "bytes=0-31"})
        self.assertEqual(status, 206)
        self.assertEqual(body, video[:32])

        # fs/find surfaces the absolute scratch path so the App can resolve the link.
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/api/fs/find?location[directory]={quote(self.ws_dir)}"
            "&query=video_rowing_closeup.mp4&type=file&limit=50",
            headers=self.AUTH,
        )
        with urllib.request.urlopen(request, timeout=5) as resp:
            payload = json.loads(resp.read().decode())
        self.assertEqual([e["path"] for e in payload["data"]], [os.path.realpath(scratch_path)])

        # Subpaths and traversal never hit the scratch fallback.
        for bad in ("../../etc/passwd", "../workspace/x.mp4", "sub/video_rowing_closeup.mp4",
                    "..", "missing-video.mp4"):
            status, _, _ = self._raw(f"/api/fs/read/{bad}?location[directory]={quote(self.ws_dir)}")
            self.assertEqual(status, 404, bad)

        # A file that exists in the workspace still wins over a scratch file.
        workspace_video = self.MP4_HEADER + b"work"
        self._write(self.ws_dir, "video_rowing_closeup.mp4", workspace_video)
        status, _, body = self._raw(path)
        self.assertEqual(status, 200)
        self.assertEqual(body, workspace_video)

    # -- /api/experimental/media video blobs --------------------------------

    def test_media_route_streams_video_blob_with_range_and_head(self):
        sha = self.server.connector_state.attachments.put_blob(self.VIDEO_BYTES)
        total = len(self.VIDEO_BYTES)
        path = f"/api/experimental/media/{sha}"

        status, headers, body = self._raw(path)
        self.assertEqual(status, 200)
        self.assertEqual(body, self.VIDEO_BYTES)
        self.assertEqual(headers.get("content-type"), "video/mp4")
        self.assertEqual(headers.get("accept-ranges"), "bytes")
        self.assertEqual(headers.get("etag"), f'"{sha}"')
        self.assertIn("media-src 'self'", headers.get("content-security-policy", ""))

        status, headers, body = self._raw(path, headers={"Range": "bytes=0-15"})
        self.assertEqual(status, 206)
        self.assertEqual(headers.get("content-range"), f"bytes 0-15/{total}")
        self.assertEqual(headers.get("content-length"), "16")
        self.assertEqual(body, self.VIDEO_BYTES[:16])

        status, headers, body = self._raw(path, headers={"Range": "bytes=-8"})
        self.assertEqual(status, 206)
        self.assertEqual(body, self.VIDEO_BYTES[-8:])

        status, headers, body = self._raw(path, headers={"Range": f"bytes={total}-"})
        self.assertEqual(status, 416)
        self.assertEqual(headers.get("content-range"), f"bytes */{total}")
        self.assertEqual(body, b"")

        status, headers, body = self._raw(path, method="HEAD")
        self.assertEqual(status, 200)
        self.assertEqual(body, b"")
        self.assertEqual(headers.get("content-length"), str(total))
        self.assertEqual(headers.get("content-type"), "video/mp4")

        status, headers, body = self._raw(path, headers={"If-None-Match": f'"{sha}"'})
        self.assertEqual(status, 304)
        self.assertEqual(body, b"")

        status, headers, body = self._raw(
            f"/api/experimental/media/{'0' * 64}")
        self.assertEqual(status, 404)

    def test_detect_mime_recognizes_video_and_audio_magic(self):
        from agy_modules.connector.attachments import detect_mime
        cases = [
            (self.MP4_HEADER, "video/mp4"),
            (b"\x00\x00\x00\x14ftypqt  \x00\x00\x00\x00", "video/quicktime"),
            (b"\x1a\x45\xdf\xa3" + b"\x00" * 12, "video/webm"),
            (b"OggS" + b"\x00" * 12 + b"\x80theora", "video/ogg"),
            (b"OggS" + b"\x00" * 20, "audio/ogg"),
            (b"RIFF\x10\x00\x00\x00WAVEfmt ", "audio/wav"),
            (b"ID3\x03\x00\x00\x00", "audio/mpeg"),
            (b"fLaC\x00\x00\x00\x22", "audio/flac"),
        ]
        for head, expected in cases:
            self.assertEqual(detect_mime(head, "", ""), expected, head)


if __name__ == "__main__":
    unittest.main()
