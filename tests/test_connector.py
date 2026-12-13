"""Tests for the OpenCode-App connector served from Antigravity.

The contract shapes here are the ones read from a live server's `/openapi.json`;
these tests keep the mapping honest, not the upstream schema.
"""
import json
import os
import sqlite3
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from base64 import b64encode

from agy_modules.connector import schema
from agy_modules.connector.dialogue import score_turn, query_peer
from agy_modules.connector.lan import Peer, PeerRegistry
from agy_modules.connector.server import ConnectorState, serve
from agy_modules.connector.sources import (
    AntigravitySource,
    _is_dialogue,
    _message_from_protobuf,
    _parse_iso_ms,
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


def _steps_db(path, rows):
    con = sqlite3.connect(path)
    con.execute(
        "CREATE TABLE steps (idx integer PRIMARY KEY, step_type integer NOT NULL DEFAULT 0, "
        "status integer NOT NULL DEFAULT 0, has_subtrajectory numeric NOT NULL DEFAULT false, "
        "metadata blob, error_details blob, permissions blob, task_details blob, "
        "render_info blob, step_payload blob, step_format integer NOT NULL DEFAULT 0)"
    )
    for idx, step_type, payload in rows:
        con.execute(
            "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (?, ?, 3, ?)",
            (idx, step_type, payload),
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
        frame = schema.sse_frame("server.connected", {}, "evt_1")
        self.assertIn("event: server.connected", frame)
        self.assertIn("id: evt_1", frame)
        self.assertTrue(frame.endswith("\n\n"))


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
             '["file:///run/media/julian/ML6/agy"]', "proj-1"),
        ])

    def tearDown(self):
        self.tmp.cleanup()

    def test_lists_from_summaries_with_title_and_directory(self):
        source = AntigravitySource(self.conv_dir, self.summaries)
        items = source.list_conversations(limit=5)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].display_title, "Connector bauen")
        self.assertEqual(items[0].workspace,
                         '["file:///run/media/julian/ML6/agy"]')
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
        payload = self._get(f"/api/session/ses_{CID}/message")
        types = [m["type"] for m in payload["data"]]
        self.assertEqual(types, ["user", "assistant", "idle"])
        self.assertEqual(payload["data"][0]["text"], "Erste Frage bitte")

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


if __name__ == "__main__":
    unittest.main()
