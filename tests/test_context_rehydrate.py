"""Tests for SymComp context rehydration (decision-path reconstruction)."""
import json
import os
import sqlite3
import tempfile
import unittest

from agy_modules.symcomp.context_rehydrate import (
    MARKER,
    detect_stuck,
    extract_path,
    render_briefing,
    render_mermaid,
    rehydrate,
)

# Real payload fragments, reduced to the parts the extractor keys on.
CHECKPOINT_BLOB = b"""
\x00\x01<summary>
# 1. Task Overview

## Stehender Nutzerauftrag
> Runde 47: den Block vor der ersten Stufe pruefen.

## 2. Progress
Die Vertex-Zaehler-Hypothese ist widerlegt. Instrumentenfehler 5: 0x4 ist REPORT, nicht WAIT_IDLE.
</summary>
"""

PLAN_BLOB = (
    b'\x00update_steps \xef\xbf\xbd {"steps":['
    b'{"status":"done","title":"Lage pruefen"},'
    b'{"status":"in_progress","title":"Voll-Scan ueber 247 MiB"},'
    b'{"status":"pending","title":"Regression fahren"}]}\x002\x00'
)

PLAN_DONE_BLOB = (
    b'\x00update_steps \xef\xbf\xbd {"steps":['
    b'{"status":"done","title":"Lage pruefen"},'
    b'{"status":"done","title":"Voll-Scan ueber 247 MiB"}]}\x002\x00'
)


def _make_db(path, rows):
    con = sqlite3.connect(path)
    con.execute(
        "CREATE TABLE steps (idx integer PRIMARY KEY, step_type integer NOT NULL DEFAULT 0, "
        "status integer NOT NULL DEFAULT 0, has_subtrajectory numeric NOT NULL DEFAULT false, "
        "metadata blob, error_details blob, permissions blob, task_details blob, "
        "render_info blob, step_payload blob, step_format integer NOT NULL DEFAULT 0)"
    )
    for idx, step_type, status, payload, error in rows:
        con.execute(
            "INSERT INTO steps (idx, step_type, status, step_payload, error_details) "
            "VALUES (?, ?, ?, ?, ?)",
            (idx, step_type, status, payload, error),
        )
    con.commit()
    con.close()


class TestContextRehydrate(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.conv_dir = self.tmp.name
        self.cid = "11111111-2222-3333-4444-555555555555"
        rows = [
            (0, 14, 3, b'{"text":"Repariere 3D auf e5010 und miss die Hardware."}', b""),
            (1, 23, 3, CHECKPOINT_BLOB, b""),
            (2, 132, 3, PLAN_BLOB, b""),
            (3, 132, 3, PLAN_DONE_BLOB, b""),
            (4, 15, 3, b"Die Engine startet nie - widerlegt durch 2D-Konkurrenz.", b""),
            (5, 15, 4, b"", b"target content not found"),
        ]
        _make_db(os.path.join(self.conv_dir, f"{self.cid}.db"), rows)

    def tearDown(self):
        self.tmp.cleanup()

    def test_extracts_goal_phases_and_plans(self):
        graph = extract_path(self.cid, conv_dir=self.conv_dir)
        self.assertEqual(graph.total_steps, 6)
        self.assertIn("Block vor der ersten Stufe", graph.goal)
        self.assertEqual(len(graph.phases), 1)
        self.assertEqual(len(graph.snapshots), 2)
        self.assertEqual(graph.snapshots[0].items[1]["status"], "in_progress")

    def test_detects_refutations_and_instrument_errors(self):
        graph = extract_path(self.cid, conv_dir=self.conv_dir)
        kinds = {d.kind for d in graph.detours}
        self.assertIn("refuted", kinds)
        self.assertIn("instrument", kinds)
        joined = " ".join(d.text for d in graph.detours)
        self.assertIn("widerlegt", joined)

    def test_failed_step_is_recorded(self):
        graph = extract_path(self.cid, conv_dir=self.conv_dir)
        self.assertEqual(len(graph.failed_steps), 1)
        self.assertIn("failed", graph.failed_steps[0][1])

    def test_open_items_skip_completed_frontier(self):
        graph = extract_path(self.cid, conv_dir=self.conv_dir)
        # The final snapshot is complete, so the frontier falls back to the
        # last snapshot that still had open work.
        self.assertIn("Voll-Scan ueber 247 MiB", graph.open_items)
        self.assertIn("Regression fahren", graph.open_items)

    def test_briefing_is_byte_bounded_and_keeps_mermaid(self):
        text = rehydrate(self.cid, max_bytes=3000, conv_dir=self.conv_dir)
        self.assertLessEqual(len(text.encode("utf-8")), 3000 + 64)
        self.assertIn(MARKER, text)
        self.assertIn("```mermaid", text)
        self.assertIn("flowchart TD", text)
        self.assertIn("Regel für den nächsten Schritt", text)

    def test_mermaid_labels_are_sanitized(self):
        graph = extract_path(self.cid, conv_dir=self.conv_dir)
        mermaid = render_mermaid(graph)
        self.assertTrue(mermaid.startswith("flowchart TD"))
        for line in mermaid.splitlines()[1:]:
            if '"' not in line:
                continue
            # Balanced quotes, and no raw brackets inside a label body.
            self.assertEqual(line.count('"') % 2, 0, line)
            body = line.split('"')[1]
            self.assertNotIn("[", body)
            self.assertNotIn("]", body)

    def test_missing_conversation_raises(self):
        with self.assertRaises(FileNotFoundError):
            extract_path("does-not-exist", conv_dir=self.conv_dir)


class TestStuckDetection(unittest.TestCase):
    def test_pending_forever_and_done_regression(self):
        from agy_modules.symcomp.context_rehydrate import PlanSnapshot

        snaps = [
            PlanSnapshot(1, [{"title": "Regression fahren", "status": "pending"}]),
            PlanSnapshot(2, [{"title": "Regression fahren", "status": "pending"}]),
            PlanSnapshot(3, [{"title": "Regression fahren", "status": "pending"}]),
            PlanSnapshot(1, [{"title": "Doku", "status": "done"}]),
            PlanSnapshot(2, [{"title": "Doku", "status": "done"}]),
            PlanSnapshot(3, [{"title": "Doku", "status": "pending"}]),
        ]
        stuck = {s.title: s.reason for s in detect_stuck(snaps)}
        self.assertEqual(stuck["Regression fahren"], "nie abgeschlossen")
        self.assertEqual(stuck["Doku"], "nach 'done' zurückgefallen")

    def test_single_mention_is_not_stuck(self):
        from agy_modules.symcomp.context_rehydrate import PlanSnapshot

        snaps = [PlanSnapshot(1, [{"title": "Nur einmal", "status": "pending"}])]
        self.assertEqual(detect_stuck(snaps), [])


class TestRehydrateJsonCli(unittest.TestCase):
    def test_json_output_round_trips(self):
        import io
        from contextlib import redirect_stdout

        from agy_modules.symcomp.context_rehydrate import main

        with tempfile.TemporaryDirectory() as tmp:
            cid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
            _make_db(os.path.join(tmp, f"{cid}.db"), [(1, 23, 3, CHECKPOINT_BLOB, b"")])
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = main(["-c", cid, "--json", "--conv-dir", tmp])
            self.assertEqual(rc, 0)
            data = json.loads(buf.getvalue())
            self.assertEqual(data["conversation_id"], cid)
            self.assertEqual(len(data["phases"]), 1)


if __name__ == "__main__":
    unittest.main()
