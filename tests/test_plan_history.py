"""Tests for SymComp plan history (live detection of plan regressions)."""
import io
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stdout

from agy_modules.symcomp.plan_history import (
    REG_DONE_TO_PENDING,
    REG_DONE_TO_PROGRESS,
    REG_DONE_TO_VANISHED,
    PlanHistory,
    PlanItem,
    Snapshot,
    _parse_plan_payload,
    conversation_from_argv,
    detect_regressions,
    is_plan_reset,
    main,
    render_history,
    resolve_latest_conversation,
)

# Real payload shape: the separator after `update_steps` is a replacement
# character (0xef 0xbf 0xbd), and binary framing follows the JSON.
PLAN_OPEN_BLOB = (
    b'\x00update_steps \xef\xbf\xbd {"steps":['
    b'{"status":"done","title":"Lage pruefen"},'
    b'{"status":"in_progress","title":"Voll-Scan ueber 247 MiB"},'
    b'{"status":"done","title":"Befund dokumentieren"}]}\x002\x00'
)

# Same plan one step later: the finished item silently reopened.
PLAN_REGRESSED_BLOB = (
    b'\x00update_steps \xef\xbf\xbd {"steps":['
    b'{"status":"done","title":"Lage pruefen"},'
    b'{"status":"done","title":"Voll-Scan ueber 247 MiB"},'
    b'{"status":"pending","title":"Befund dokumentieren"}]}\x002\x00'
)

PLAN_NOISE_BLOB = b'\x00run_command \xef\xbf\xbd {"CommandLine":"ls -la"}\x002\x00'


def _snapshot(idx, mapping):
    return Snapshot(idx=idx, items=[PlanItem(t, s) for t, s in mapping.items()])


def _make_db(path, rows):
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


class TestDetectRegressions(unittest.TestCase):
    def test_done_to_pending(self):
        previous = _snapshot(1, {"Befund dokumentieren": "done"})
        current = _snapshot(2, {"Befund dokumentieren": "pending"})
        regs = detect_regressions(previous, current)
        self.assertEqual(len(regs), 1)
        self.assertEqual(regs[0].kind, REG_DONE_TO_PENDING)
        self.assertEqual(regs[0].title, "Befund dokumentieren")
        self.assertEqual((regs[0].from_idx, regs[0].to_idx), (1, 2))

    def test_done_to_in_progress(self):
        previous = _snapshot(1, {"Voll-Scan": "done"})
        current = _snapshot(2, {"Voll-Scan": "in_progress"})
        regs = detect_regressions(previous, current)
        self.assertEqual([r.kind for r in regs], [REG_DONE_TO_PROGRESS])

    def test_done_vanished(self):
        previous = _snapshot(1, {"Regression fahren": "done", "Doku": "pending",
                                "Messung": "pending"})
        current = _snapshot(2, {"Doku": "done", "Messung": "done"})
        regs = detect_regressions(previous, current)
        self.assertEqual([r.kind for r in regs], [REG_DONE_TO_VANISHED])

    def test_new_round_is_not_a_regression(self):
        # A round boundary replaces the plan wholesale; nothing "vanished".
        previous = _snapshot(1, {"Runde 46 messen": "done", "Runde 46 doku": "done"})
        current = _snapshot(2, {"Runde 47 messen": "pending", "Runde 47 doku": "pending"})
        self.assertTrue(is_plan_reset(previous, current))
        self.assertEqual(detect_regressions(previous, current), [])

    def test_progress_to_done_is_not_a_regression(self):
        previous = _snapshot(1, {"Voll-Scan": "in_progress", "Doku": "pending"})
        current = _snapshot(2, {"Voll-Scan": "done", "Doku": "done"})
        self.assertEqual(detect_regressions(previous, current), [])

    def test_unchanged_done_is_not_a_regression(self):
        previous = _snapshot(1, {"Doku": "done"})
        current = _snapshot(2, {"Doku": "done"})
        self.assertEqual(detect_regressions(previous, current), [])


class TestParsePayload(unittest.TestCase):
    def test_parses_real_shaped_blob(self):
        items = _parse_plan_payload(PLAN_OPEN_BLOB)
        self.assertIsNotNone(items)
        self.assertEqual(len(items), 3)
        self.assertEqual(items[0].title, "Lage pruefen")
        self.assertEqual(items[0].status, "done")
        self.assertEqual(items[2].status, "done")

    def test_ignores_non_plan_tool_calls(self):
        self.assertIsNone(_parse_plan_payload(PLAN_NOISE_BLOB))

    def test_ignores_empty_and_truncated(self):
        self.assertIsNone(_parse_plan_payload(b""))
        self.assertIsNone(_parse_plan_payload(b'update_steps {"steps":[{"title":"x"'))


class TestPlanHistoryPoll(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.conv_dir = self.tmp.name
        self.history_dir = os.path.join(self.tmp.name, "history")
        self.cid = "11111111-2222-3333-4444-555555555555"
        self.db = os.path.join(self.conv_dir, f"{self.cid}.db")

    def tearDown(self):
        self.tmp.cleanup()

    def test_poll_records_snapshots_and_reports_regression(self):
        _make_db(self.db, [
            (1, 132, PLAN_OPEN_BLOB),
            (2, 132, PLAN_REGRESSED_BLOB),
            (3, 132, PLAN_NOISE_BLOB),
        ])
        history = PlanHistory(self.cid, conv_dir=self.conv_dir,
                              history_dir=self.history_dir)
        snapshots, regressions = history.poll()

        self.assertEqual([s.idx for s in snapshots], [1, 2])
        self.assertEqual([r.kind for r in regressions], [REG_DONE_TO_PENDING])
        self.assertEqual(regressions[0].title, "Befund dokumentieren")
        self.assertTrue(os.path.exists(history.path))
        with open(history.path, encoding="utf-8") as handle:
            lines = [line for line in handle if line.strip()]
        self.assertEqual(len(lines), 2)
        self.assertEqual(json.loads(lines[0])["idx"], 1)

    def test_second_poll_resumes_without_duplicates(self):
        _make_db(self.db, [(1, 132, PLAN_OPEN_BLOB), (2, 132, PLAN_REGRESSED_BLOB)])
        history = PlanHistory(self.cid, conv_dir=self.conv_dir,
                              history_dir=self.history_dir)
        first, _ = history.poll()
        self.assertEqual(len(first), 2)

        second, regressions = history.poll()
        self.assertEqual(second, [])
        self.assertEqual(regressions, [])

        # A fresh instance resumes from the persisted tail.
        resumed = PlanHistory(self.cid, conv_dir=self.conv_dir,
                              history_dir=self.history_dir)
        self.assertEqual(resumed._seen_idx, 2)
        self.assertEqual(len(resumed.read_all()), 2)

    def test_missing_db_is_tolerated(self):
        history = PlanHistory("nope", conv_dir=self.conv_dir,
                              history_dir=self.history_dir)
        self.assertEqual(history.poll(), ([], []))

    def test_all_regressions_spans_full_history(self):
        _make_db(self.db, [(1, 132, PLAN_OPEN_BLOB), (2, 132, PLAN_REGRESSED_BLOB)])
        history = PlanHistory(self.cid, conv_dir=self.conv_dir,
                              history_dir=self.history_dir)
        history.poll()
        self.assertEqual([r.kind for r in history.all_regressions()],
                         [REG_DONE_TO_PENDING])


class TestHelpers(unittest.TestCase):
    def test_conversation_from_argv(self):
        cid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
        self.assertEqual(conversation_from_argv(["--conversation", cid]), cid)
        self.assertEqual(conversation_from_argv([f"--conversation={cid}"]), cid)
        self.assertIsNone(conversation_from_argv(["--probe"]))

    def test_resolve_latest_conversation_skips_backups(self):
        with tempfile.TemporaryDirectory() as tmp:
            for name in ("a.db", "b.db", "b.db.bak"):
                with open(os.path.join(tmp, name), "wb") as handle:
                    handle.write(b"")
            os.utime(os.path.join(tmp, "a.db"), (1_000_000, 1_000_000))
            os.utime(os.path.join(tmp, "b.db"), (2_000_000, 2_000_000))
            os.utime(os.path.join(tmp, "b.db.bak"), (3_000_000, 3_000_000))
            self.assertEqual(resolve_latest_conversation(tmp), "b")

    def test_resolve_latest_conversation_missing_dir(self):
        self.assertIsNone(resolve_latest_conversation("/nonexistent-agy-dir"))


class TestRenderAndCli(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.conv_dir = self.tmp.name
        self.history_dir = os.path.join(self.tmp.name, "history")
        self.cid = "99999999-8888-7777-6666-555555555555"
        _make_db(os.path.join(self.conv_dir, f"{self.cid}.db"), [
            (1, 132, PLAN_OPEN_BLOB),
            (2, 132, PLAN_REGRESSED_BLOB),
        ])

    def tearDown(self):
        self.tmp.cleanup()

    def test_render_history_contains_regression_and_frontier(self):
        history = PlanHistory(self.cid, conv_dir=self.conv_dir,
                              history_dir=self.history_dir)
        history.poll()
        text = render_history(history)
        self.assertIn("## Rückfälle", text)
        self.assertIn("## Frontier (letzter Plan)", text)
        self.assertIn("Befund dokumentieren", text)
        self.assertIn(REG_DONE_TO_PENDING, text)

    def test_cli_json(self):
        PlanHistory(self.cid, conv_dir=self.conv_dir, history_dir=self.history_dir).poll()
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["-c", self.cid, "--json",
                       "--conv-dir", self.conv_dir, "--history-dir", self.history_dir])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["conversation_id"], self.cid)
        self.assertEqual(len(data["snapshots"]), 2)
        self.assertEqual(data["regressions"][0]["kind"], REG_DONE_TO_PENDING)

    def test_cli_without_conversation_returns_2(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["--conv-dir", "/nonexistent-agy-dir",
                       "--history-dir", self.history_dir])
        self.assertEqual(rc, 2)


class TestWatcher(unittest.TestCase):
    def test_watcher_reports_regression_and_stops(self):
        import time

        from agy_modules.symcomp.plan_history import PlanHistoryWatcher

        with tempfile.TemporaryDirectory() as tmp:
            cid = "77777777-6666-5555-4444-333333333333"
            db = os.path.join(tmp, f"{cid}.db")
            _make_db(db, [(1, 132, PLAN_OPEN_BLOB)])
            seen = []
            watcher = PlanHistoryWatcher(
                cid, interval_seconds=0.5, conv_dir=tmp,
                history_dir=os.path.join(tmp, "history"),
                on_regression=seen.append,
            )
            watcher.start()
            try:
                # Append the regressed plan while the watcher is running.
                con = sqlite3.connect(db)
                con.execute(
                    "INSERT INTO steps (idx, step_type, status, step_payload) VALUES (2, 132, 3, ?)",
                    (PLAN_REGRESSED_BLOB,),
                )
                con.commit()
                con.close()
                deadline = time.time() + 5.0
                while time.time() < deadline and not seen:
                    time.sleep(0.1)
            finally:
                watcher.stop()

            self.assertEqual([r.kind for r in seen], [REG_DONE_TO_PENDING])
            self.assertFalse(watcher._thread.is_alive())

    def test_watcher_follows_newest_conversation(self):
        from agy_modules.symcomp.plan_history import PlanHistoryWatcher

        with tempfile.TemporaryDirectory() as tmp:
            cid = "55555555-4444-3333-2222-111111111111"
            _make_db(os.path.join(tmp, f"{cid}.db"), [(1, 132, PLAN_OPEN_BLOB)])
            watcher = PlanHistoryWatcher(
                None, interval_seconds=0.5, conv_dir=tmp,
                history_dir=os.path.join(tmp, "history"),
            )
            self.assertIsNone(watcher.conversation_id)
            watcher._retarget_if_needed()
            self.assertEqual(watcher.conversation_id, cid)
            snapshots, _ = watcher.history.poll()
            self.assertEqual(len(snapshots), 1)


if __name__ == "__main__":
    unittest.main()
