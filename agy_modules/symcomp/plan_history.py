"""SymComp Plan History — keep every plan snapshot and detect regressions live.

Why
---
`update_steps` rewrites the whole plan on every call and keeps no history. The
conversation database therefore only holds the *latest* plan, and the question
"was this item already finished and then reopened?" is unanswerable. That is how
a long session loops: a task goes `done` -> `pending` and nobody notices, because
the previous plan is gone.

This module polls the conversation database while `agy` runs, appends every plan
snapshot to `<history_dir>/<cid>.jsonl`, and reports regressions as soon as they
appear:

* ``done -> pending``       — the work was finished and silently reopened
* ``done -> in_progress``   — reworked without being declared unfinished
* ``done -> vanished``      — dropped from the plan without being closed

A regression is a warning, not an error: reopening a task is legitimate when a
new measurement invalidates it. The point is that it must be *visible*, so the
agent states why it regressed instead of re-walking the round.

Read-only towards the conversation database; the history file is the only thing
written.
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

DEFAULT_CONV_DIR = os.path.expanduser("~/.gemini/antigravity-cli/conversations")
DEFAULT_HISTORY_DIR = os.path.expanduser("~/.gemini/antigravity-cli/plan_history")

STEP_TOOL_CALL = 132
_DONE = "done"
_OPEN = ("pending", "in_progress")

REG_DONE_TO_PENDING = "done -> pending"
REG_DONE_TO_PROGRESS = "done -> in_progress"
REG_DONE_TO_VANISHED = "done -> verschwunden"


def _squash(text: str) -> str:
    return " ".join(str(text).split())


@dataclass
class PlanItem:
    title: str
    status: str

    def to_dict(self) -> Dict[str, str]:
        return {"title": self.title, "status": self.status}


@dataclass
class Snapshot:
    """One plan as the agent wrote it, with the step index that produced it."""

    idx: int
    items: List[PlanItem] = field(default_factory=list)
    ts: float = field(default_factory=time.time)

    @property
    def statuses(self) -> Dict[str, str]:
        return {item.title: item.status for item in self.items}

    def to_dict(self) -> Dict[str, Any]:
        return {
            "idx": self.idx,
            "ts": self.ts,
            "items": [item.to_dict() for item in self.items],
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Snapshot":
        items = [
            PlanItem(_squash(i.get("title", "")), str(i.get("status", "")).lower())
            for i in data.get("items", [])
            if _squash(i.get("title", ""))
        ]
        return cls(idx=int(data.get("idx", 0)), items=items,
                   ts=float(data.get("ts", 0.0)))


@dataclass
class Regression:
    """A plan item that was finished and came back."""

    title: str
    kind: str
    from_idx: int
    to_idx: int

    def line(self) -> str:
        return f"{self.title} ({self.kind}, @{self.from_idx} -> @{self.to_idx})"


def _overlap_ratio(previous: "Snapshot", current: "Snapshot") -> float:
    """Share of titles that both plans have in common."""
    prev = set(previous.statuses)
    cur = set(current.statuses)
    if not prev or not cur:
        return 0.0
    return len(prev & cur) / max(len(prev), len(cur))


def is_plan_reset(previous: "Snapshot", current: "Snapshot",
                 threshold: float = 0.34) -> bool:
    """True when a new plan replaced the old one wholesale (a new round).

    A round boundary is not a regression: the old plan is finished and a new one
    is written. Only a plan that keeps its shape can regress.
    """
    return _overlap_ratio(previous, current) < threshold


def detect_regressions(previous: Snapshot, current: Snapshot) -> List[Regression]:
    """Compare two consecutive plans and name everything that reopened.

    Items that merely disappear from a *new* plan (a round boundary) are not
    reported as regressions — that would drown the real signal in noise. Items
    that reappear as open while their neighbours stayed are reported.
    """
    out: List[Regression] = []
    prev = previous.statuses
    cur = current.statuses
    reset = is_plan_reset(previous, current)

    for title, prev_status in prev.items():
        if prev_status != _DONE:
            continue
        cur_status = cur.get(title)
        if cur_status is None:
            if not reset:
                out.append(Regression(title, REG_DONE_TO_VANISHED,
                                      previous.idx, current.idx))
        elif cur_status == "pending":
            out.append(Regression(title, REG_DONE_TO_PENDING, previous.idx, current.idx))
        elif cur_status == "in_progress":
            out.append(Regression(title, REG_DONE_TO_PROGRESS, previous.idx, current.idx))
    return out


def _parse_plan_payload(payload: bytes) -> Optional[List[PlanItem]]:
    """Extract the `update_steps` argument from a step payload blob."""
    if not payload:
        return None
    text = payload.decode("utf-8", errors="replace")
    pos = text.find("update_steps")
    if pos < 0:
        return None
    brace = text.find("{", pos)
    if brace < 0:
        return None
    depth = 0
    end = None
    for offset, char in enumerate(text[brace:]):
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                end = brace + offset + 1
                break
    if end is None:
        return None
    try:
        data = json.loads(text[brace:end])
    except Exception:
        return None
    items: List[PlanItem] = []
    for entry in data.get("steps", []) or []:
        if not isinstance(entry, dict):
            continue
        title = _squash(entry.get("title", ""))
        status = str(entry.get("status", "")).strip().lower()
        if title:
            items.append(PlanItem(title, status))
    return items or None


class PlanHistory:
    """Append-only plan history for one conversation, plus live regression checks."""

    def __init__(self, conversation_id: str, conv_dir: Optional[str] = None,
                 history_dir: Optional[str] = None):
        self.conversation_id = conversation_id
        self.conv_dir = conv_dir or DEFAULT_CONV_DIR
        self.history_dir = history_dir or DEFAULT_HISTORY_DIR
        self.path = os.path.join(self.history_dir, f"{conversation_id}.jsonl")
        self._seen_idx = -1
        self._last: Optional[Snapshot] = None
        self._lock = threading.Lock()
        self._load_tail()

    # -- persistence ------------------------------------------------------
    def _load_tail(self) -> None:
        """Read only the last snapshot, so a long history does not cost memory."""
        if not os.path.exists(self.path):
            return
        last_line = ""
        try:
            with open(self.path, "r", encoding="utf-8", errors="replace") as handle:
                for line in handle:
                    if line.strip():
                        last_line = line
        except Exception:
            return
        if not last_line:
            return
        try:
            snapshot = Snapshot.from_dict(json.loads(last_line))
        except Exception:
            return
        self._last = snapshot
        self._seen_idx = snapshot.idx

    def _append(self, snapshot: Snapshot) -> None:
        try:
            os.makedirs(self.history_dir, exist_ok=True)
            with open(self.path, "a", encoding="utf-8") as handle:
                handle.write(json.dumps(snapshot.to_dict(), ensure_ascii=False) + "\n")
        except Exception:
            pass

    def read_all(self) -> List[Snapshot]:
        if not os.path.exists(self.path):
            return []
        out: List[Snapshot] = []
        try:
            with open(self.path, "r", encoding="utf-8", errors="replace") as handle:
                for line in handle:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        out.append(Snapshot.from_dict(json.loads(line)))
                    except Exception:
                        continue
        except Exception:
            return out
        return out

    # -- polling ----------------------------------------------------------
    def _db_path(self) -> str:
        return os.path.join(self.conv_dir, f"{self.conversation_id}.db")

    def poll(self) -> Tuple[List[Snapshot], List[Regression]]:
        """Read new plan snapshots from the DB and report regressions.

        Tolerates a concurrently-written database: a locked read simply returns
        nothing and is retried on the next tick.
        """
        db_path = self._db_path()
        if not os.path.exists(db_path):
            return [], []

        rows: List[Tuple[int, bytes]] = []
        try:
            con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=1.0)
            try:
                con.execute("PRAGMA query_only=ON")
                rows = con.execute(
                    "SELECT idx, step_payload FROM steps "
                    "WHERE step_type=? AND idx>? ORDER BY idx",
                    (STEP_TOOL_CALL, self._seen_idx),
                ).fetchall()
            finally:
                con.close()
        except sqlite3.Error:
            return [], []

        new_snapshots: List[Snapshot] = []
        regressions: List[Regression] = []
        with self._lock:
            for idx, payload in rows:
                items = _parse_plan_payload(payload or b"")
                if not items:
                    continue
                snapshot = Snapshot(idx=idx, items=items)
                if self._last is not None:
                    regressions.extend(detect_regressions(self._last, snapshot))
                self._append(snapshot)
                self._last = snapshot
                self._seen_idx = max(self._seen_idx, idx)
                new_snapshots.append(snapshot)
        return new_snapshots, regressions

    @property
    def last(self) -> Optional[Snapshot]:
        return self._last

    def all_regressions(self) -> List[Regression]:
        snapshots = self.read_all()
        out: List[Regression] = []
        for previous, current in zip(snapshots, snapshots[1:]):
            out.extend(detect_regressions(previous, current))
        return out


class PlanHistoryWatcher:
    """Background thread that polls the conversation DB while agy runs.

    ``conversation_id=None`` means *follow the newest conversation*: the watcher
    resolves it on the first tick and re-resolves whenever the tracked database
    disappears, so a freshly started session is picked up as well.
    """

    def __init__(self, conversation_id: Optional[str], interval_seconds: float = 3.0,
                 conv_dir: Optional[str] = None, history_dir: Optional[str] = None,
                 on_regression=None):
        self.conv_dir = conv_dir
        self.history_dir = history_dir
        self.interval = max(0.5, interval_seconds)
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._on_regression = on_regression
        self.history: Optional[PlanHistory] = (
            PlanHistory(conversation_id, conv_dir, history_dir)
            if conversation_id else None
        )

    @property
    def conversation_id(self) -> Optional[str]:
        return self.history.conversation_id if self.history else None

    def _retarget_if_needed(self) -> None:
        """Bind to the newest conversation until one is found and still exists."""
        if self.history is not None and os.path.exists(self.history._db_path()):
            return
        cid = resolve_latest_conversation(self.conv_dir)
        if not cid:
            return
        if self.history is None or self.history.conversation_id != cid:
            self.history = PlanHistory(cid, self.conv_dir, self.history_dir)

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name="PlanHistoryWatcher")
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)

    def _run(self) -> None:
        while not self._stop.wait(timeout=self.interval):
            try:
                self._retarget_if_needed()
                if self.history is None:
                    continue
                _, regressions = self.history.poll()
            except Exception:
                continue
            if not regressions:
                continue
            for regression in regressions:
                if self._on_regression is not None:
                    try:
                        self._on_regression(regression)
                        continue
                    except Exception:
                        pass
                sys.stderr.write(
                    f"\n[SymComp] Plan-Rückfall: {regression.line()} — "
                    "begründe, warum der Punkt wieder offen ist.\n"
                )
                sys.stderr.flush()


def resolve_latest_conversation(conv_dir: Optional[str] = None) -> Optional[str]:
    """Newest conversation DB, used when agy was started with `--continue`."""
    directory = conv_dir or DEFAULT_CONV_DIR
    if not os.path.isdir(directory):
        return None
    best: Optional[Tuple[float, str]] = None
    try:
        for name in os.listdir(directory):
            if not name.endswith(".db") or name.endswith(".bak"):
                continue
            path = os.path.join(directory, name)
            try:
                mtime = os.path.getmtime(path)
            except OSError:
                continue
            if best is None or mtime > best[0]:
                best = (mtime, name[:-3])
    except OSError:
        return None
    return best[1] if best else None


def conversation_from_argv(argv: List[str]) -> Optional[str]:
    """Extract `--conversation <id>` / `--conversation=<id>` from a launcher argv."""
    for i, arg in enumerate(argv):
        if arg == "--conversation" and i + 1 < len(argv):
            return argv[i + 1]
        if arg.startswith("--conversation="):
            return arg.split("=", 1)[1]
    return None


def render_history(history: PlanHistory) -> str:
    """Markdown view of the stored plan history and every regression."""
    snapshots = history.read_all()
    lines = [f"# Plan-Historie — `{history.conversation_id}`", ""]
    if not snapshots:
        lines.append("Keine Plan-Snapshots aufgezeichnet.")
        return "\n".join(lines)

    lines.append(f"Snapshots: {len(snapshots)} · "
                 f"Zeitraum: @{snapshots[0].idx} … @{snapshots[-1].idx}")
    lines.append("")

    regressions = history.all_regressions()
    lines.append("## Rückfälle")
    lines.append("")
    if regressions:
        for regression in regressions:
            lines.append(f"- {regression.line()}")
    else:
        lines.append("Keine — kein Punkt ist nach `done` zurückgefallen.")
    lines.append("")

    lines.append("## Verlauf")
    lines.append("")
    lines.append("| Step | done | in_progress | pending |")
    lines.append("|---|---|---|---|")
    for snapshot in snapshots[-25:]:
        counts = {"done": 0, "in_progress": 0, "pending": 0}
        for item in snapshot.items:
            if item.status in counts:
                counts[item.status] += 1
        lines.append(f"| @{snapshot.idx} | {counts['done']} | "
                     f"{counts['in_progress']} | {counts['pending']} |")
    lines.append("")

    last = snapshots[-1]
    open_items = [i.title for i in last.items if i.status in _OPEN]
    lines.append("## Frontier (letzter Plan)")
    lines.append("")
    if open_items:
        for title in open_items:
            lines.append(f"- [ ] {title}")
    else:
        lines.append("Der letzte Plan ist vollständig abgeschlossen.")
    return "\n".join(lines)


def main(argv: Optional[List[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        prog="plan-history",
        description="Show the recorded plan history and every regression for a conversation.",
    )
    parser.add_argument("--conversation", "-c", help="conversation UUID (default: newest)")
    parser.add_argument("--history-dir", help=f"default: {DEFAULT_HISTORY_DIR}")
    parser.add_argument("--conv-dir", help=f"default: {DEFAULT_CONV_DIR}")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)

    cid = args.conversation or resolve_latest_conversation(args.conv_dir)
    if not cid:
        print("Keine Konversation gefunden.", file=sys.stderr)
        return 2

    history = PlanHistory(cid, conv_dir=args.conv_dir, history_dir=args.history_dir)
    # Backfill: a CLI call on a session that ran without the watcher should still
    # show its path. poll() is idempotent thanks to the persisted tail.
    history.poll()
    if args.json:
        payload = {
            "conversation_id": cid,
            "snapshots": [s.to_dict() for s in history.read_all()],
            "regressions": [
                {"title": r.title, "kind": r.kind,
                 "from_idx": r.from_idx, "to_idx": r.to_idx}
                for r in history.all_regressions()
            ],
        }
        print(json.dumps(payload, indent=2, ensure_ascii=False))
        return 0

    print(render_history(history))
    return 0


if __name__ == "__main__":
    sys.exit(main())
