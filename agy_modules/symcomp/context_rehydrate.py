"""SymComp Context Rehydration — rebuild the full decision path of a conversation.

Motivation
----------
Long-running sessions lose their *path*, not their facts. A compaction keeps the
latest checkpoint, so the agent knows the current state but no longer knows which
hypotheses were already refuted, which tools lied, and where the previous rounds
went in circles. It then re-walks the same dead ends.

This module reconstructs the whole path from the conversation SQLite database and
emits a byte-bounded briefing:

* the standing goal,
* the phases (checkpoints) in order,
* every plan snapshot (`update_steps`) so abandoned tasks stay visible,
* refutations / instrument errors / failed steps ("Umschiffungen"),
* items that oscillate or stay pending forever ("im Kreis laufen"),
* the still-open branches as concrete next entry points,
* a Mermaid flowchart of the path, dead ends included.

Everything is read-only. Extraction from the protobuf `step_payload` blobs is
deliberately heuristic (readable-ASCII projection + pattern matching); it is a
navigation aid, not evidence.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import sys
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Tuple

MARKER = "<!-- symcomp-rehydrate -->"
DEFAULT_CONV_DIR = os.path.expanduser("~/.gemini/antigravity-cli/conversations")
DEFAULT_BRAIN_DIR = os.path.expanduser("~/.gemini/antigravity-cli/brain")

# agy step types (verified against real conversation databases)
STEP_ASSISTANT_TEXT = 15
STEP_CHECKPOINT = 23
STEP_TOOL_CALL = 132
STEP_USER_MESSAGE = 14
STEP_NOTIFICATION = 101

# status values seen in `steps.status`: 3 = done; anything else is notable
STATUS_DONE = 3
STATUS_LABELS = {
    4: "failed",
    5: "cancelled",
    6: "error",
    7: "interrupted",
}

# Refutation / error language. Kept narrow on purpose: a false positive here
# would tell the agent to skip a branch that is actually still open.
_REFUTE_PATTERNS = (
    r"widerlegt",
    r"falsifiziert",
    r"entkräftet",
    r"entwertet",
    r"Fehlschluss",
    r"Instrumentenfehler",
    r"Werkzeugfehler",
    r"trägt nicht mehr",
    r"\bNEIN\b\s*[—–-]",
    r"\bNO\b\s*[—–-]",
    r"refuted",
    r"falsified",
    r"disproved",
    r"invalidated",
)
_REFUTE_RE = re.compile("|".join(_REFUTE_PATTERNS), re.IGNORECASE)

# A hypothesis label is the short bold/backticked fragment the model used to name
# the thing it killed, e.g. "**Die Vertex-Zähler-Hypothese ist widerlegt**".
_HYPOTHESIS_RE = re.compile(
    r"(?:^|\n)\s*(?:[-*]\s*)?(?:\*\*|__)([^\n*_]{8,160}?)(?:\*\*|__)"
)

_TASK_LINE_RE = re.compile(r"^\s*[-*]\s*\[([ x>/!-])\]\s*(.+?)\s*$")
_SUMMARY_RE = re.compile(r"<summary>([\s\S]*?)</summary>")
_UPDATE_STEPS_RE = re.compile(r'update_steps\W{0,3}(\{"steps":\s*\[.*?\]\s*\})', re.DOTALL)


def _readable(blob: Optional[bytes]) -> str:
    """Project a protobuf blob onto readable ASCII/UTF-8 without losing structure."""
    if not blob:
        return ""
    if isinstance(blob, str):
        return blob
    try:
        text = blob.decode("utf-8", errors="replace")
    except Exception:
        return ""
    # Drop control characters but keep newlines and quotes so JSON stays parseable.
    return "".join(ch if (ch.isprintable() or ch in "\n\r\t") else " " for ch in text)


def _squash(text: str) -> str:
    return re.sub(r"[ \t]{2,}", " ", text).strip()


def _unescape(text: str) -> str:
    """Turn JSON-escaped newlines/quotes into real text so briefings stay readable."""
    text = text.replace("\\r\\n", " ").replace("\\n", " ").replace("\\t", " ")
    text = text.replace('\\"', '"').replace("\\u003e", ">").replace("\\u003c", "<")
    text = text.replace("\\u0026", "&")
    return re.sub(r"\\(?![/nrt\"u])", "", text)


def _first_sentence(text: str, limit: int = 220) -> str:
    clean = _squash(re.sub(r"[`*_#>]", "", text))
    if not clean:
        return ""
    cut = re.split(r"(?<=[.!?])\s", clean, maxsplit=1)[0]
    return cut[:limit].strip()


def _truncate(text: str, limit: int) -> str:
    text = _squash(_unescape(text)).replace("\ufffd", "")
    text = re.sub(r"\s{2,}", " ", text).strip(" -\u2013\u2014")
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 1)].rstrip() + "…"


def _mermaid_safe(text: str) -> str:
    """Quote a label for Mermaid flowcharts."""
    clean = _squash(text).replace('"', "'")
    clean = re.sub(r"[\[\]{}()<>|]", " ", clean)
    return _truncate(clean, 70) or "…"


@dataclass
class PlanSnapshot:
    """One `update_steps` call: the plan as the agent saw it at that moment."""

    idx: int
    items: List[Dict[str, str]] = field(default_factory=list)

    @property
    def done(self) -> List[str]:
        return [i["title"] for i in self.items if i.get("status") == "done"]

    @property
    def open(self) -> List[str]:
        return [i["title"] for i in self.items if i.get("status") in ("pending", "in_progress")]

    @property
    def broken(self) -> List[str]:
        return [i["title"] for i in self.items if i.get("status") in ("failed", "skipped")]


@dataclass
class Phase:
    """A checkpoint: the agent's own summary at that point in time."""

    idx: int
    title: str
    summary: str


@dataclass
class Detour:
    """A dead end: refuted hypothesis, broken instrument, or failed step."""

    idx: int
    kind: str
    text: str


@dataclass
class StuckItem:
    """A plan item that oscillates or never leaves the pending state."""

    title: str
    snapshots: int
    reason: str


@dataclass
class PathGraph:
    conversation_id: str
    goal: str = ""
    phases: List[Phase] = field(default_factory=list)
    snapshots: List[PlanSnapshot] = field(default_factory=list)
    detours: List[Detour] = field(default_factory=list)
    stuck: List[StuckItem] = field(default_factory=list)
    open_items: List[str] = field(default_factory=list)
    total_steps: int = 0
    failed_steps: List[Tuple[int, str]] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Extraction
# ---------------------------------------------------------------------------

def _db_path(conversation_id: str, conv_dir: Optional[str] = None) -> str:
    return os.path.join(conv_dir or DEFAULT_CONV_DIR, f"{conversation_id}.db")


def _load_steps(db_path: str) -> List[Tuple[int, int, int, bytes, bytes]]:
    if not os.path.exists(db_path):
        raise FileNotFoundError(db_path)
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        rows = con.execute(
            "SELECT idx, step_type, status, step_payload, error_details FROM steps ORDER BY idx"
        ).fetchall()
    finally:
        con.close()
    return [(r[0], r[1], r[2], r[3] or b"", r[4] or b"") for r in rows]


def _parse_plan(payload: str, idx: int) -> Optional[PlanSnapshot]:
    match = _UPDATE_STEPS_RE.search(payload)
    if not match:
        return None
    raw = match.group(1)
    # The blob may continue past the JSON object; walk back to a balanced close.
    depth = 0
    end = None
    for pos, ch in enumerate(raw):
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                end = pos + 1
                break
    if end is None:
        return None
    try:
        data = json.loads(raw[:end])
    except Exception:
        return None
    items = []
    for item in data.get("steps", []) or []:
        if not isinstance(item, dict):
            continue
        title = _squash(str(item.get("title", "")))
        status = str(item.get("status", "")).strip().lower()
        if title:
            items.append({"title": title, "status": status})
    return PlanSnapshot(idx=idx, items=items) if items else None


def _parse_checkpoint(payload: str, idx: int) -> Optional[Phase]:
    match = _SUMMARY_RE.search(payload)
    body = match.group(1) if match else payload
    body = _squash(body)
    if len(body) < 40:
        return None
    return Phase(idx=idx, title=_phase_title(body, idx), summary=body)


def _phase_title(body: str, idx: int) -> str:
    """Pick a discriminating title: the round headline, not the boilerplate heading."""
    boilerplate = re.compile(
        r"^(\d+\.\s*)?(task overview|progress|next steps|done|errors? ?& ?fixes|"
        r"active context|files already read|code map|key findings|commitments|next step|"
        r"resuming my own task|stehender nutzerauftrag|core request)\b",
        re.IGNORECASE,
    )
    for line in body.splitlines():
        stripped = _squash(line.lstrip("#*- "))
        stripped = _squash(stripped.lstrip(">*_ "))
        if len(stripped) < 12 or boilerplate.match(stripped):
            continue
        if stripped.startswith("<!--"):
            continue
        return _truncate(stripped.replace("**", "").replace("`", ""), 110)
    return f"Phase @{idx}"


def _detour_from_text(text: str, idx: int) -> Optional[Detour]:
    """Return a Detour if the line states a refutation or a broken instrument."""
    if not _REFUTE_RE.search(text):
        return None
    # Tool-call blobs are noise: they quote command lines and paths, not findings.
    if re.search(r'"CommandLine"|run_command\s|read_file\s|write_file\s|file:///', text[:400]):
        return None
    kind = "instrument" if re.search(r"Instrumentenfehler|Werkzeugfehler", text, re.I) else "refuted"
    best = ""
    for sentence in re.split(r"(?<=[.!?])\s+|\n", text):
        sentence = _squash(sentence)
        if not _REFUTE_RE.search(sentence):
            continue
        if re.search(r'"CommandLine"|run_command|\$[0-9a-f]{8}-', sentence):
            continue
        if len(sentence) > len(best):
            best = sentence
    if not best:
        return None
    if len(best) < 15:
        return None
    return Detour(idx=idx, kind=kind, text=_truncate(best, 240))


def _extract_detours_from_summary(phase: Phase) -> List[Detour]:
    out: List[Detour] = []
    # Work sentence-wise so one refutation does not swallow the whole section.
    for sentence in re.split(r"(?<=[.!?])\s+", phase.summary):
        detour = _detour_from_text(sentence, phase.idx)
        if detour is not None:
            out.append(detour)
    return out


def _extract_hypothesis_labels(text: str) -> List[str]:
    labels = []
    for match in _HYPOTHESIS_RE.finditer(text):
        label = _squash(match.group(1))
        if len(label) >= 8 and _REFUTE_RE.search(label + " ") is None:
            labels.append(label)
    return labels


def detect_stuck(snapshots: Iterable[PlanSnapshot], min_repeats: int = 3) -> List[StuckItem]:
    """Plan items that never finish or flip back and forth across snapshots."""
    seen: Dict[str, List[str]] = {}
    for snap in snapshots:
        for item in snap.items:
            seen.setdefault(item["title"], []).append(item["status"])

    stuck: List[StuckItem] = []
    for title, statuses in seen.items():
        if len(statuses) < min_repeats:
            continue
        if all(s in ("pending", "in_progress") for s in statuses):
            stuck.append(StuckItem(title, len(statuses), "nie abgeschlossen"))
        elif statuses.count("in_progress") >= 2 and "done" not in statuses:
            stuck.append(StuckItem(title, len(statuses), "wiederholt angefangen, nie fertig"))
        elif "done" in statuses and statuses[-1] != "done":
            stuck.append(StuckItem(title, len(statuses), "nach 'done' zurückgefallen"))
    stuck.sort(key=lambda s: s.snapshots, reverse=True)
    return stuck


def extract_path(conversation_id: str, conv_dir: Optional[str] = None) -> PathGraph:
    """Reconstruct goal, phases, plans, detours and stuck items from the DB."""
    db_path = _db_path(conversation_id, conv_dir)
    rows = _load_steps(db_path)
    graph = PathGraph(conversation_id=conversation_id, total_steps=len(rows))

    first_user_text = ""
    for idx, step_type, status, payload, error in rows:
        text = _readable(payload)

        if step_type == STEP_USER_MESSAGE and not first_user_text:
            first_user_text = _first_sentence(text, 400)

        elif step_type == STEP_CHECKPOINT:
            phase = _parse_checkpoint(text, idx)
            if phase is not None:
                graph.phases.append(phase)
                graph.detours.extend(_extract_detours_from_summary(phase))

        elif step_type == STEP_TOOL_CALL:
            plan = _parse_plan(text, idx)
            if plan is not None:
                graph.snapshots.append(plan)

        elif step_type == STEP_ASSISTANT_TEXT:
            detour = _detour_from_text(text, idx)
            if detour is not None:
                graph.detours.append(detour)

        if status != STATUS_DONE and status in STATUS_LABELS:
            detail = _first_sentence(_readable(error))
            label = STATUS_LABELS[status]
            # "error: error" carries no information; keep the index only.
            if not detail or detail.lower().strip(": ") == label:
                detail = ""
            graph.failed_steps.append((idx, f"{label}: {detail}" if detail else label))

    graph.goal = _goal_from(first_user_text, graph.phases)
    graph.stuck = detect_stuck(graph.snapshots)
    graph.detours = _dedupe_detours(graph.detours)

    # Open work: only the frontier counts. An item that appears in an old snapshot
    # but was finished later is not open, so take the newest snapshot after the last
    # checkpoint and fall back to the newest snapshot that still has open items.
    last_phase_idx = graph.phases[-1].idx if graph.phases else -1
    frontier = [s for s in graph.snapshots if s.idx > last_phase_idx and s.open]
    if frontier:
        graph.open_items = frontier[-1].open
    else:
        for snap in reversed(graph.snapshots):
            if snap.open:
                graph.open_items = snap.open
                break
    if not graph.open_items and graph.phases:
        graph.open_items = _open_from_summary(graph.phases[-1].summary)
    return graph


def _goal_from(first_user_text: str, phases: List[Phase]) -> str:
    """Prefer the standing mandate stated in the first checkpoint over raw user text."""
    for phase in phases[:2]:
        for marker in ("Stehender Nutzerauftrag", "Core request", "Core Request", "Kern:"):
            pos = phase.summary.find(marker)
            if pos < 0:
                continue
            tail = phase.summary[pos + len(marker):]
            tail = tail.lstrip(":* `\n")
            candidate = _first_sentence(tail, 400)
            if len(candidate) >= 30:
                return candidate
    if first_user_text:
        return _truncate(first_user_text, 400)
    if phases:
        return _truncate(phases[0].title, 200)
    return ""


def _open_from_summary(summary: str) -> List[str]:
    items = []
    for line in summary.splitlines():
        match = _TASK_LINE_RE.match(line)
        if match and match.group(1) in (" ", ">", "/"):
            items.append(_squash(match.group(2)))
    return items[:12]


def _dedupe_detours(detours: List[Detour]) -> List[Detour]:
    seen = set()
    out = []
    for detour in detours:
        key = re.sub(r"\W+", "", detour.text.lower())[:80]
        if not key or key in seen:
            continue
        seen.add(key)
        out.append(detour)
    return out


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------

def render_mermaid(graph: PathGraph, max_nodes: int = 14, max_dead: int = 6) -> str:
    """Flowchart of the path: phases chained, dead ends hanging off their phase."""
    lines = ["flowchart TD"]
    phases = graph.phases[-max_nodes:]
    if not phases:
        lines.append('    n0["keine Phasen im Verlauf gefunden"]')
        return "\n".join(lines)

    offset = len(graph.phases) - len(phases)
    for i, phase in enumerate(phases):
        node = f"P{offset + i}"
        lines.append(f'    {node}["{_mermaid_safe(phase.title)}"]')
        if i:
            lines.append(f"    P{offset + i - 1} --> {node}")

    # Dead ends, attached to the phase whose checkpoint produced them. Aggregated
    # per phase so a verbose checkpoint cannot flood the graph.
    per_phase: Dict[int, int] = {}
    for detour in graph.detours:
        phase_no = min(range(len(phases)), key=lambda k: abs(phases[k].idx - detour.idx))
        per_phase[phase_no] = per_phase.get(phase_no, 0) + 1

    shown = 0
    for phase_no, count in sorted(per_phase.items()):
        if shown >= max_dead:
            node = f"AGG{phase_no}"
            lines.append(f'    {node}["weitere {count} Umschiffungen"]:::dead')
            lines.append(f"    P{offset + phase_no} -.-> {node}")
            continue
        detour = next(d for d in graph.detours
                      if min(range(len(phases)), key=lambda k: abs(phases[k].idx - d.idx)) == phase_no)
        node = f"D{shown}"
        lines.append(f'    {node}["{_mermaid_safe(detour.text)} ({count}×)"]:::dead')
        lines.append(f"    P{offset + phase_no} -.-> {node}")
        shown += 1

    # Open work as the candidate next entry point.
    if graph.open_items:
        node = "NEXT"
        label = _mermaid_safe(graph.open_items[0])
        lines.append(f'    {node}["{label}"]:::open')
        lines.append(f"    P{offset + len(phases) - 1} ==> {node}")

    lines.append("    classDef dead fill:#4a1f1f,stroke:#c94f4f,color:#f0d0d0")
    lines.append("    classDef open fill:#1f3a4a,stroke:#4f9cc9,color:#d0e8f0")
    return "\n".join(lines)


def render_briefing(graph: PathGraph, max_bytes: int = 6000, include_mermaid: bool = True) -> str:
    """Byte-bounded Markdown briefing that carries the path, not just the state.

    Sections are assembled in priority order: the agent must always see the goal,
    the path, the open frontier and the graph. The refutation list is the first
    thing shortened, because a truncated tail would otherwise hide the frontier.
    """
    head: List[str] = [MARKER, ""]
    head.append(f"# SymComp Rehydrate — `{graph.conversation_id}`")
    head.append("")
    head.append(f"Steps: {graph.total_steps} · Phasen: {len(graph.phases)} · "
                f"Plan-Snapshots: {len(graph.snapshots)} · Umschiffungen: {len(graph.detours)}")
    head.append("")

    if graph.goal:
        head += ["## Stehendes Ziel", "", _truncate(graph.goal, 400), ""]

    if graph.phases:
        head += ["## Verlauf (Phasen)", ""]
        for phase in graph.phases[-10:]:
            head.append(f"- **@{phase.idx}** {_truncate(phase.title, 110)}")
        head.append("")

    if graph.stuck:
        head += ["## Im Kreis gelaufen", ""]
        for item in graph.stuck[:8]:
            head.append(f"- {_truncate(item.title, 130)} — {item.reason} ({item.snapshots}× im Plan)")
        head.append("")

    head += ["## Offene Ansatzpunkte (Kandidaten für den neuen Pfad)", ""]
    if graph.open_items:
        for item in graph.open_items[:10]:
            head.append(f"- [ ] {_truncate(item, 150)}")
    else:
        head.append("Der letzte Plan ist vollständig abgehakt — der Pfad endet hier. "
                    "Der nächste Schritt braucht einen neuen Plan, nicht die Wiederholung des letzten.")
    head.append("")

    if include_mermaid:
        head += ["## Pfad-Graph", "", "```mermaid", render_mermaid(graph), "```", ""]

    head += ["## Regel für den nächsten Schritt", "",
             "Ein Pfad, der unter *Bereits widerlegt* steht, wird nicht wiederholt. Neue "
             "Ansatzpunkte müssen eine unabhängige Beobachtung liefern, keine Neu­deutung "
             "derselben Messung.", ""]

    base = "\n".join(head)
    budget = max_bytes - len(base.encode("utf-8"))

    # Refutations last, and only as many as still fit — never truncating the base.
    detour_lines: List[str] = []
    if graph.detours and budget > 200:
        detour_lines = ["## Bereits widerlegt — NICHT erneut versuchen", ""]
        used = sum(len(x.encode("utf-8")) + 1 for x in detour_lines)
        for detour in graph.detours[:20]:
            tag = "Instrument" if detour.kind == "instrument" else "widerlegt"
            line = f"- @{detour.idx} [{tag}] {_truncate(detour.text, 180)}"
            cost = len(line.encode("utf-8")) + 1
            if used + cost > budget:
                detour_lines.append(f"- … {len(graph.detours)} Umschiffungen insgesamt, Liste gekürzt")
                break
            used += cost
            detour_lines.append(line)
        detour_lines.append("")

    if graph.failed_steps and budget > 300:
        detour_lines.append("## Fehlgeschlagene Schritte")
        detour_lines.append("")
        for idx, detail in graph.failed_steps[:8]:
            detour_lines.append(f"- @{idx} {_truncate(detail, 140)}")
        detour_lines.append("")

    if not detour_lines:
        return base

    # Insert the refutation block right before the closing rule section.
    marker = "## Regel für den nächsten Schritt"
    if marker in base:
        prefix, suffix = base.split(marker, 1)
        return prefix + "\n".join(detour_lines) + "\n" + marker + suffix
    return base + "\n" + "\n".join(detour_lines)


def rehydrate(conversation_id: str, max_bytes: int = 6000, include_mermaid: bool = True,
              conv_dir: Optional[str] = None) -> str:
    return render_briefing(extract_path(conversation_id, conv_dir), max_bytes, include_mermaid)


def write_briefing(conversation_id: str, brain_dir: str = DEFAULT_BRAIN_DIR,
                   max_bytes: int = 6000) -> Optional[str]:
    """Write the briefing into the conversation's brain directory. Never raises."""
    try:
        target_dir = os.path.join(brain_dir, conversation_id)
        os.makedirs(target_dir, exist_ok=True)
        path = os.path.join(target_dir, "SYMCOMP-REHYDRATE.md")
        content = rehydrate(conversation_id, max_bytes=max_bytes)
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(content)
        return path
    except Exception:
        return None


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="symcomp-rehydrate",
        description="Rebuild the decision path of a conversation (phases, refutations, loops).",
    )
    parser.add_argument("--conversation", "-c", required=True, help="conversation UUID")
    parser.add_argument("--max-bytes", type=int, default=6000)
    parser.add_argument("--no-mermaid", action="store_true")
    parser.add_argument("--json", action="store_true", help="emit the extracted path as JSON")
    parser.add_argument("--out", help="write the briefing to this file")
    parser.add_argument("--conv-dir", help=f"conversation DB directory (default: {DEFAULT_CONV_DIR})")
    args = parser.parse_args(argv)

    try:
        graph = extract_path(args.conversation, conv_dir=args.conv_dir)
    except FileNotFoundError:
        print(f"Konversation nicht gefunden: {args.conversation}", file=sys.stderr)
        return 2

    if args.json:
        payload = {
            "conversation_id": graph.conversation_id,
            "goal": graph.goal,
            "total_steps": graph.total_steps,
            "phases": [{"idx": p.idx, "title": p.title} for p in graph.phases],
            "snapshots": [{"idx": s.idx, "items": s.items} for s in graph.snapshots],
            "detours": [{"idx": d.idx, "kind": d.kind, "text": d.text} for d in graph.detours],
            "stuck": [{"title": s.title, "snapshots": s.snapshots, "reason": s.reason}
                      for s in graph.stuck],
            "open_items": graph.open_items,
            "failed_steps": [{"idx": i, "detail": d} for i, d in graph.failed_steps],
        }
        print(json.dumps(payload, indent=2, ensure_ascii=False))
        return 0

    text = render_briefing(graph, args.max_bytes, not args.no_mermaid)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as handle:
            handle.write(text)
        print(f"[symcomp] Briefing geschrieben: {args.out}")
    else:
        print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
