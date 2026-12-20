"""Read-only history keyword search and meaningful conversation titles.

Uses the ``antigravity-history-mcp`` SQLite index (``history.db``) when
present, plus brain artifacts (``task.md``, ``implementation_plan.md``,
``walkthrough.md``) and live conversation databases for sessions modified
after the last index refresh. Never mutates any Antigravity database.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import sqlite3
import threading
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple


DEFAULT_HISTORY_DB = str(
    Path(__file__).resolve().parents[2] / "antigravity-history-mcp" / "history.db"
)
DEFAULT_BRAIN_DIRS: Tuple[str, ...] = (
    os.path.expanduser("~/.gemini/antigravity-cli/brain"),
    os.path.expanduser("~/.gemini/antigravity/brain"),
)

_CONTROL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f\ufffd]+")
_WS_RE = re.compile(r"\s+")
_UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
    re.IGNORECASE,
)
_FALLBACK_NAME_RE = re.compile(r"^(?:konversation|session)\s+[0-9a-f]{6,}$", re.IGNORECASE)
_RESUME_BOILERPLATE_RE = re.compile(
    r"^(?:c?setze\s+(?:die\s+)?claude\s*-?\s*(?:session|unterhaltung|bunterhaltung)?\s*[0-9a-f-]*.*?(?:fort|weiter)"
    r"|continue\s+claude\s+session\b"
    r"|resume\s+session\b"
    r"|antworte\s+nur\s+mit\b"
    r"|sag\s+nur\b"
    r"|reply\s+only\s+with\b)",
    re.IGNORECASE,
)
_TRIVIAL_PROMPTS = frozenset({
    "ok", "okay", "ja", "yes", "nein", "no", "hi", "hello", "hallo", "hey",
    "test", "ping", "banane", "proceed", "weiter", "continue", "done",
    "nächste runde", "naechste runde", "next round", "runde", "go",
})
_HEADING_PREFIX_RE = re.compile(
    r"^(?:task|aufgabe|aufgabenliste|aufgaben|implementation\s+plan|umsetzungsplan"
    r"|walkthrough|plan)\s*(?:—|--|-|:)\s*",
    re.IGNORECASE,
)
_TIMESTAMP_ISO_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})")


@dataclass(frozen=True)
class HistoryHit:
    """One conversation matched by keyword search."""
    conversation_id: str
    last_activity_ms: int
    matched_in: str
    snippet: str


def clean_single_line(text: Optional[str]) -> str:
    """Strip control bytes, markdown heading hashes, and excess whitespace."""
    if not text:
        return ""
    cleaned = _CONTROL_RE.sub(" ", text)
    cleaned = _WS_RE.sub(" ", cleaned).strip()
    return cleaned


def truncate_title(text: str, max_len: int = 96) -> str:
    """Shorten a title cleanly on a word boundary when needed."""
    cleaned = clean_single_line(text)
    if len(cleaned) <= max_len:
        return cleaned
    clipped = cleaned[: max_len - 1]
    if " " in clipped[max(12, max_len // 2):]:
        clipped = clipped.rsplit(" ", 1)[0]
    return clipped.rstrip(" ,;:-") + "…"


def is_low_signal_title(text: Optional[str]) -> bool:
    """True when ``text`` is empty, a UUID, control garbage, or boilerplate."""
    cleaned = clean_single_line(text)
    if not cleaned:
        return True
    lower = cleaned.lower()
    if _UUID_RE.match(lower) or _FALLBACK_NAME_RE.match(lower):
        return True
    if lower in _TRIVIAL_PROMPTS or lower.startswith("/"):
        return True
    if _RESUME_BOILERPLATE_RE.match(lower):
        return True
    # Bare 1-3 character probes (e.g. "1.", "a", "ü") carry no topic.
    alnum = re.sub(r"[^a-zA-Z0-9äöüÄÖÜß]+", "", cleaned)
    if len(alnum) < 4:
        return True
    return False


def workspace_project_name(workspace: Optional[str]) -> str:
    """Extract a readable folder/project name from workspace JSON, URI, or path."""
    raw = (workspace or "").strip()
    if not raw:
        return ""
    if raw.startswith("["):
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list) and parsed:
                raw = str(parsed[0] or "").strip()
        except (ValueError, TypeError):
            pass
    first = raw.splitlines()[0].split(",")[0].strip().strip("[]\"'")
    if first.startswith("file://"):
        first = first[7:]
    first = first.rstrip("/")
    if not first or first == "outside-of-project":
        return ""
    name = os.path.basename(first)
    return name if name and name != "/" else ""


def _parse_iso_to_ms(value: Optional[str]) -> int:
    """Parse an ISO-8601 UTC/local prefix into epoch milliseconds."""
    if not value:
        return 0
    m = _TIMESTAMP_ISO_RE.match(value.strip())
    if not m:
        return 0
    try:
        import calendar
        ts = calendar.timegm(time.strptime(f"{m.group(1)}T{m.group(2)}", "%Y-%m-%dT%H:%M:%S"))
        return int(ts * 1000)
    except (ValueError, OSError):
        return 0


def tokenize_query(search: Optional[str]) -> List[str]:
    """Split a search query into distinct lowercase keywords."""
    if not search:
        return []
    tokens: List[str] = []
    seen = set()
    for part in re.findall(r'"([^"]+)"|(\S+)', search.strip()):
        token = (part[0] or part[1]).strip().lower()
        if token and token not in seen:
            seen.add(token)
            tokens.append(token)
    return tokens


def extract_snippet(text: Optional[str], tokens: Sequence[str], max_len: int = 72) -> str:
    """Return a clean short excerpt centered on the earliest matching token."""
    cleaned = clean_single_line(text)
    if not cleaned:
        return ""
    lower = cleaned.lower()
    hit_pos = -1
    for tok in tokens:
        pos = lower.find(tok)
        if pos != -1 and (hit_pos == -1 or pos < hit_pos):
            hit_pos = pos
    if hit_pos == -1:
        return truncate_title(cleaned, max_len=max_len)
    start = max(0, hit_pos - 20)
    if start > 0:
        space = cleaned.find(" ", start)
        if 0 < space < hit_pos:
            start = space + 1
    end = min(len(cleaned), start + max_len)
    if end < len(cleaned):
        space = cleaned.rfind(" ", hit_pos, end)
        if space > start + 12:
            end = space
    excerpt = cleaned[start:end].strip()
    if start > 0:
        excerpt = "…" + excerpt
    if end < len(cleaned):
        excerpt = excerpt.rstrip(" ,;:-") + "…"
    return excerpt


def heading_from_markdown(markdown_text: str) -> str:
    """Extract the first substantive markdown H1/H2 heading."""
    for line in markdown_text.splitlines():
        stripped = line.strip()
        if not stripped.startswith("#"):
            continue
        heading = clean_single_line(stripped.lstrip("#").strip())
        if not heading:
            continue
        without_prefix = _HEADING_PREFIX_RE.sub("", heading).strip()
        candidate = without_prefix if len(without_prefix) >= 6 else heading
        # Ignore template placeholders like "[Goal Description]".
        if candidate.startswith("[") and candidate.endswith("]"):
            continue
        if not is_low_signal_title(candidate):
            return candidate
    return ""


def read_brain_heading(conversation_id: str, brain_dirs: Sequence[str]) -> str:
    """Return the best H1 heading from brain artifacts for ``conversation_id``."""
    for root in brain_dirs:
        if not root:
            continue
        cdir = os.path.join(root, conversation_id)
        if not os.path.isdir(cdir):
            continue
        for fname in ("task.md", "implementation_plan.md", "walkthrough.md"):
            fpath = os.path.join(cdir, fname)
            if not os.path.isfile(fpath):
                continue
            try:
                with open(fpath, "r", encoding="utf-8", errors="replace") as handle:
                    chunk = handle.read(4096)
            except OSError:
                continue
            heading = heading_from_markdown(chunk)
            if heading:
                return heading
    return ""


def brain_dir_mtime_ms(conversation_id: str, brain_dirs: Sequence[str]) -> int:
    """Cheap mtime fingerprint across brain plan/task files for cache invalidation."""
    best = 0
    for root in brain_dirs:
        if not root:
            continue
        cdir = os.path.join(root, conversation_id)
        if not os.path.isdir(cdir):
            continue
        for fname in ("task.md", "implementation_plan.md", "walkthrough.md"):
            fpath = os.path.join(cdir, fname)
            try:
                mt = int(os.path.getmtime(fpath) * 1000)
                if mt > best:
                    best = mt
            except OSError:
                continue
    return best


def _first_meaningful_turn(turns: Sequence[Dict[str, Any]]) -> str:
    """Pick the best topic-bearing text from early turns of a conversation."""
    for role_wanted in ("user", "assistant"):
        for turn in turns[:16]:
            if turn.get("role") != role_wanted:
                continue
            text = clean_single_line(turn.get("text"))
            if not text or is_low_signal_title(text):
                continue
            # Prefer first sentence/line when user wrote a short paragraph.
            first_clause = re.split(r"(?<=[.!?])\s+|\s+\|\s+", text, maxsplit=1)[0]
            return first_clause if len(first_clause) >= 12 else text
    return ""


class HistorySearchIndex:
    """Read-only search & title resolver backed by ``history.db`` and brain docs."""

    def __init__(
        self,
        history_db_path: Optional[str] = None,
        brain_dirs: Optional[Sequence[str]] = None,
    ) -> None:
        self.history_db_path = (
            DEFAULT_HISTORY_DB if history_db_path is None else history_db_path
        )
        self.brain_dirs: Tuple[str, ...] = (
            DEFAULT_BRAIN_DIRS if brain_dirs is None else tuple(brain_dirs)
        )
        self._lock = threading.Lock()
        self._title_cache: Dict[str, Tuple[Tuple[int, str, str], str]] = {}

    def _connect_ro(self) -> Optional[sqlite3.Connection]:
        if not self.history_db_path or not os.path.isfile(self.history_db_path):
            return None
        try:
            con = sqlite3.connect(
                f"file:{self.history_db_path}?mode=ro", uri=True, timeout=1.5
            )
            con.execute("PRAGMA query_only=ON")
            return con
        except sqlite3.Error:
            return None

    def _history_session_info(self, conversation_id: str) -> Tuple[str, str, str, str, str]:
        """Return ``(session_title, preview, project, last_prompt, plan_title)`` from history.db."""
        con = self._connect_ro()
        if con is None:
            return ("", "", "", "", "")
        try:
            row = con.execute(
                "SELECT title, preview, project, last_prompt FROM sessions WHERE session_id = ?",
                (conversation_id,),
            ).fetchone()
            plan_title = ""
            if not row or (is_low_signal_title(row[0]) and is_low_signal_title(row[1])):
                prow = con.execute(
                    "SELECT title FROM plans WHERE session_id = ? AND title IS NOT NULL "
                    "ORDER BY mtime DESC LIMIT 1",
                    (conversation_id,),
                ).fetchone()
                if prow and prow[0]:
                    plan_title = str(prow[0])
            if row:
                return (
                    str(row[0] or ""),
                    str(row[1] or ""),
                    str(row[2] or ""),
                    str(row[3] or ""),
                    plan_title,
                )
            return ("", "", "", "", plan_title)
        except sqlite3.Error:
            return ("", "", "", "", "")
        finally:
            con.close()

    def resolve_title(
        self,
        conversation_id: str,
        raw_title: str = "",
        raw_preview: str = "",
        workspace: str = "",
        last_modified_ms: int = 0,
        turns_loader: Optional[Callable[[str], List[Dict[str, Any]]]] = None,
    ) -> str:
        """Compute a concise human-readable title, cached by source mtime."""
        cleaned_raw = clean_single_line(raw_title)
        if cleaned_raw and not is_low_signal_title(cleaned_raw):
            return truncate_title(cleaned_raw)

        b_mtime = brain_dir_mtime_ms(conversation_id, self.brain_dirs)
        cache_key = (
            max(int(last_modified_ms or 0), b_mtime),
            cleaned_raw,
            clean_single_line(raw_preview)[:64],
        )
        with self._lock:
            cached = self._title_cache.get(conversation_id)
            if cached is not None and cached[0] == cache_key:
                return cached[1]

        title = self._compute_title(
            conversation_id,
            raw_preview=raw_preview,
            workspace=workspace,
            turns_loader=turns_loader,
        )
        with self._lock:
            if len(self._title_cache) > 2048:
                self._title_cache.clear()
            self._title_cache[conversation_id] = (cache_key, title)
        return title

    def _compute_title(
        self,
        conversation_id: str,
        raw_preview: str,
        workspace: str,
        turns_loader: Optional[Callable[[str], List[Dict[str, Any]]]],
    ) -> str:
        h_title, h_preview, h_project, h_last, h_plan_title = self._history_session_info(
            conversation_id
        )

        if not is_low_signal_title(h_title):
            return truncate_title(h_title)

        brain_heading = read_brain_heading(conversation_id, self.brain_dirs)
        if brain_heading:
            return truncate_title(brain_heading)

        if not is_low_signal_title(h_plan_title):
            return truncate_title(h_plan_title)

        for candidate in (raw_preview, h_preview):
            if not is_low_signal_title(candidate):
                return truncate_title(candidate)

        # A meaningful last prompt from history.db is real user intent and
        # beats a short live turn like "Arbeit an <projekt>".
        if not is_low_signal_title(h_last):
            return truncate_title(h_last)

        turns: Optional[List[Dict[str, Any]]] = None
        if turns_loader is not None:
            try:
                turns = turns_loader(conversation_id) or []
                turn_candidate = _first_meaningful_turn(turns)
                if turn_candidate:
                    return truncate_title(turn_candidate)
            except Exception:
                turns = None

        # A conversation without any turns is empty (orphan/probe DB). Do not
        # invent a `project · Session <id>` title for it; keep the neutral
        # generic label. Conversations with turns (even low-signal ones) keep
        # their project context fallback.
        if turns is not None and not turns:
            return f"Konversation {conversation_id[:8]}"

        project = workspace_project_name(workspace) or clean_single_line(h_project)
        if project and project != "outside-of-project":
            return f"{project} · Session {conversation_id[:8]}"
        return f"Konversation {conversation_id[:8]}"

    def indexed_horizon_ms(self) -> int:
        """Latest timestamp recorded in ``history.db`` (epoch ms), or 0."""
        con = self._connect_ro()
        if con is None:
            return 0
        try:
            row = con.execute("SELECT MAX(end_time) FROM sessions").fetchone()
            return _parse_iso_to_ms(row[0] if row else "")
        except sqlite3.Error:
            return 0
        finally:
            con.close()

    def search_history(
        self,
        query: str,
        limit: int = 100,
    ) -> List[HistoryHit]:
        """Search ``history.db`` across sessions, events, tasks, plans, and artifacts.

        All query tokens must match somewhere within the session (case-insensitive).
        Results are ordered newest-first.
        """
        tokens = tokenize_query(query)
        if not tokens:
            return []
        con = self._connect_ro()
        if con is None:
            return []
        try:
            return self._query_history_db(con, tokens, limit=limit)
        except sqlite3.Error:
            return []
        finally:
            con.close()

    def _query_history_db(
        self,
        con: sqlite3.Connection,
        tokens: Sequence[str],
        limit: int,
    ) -> List[HistoryHit]:
        # Build per-token EXISTS clauses so multi-word queries match even when
        # one word is in the session title/project and another is in a turn.
        clauses: List[str] = []
        params: List[Any] = []
        for tok in tokens:
            like = f"%{tok}%"
            clauses.append(
                "("
                "LOWER(COALESCE(s.title,'')) LIKE ? "
                "OR LOWER(COALESCE(s.preview,'')) LIKE ? "
                "OR LOWER(COALESCE(s.project,'')) LIKE ? "
                "OR LOWER(COALESCE(s.workspace,'')) LIKE ? "
                "OR LOWER(COALESCE(s.last_prompt,'')) LIKE ? "
                "OR EXISTS (SELECT 1 FROM events e WHERE e.session_id = s.session_id "
                "AND (LOWER(COALESCE(e.search_text,'')) LIKE ? OR LOWER(COALESCE(e.content,'')) LIKE ?)) "
                "OR EXISTS (SELECT 1 FROM plans p WHERE p.session_id = s.session_id "
                "AND (LOWER(COALESCE(p.title,'')) LIKE ? OR LOWER(COALESCE(p.content,'')) LIKE ?)) "
                "OR EXISTS (SELECT 1 FROM tasks t WHERE t.session_id = s.session_id "
                "AND LOWER(COALESCE(t.subject,'')) LIKE ?) "
                "OR EXISTS (SELECT 1 FROM artifacts a WHERE a.session_id = s.session_id "
                "AND (LOWER(COALESCE(a.summary,'')) LIKE ? OR LOWER(COALESCE(a.content,'')) LIKE ?))"
                ")"
            )
            params.extend([like] * 12)

        sql = (
            "SELECT s.session_id, s.end_time, s.start_time, s.title, s.preview, s.last_prompt "
            "FROM sessions s WHERE "
            + " AND ".join(clauses)
            + " ORDER BY COALESCE(s.end_time, s.start_time, '') DESC LIMIT ?"
        )
        params.append(max(1, int(limit)))
        rows = con.execute(sql, params).fetchall()

        hits: List[HistoryHit] = []
        first_like = f"%{tokens[0]}%"
        for cid, end_time, start_time, title, preview, last_prompt in rows:
            if not cid:
                continue
            matched_in, snippet = self._find_hit_snippet(
                con, cid, tokens, first_like, title or "", preview or "", last_prompt or ""
            )
            ts_ms = _parse_iso_to_ms(end_time or start_time or "")
            hits.append(
                HistoryHit(
                    conversation_id=cid,
                    last_activity_ms=ts_ms,
                    matched_in=matched_in,
                    snippet=snippet,
                )
            )
        return hits

    @staticmethod
    def _find_hit_snippet(
        con: sqlite3.Connection,
        cid: str,
        tokens: Sequence[str],
        first_like: str,
        title: str,
        preview: str,
        last_prompt: str,
    ) -> Tuple[str, str]:
        for label, field in (("title", title), ("preview", preview), ("prompt", last_prompt)):
            low = field.lower()
            if all(tok in low for tok in tokens):
                return (label, extract_snippet(field, tokens))
        ev = con.execute(
            "SELECT content, search_text FROM events "
            "WHERE session_id = ? AND (LOWER(COALESCE(search_text,'')) LIKE ? "
            "OR LOWER(COALESCE(content,'')) LIKE ?) "
            "ORDER BY step_index DESC LIMIT 1",
            (cid, first_like, first_like),
        ).fetchone()
        if ev:
            c_text = str(ev[0] or "")
            s_text = str(ev[1] or "")
            body = c_text if all(tok in c_text.lower() for tok in tokens) or tokens[0] in c_text.lower() else s_text
            return ("event", extract_snippet(body or s_text or c_text, tokens))
        pl = con.execute(
            "SELECT title, content FROM plans WHERE session_id = ? "
            "AND (LOWER(COALESCE(title,'')) LIKE ? OR LOWER(COALESCE(content,'')) LIKE ?) "
            "ORDER BY mtime DESC LIMIT 1",
            (cid, first_like, first_like),
        ).fetchone()
        if pl:
            p_title = str(pl[0] or "")
            p_body = str(pl[1] or "")
            body = p_body if tokens[0] in p_body.lower() else p_title
            return ("plan", extract_snippet(body or p_body or p_title, tokens))
        tk = con.execute(
            "SELECT subject FROM tasks WHERE session_id = ? AND LOWER(COALESCE(subject,'')) LIKE ? LIMIT 1",
            (cid, first_like),
        ).fetchone()
        if tk and tk[0]:
            return ("task", extract_snippet(tk[0], tokens))
        return ("session", extract_snippet(f"{title} {preview}", tokens))


def append_search_context_if_needed(
    title: str,
    directory: str,
    search_query: Optional[str],
    snippet: str,
) -> str:
    """Ensure body-only hits remain visible in UI filters without altering clean hits."""
    if not search_query or not snippet:
        return title
    tokens = tokenize_query(search_query)
    if not tokens:
        return title
    haystack = f"{title} {directory}".lower()
    if all(tok in haystack for tok in tokens):
        return title
    clean_snip = clean_single_line(snippet)
    if not clean_snip:
        return title
    return f"{title} · {clean_snip}"
