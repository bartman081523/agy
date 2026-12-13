"""Ask another machine what it knows.

The connector makes Antigravity sessions *readable* over the LAN. This module
makes them *queryable*: an agent on one box asks a question, and gets back the
relevant turns from a session on another box — not a summary somebody wrote,
the actual transcript.

Two layers:

``PeerDirectory``
    A live view of every reachable connector: name, version, session count.
    Refreshed on demand, cached briefly so a dead host costs one timeout, not
    one per request.

``query_peer`` / ``query_all``
    Keyword search across a peer's sessions, scored by term overlap and
    recency. Returns the matching turns with their session and machine, so an
    answer can always be traced to where it came from.

The MCP server exposes these as tools (`peer_list`, `peer_ask`, `peer_search`),
which is what lets one Antigravity session ask another across the network.
"""
from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Tuple

from .lan import Peer, PeerRegistry

_WORD_RE = re.compile(r"[A-Za-z\u00c0-\u024f0-9_]{3,}")


def _terms(text: str) -> List[str]:
    return [t.lower() for t in _WORD_RE.findall(text or "")]


@dataclass
class Hit:
    """One turn that matched, with enough context to be useful."""

    peer: str
    session_id: str
    session_title: str
    role: str
    text: str
    score: float

    def to_dict(self) -> Dict[str, Any]:
        return {
            "peer": self.peer,
            "session_id": self.session_id,
            "session_title": self.session_title,
            "role": self.role,
            "score": round(self.score, 3),
            "text": self.text,
        }

    def line(self) -> str:
        return f"[{self.peer}] {self.session_title} ({self.role}): {self.text[:200]}"


@dataclass
class PeerDirectory:
    """Reachable peers, with a short-lived cache."""

    registry: PeerRegistry
    ttl_seconds: float = 20.0
    _cache: Optional[List[Dict[str, Any]]] = None
    _cached_at: float = 0.0

    def refresh(self) -> List[Dict[str, Any]]:
        entries: List[Dict[str, Any]] = []
        for peer in self.registry.peers:
            info = peer.info()
            entries.append({
                "name": peer.name,
                "url": peer.url,
                "reachable": info is not None,
                "version": (info or {}).get("version"),
                "hostname": (info or {}).get("hostname"),
            })
        self._cache = entries
        self._cached_at = time.time()
        return entries

    def entries(self, force: bool = False) -> List[Dict[str, Any]]:
        if force or self._cache is None or (time.time() - self._cached_at) > self.ttl_seconds:
            return self.refresh()
        return self._cache


def score_turn(terms: Iterable[str], text: str, recency_bonus: float = 0.0) -> float:
    """Term overlap, normalised by query length, plus a recency nudge.

    Normalising by the number of query terms means a hit on all of a two-word
    query outranks a hit on one of five words, which is what a reader expects.
    """
    query = list(terms)
    if not query:
        return 0.0
    haystack = (text or "").lower()
    if not haystack:
        return 0.0
    matched = sum(1 for term in query if term in haystack)
    if not matched:
        return 0.0
    coverage = matched / len(query)
    # Exact phrase is a strong signal on top of coverage.
    phrase_bonus = 0.25 if " ".join(query) in haystack else 0.0
    return coverage + phrase_bonus + recency_bonus


def query_peer(peer: Peer, question: str, limit: int = 5,
               sessions_to_scan: int = 12,
               messages_per_session: int = 200) -> List[Hit]:
    """Search one peer's recent sessions for turns relevant to `question`."""
    terms = _terms(question)
    if not terms:
        return []

    hits: List[Hit] = []
    sessions = peer.list_sessions(limit=sessions_to_scan)
    for index, session in enumerate(sessions):
        session_id_value = session.get("id", "")
        messages = peer.get_messages(session_id_value, limit=messages_per_session)
        if not messages:
            continue
        # Newest sessions first: a small bonus keeps recent work on top when
        # scores tie, without letting recency beat relevance.
        recency = max(0.0, 0.15 - index * 0.01)
        title = session.get("title") or session_id_value
        for message in messages:
            text = message.get("text")
            if not text:
                for part in message.get("content") or []:
                    if isinstance(part, dict) and part.get("type") == "text":
                        text = part.get("text", "")
                        break
            if not text:
                continue
            score = score_turn(terms, text, recency)
            if score <= 0:
                continue
            hits.append(Hit(
                peer=peer.name,
                session_id=session_id_value,
                session_title=title,
                role=message.get("type", "?"),
                text=text,
                score=score,
            ))

    hits.sort(key=lambda hit: hit.score, reverse=True)
    return hits[:limit]


def query_all(registry: PeerRegistry, question: str,
              limit: int = 8) -> List[Hit]:
    """Ask every peer in parallel and merge the answers by score."""
    from concurrent.futures import ThreadPoolExecutor

    if not registry.peers:
        return []
    with ThreadPoolExecutor(max_workers=min(8, len(registry.peers))) as pool:
        results = pool.map(lambda p: query_peer(p, question, limit=limit),
                           registry.peers)
    merged: List[Hit] = []
    for batch in results:
        merged.extend(batch)
    merged.sort(key=lambda hit: hit.score, reverse=True)
    return merged[:limit]


def session_digest(peer: Peer, session_id_value: str,
                   max_turns: int = 40) -> Dict[str, Any]:
    """A session's shape: title, turn count, first request, recent activity.

    This is what an agent asks for when it wants to know whether a peer's
    session is worth reading at all.
    """
    info = peer.get_session(session_id_value) or {}
    messages = peer.get_messages(session_id_value, limit=max_turns) or []
    first_user = ""
    last_assistant = ""
    for message in messages:
        text = message.get("text") or ""
        if not text:
            for part in message.get("content") or []:
                if isinstance(part, dict) and part.get("type") == "text":
                    text = part.get("text", "")
                    break
        if not text:
            continue
        if message.get("type") == "user" and not first_user:
            first_user = text
        if message.get("type") == "assistant":
            last_assistant = text
    return {
        "peer": peer.name,
        "session_id": session_id_value,
        "title": info.get("title") or session_id_value,
        "turns": len(messages),
        "first_request": first_user[:500],
        "latest_reply": last_assistant[:800],
        "updated": (info.get("time") or {}).get("updated"),
    }
