"""MCP server: let one Antigravity session question another over the LAN.

Tools
-----
``peer_list``
    Which machines are reachable, their versions, and how many sessions each
    exposes. Call this first: it tells you whether a question can be answered
    by a peer at all.
``peer_sessions``
    A peer's sessions, newest first, with titles and turn counts. Use it to
    pick a session worth reading.
``peer_ask``
    The main tool: ask a question, get the best-matching turns from a peer's
    sessions, each labelled with its session and machine. This is how one
    session finds out what another machine learned.
``peer_digest``
    One session's shape: first request, latest reply, turn count. Cheap way to
    decide whether to read further.
``peer_messages``
    A session's turns, in order. Use after `peer_digest` says it is relevant.

Every tool is read-only on the peer. Nothing here writes to another machine's
conversations; the only write path in the whole connector is a local prompt.
"""
from __future__ import annotations

import json
import sys
from typing import Any, Dict, List, Optional

from fastmcp import FastMCP

from .dialogue import PeerDirectory, query_all, query_peer, session_digest
from .lan import PeerRegistry
from .sources import AntigravitySource

mcp = FastMCP("AntigravityConnector")

_registry: Optional[PeerRegistry] = None
_directory: Optional[PeerDirectory] = None


def _peers() -> PeerRegistry:
    global _registry, _directory
    if _registry is None:
        _registry = PeerRegistry.from_environment()
        _directory = PeerDirectory(_registry)
    return _registry


def _directory_view() -> PeerDirectory:
    _peers()
    assert _directory is not None
    return _directory


def _ok(payload: Any) -> str:
    return f"```json\n{json.dumps(payload, indent=2, ensure_ascii=False)}\n```"


def _err(message: str, **extra: Any) -> str:
    return _ok({"error": message, **extra})


@mcp.tool()
def peer_list() -> str:
    """List reachable connector peers on the LAN, with version and hostname."""
    registry = _peers()
    if not registry.peers:
        return _ok({
            "peers": [],
            "hint": "Set AGY_CONNECTOR_PEERS='http://host:port#name,...' "
                    "or run agy-connector --peer ... on the other machine.",
        })
    entries = _directory_view().entries(force=True)
    return _ok({"peers": entries})


@mcp.tool()
def peer_sessions(peer: str, limit: int = 20) -> str:
    """List one peer's sessions, newest first.

    Args:
        peer: peer name as reported by `peer_list`.
        limit: maximum sessions to return.
    """
    registry = _peers()
    target = next((p for p in registry.peers if p.name == peer), None)
    if target is None:
        return _err(f"Unknown peer '{peer}'", known=[p.name for p in registry.peers])
    sessions = target.list_sessions(limit=limit)
    return _ok({"peer": peer, "sessions": [
        {
            "session_id": s.get("id"),
            "title": s.get("title"),
            "updated": (s.get("time") or {}).get("updated"),
            "directory": (s.get("location") or {}).get("directory"),
        }
        for s in sessions
    ]})


@mcp.tool()
def peer_ask(question: str, peer: Optional[str] = None, limit: int = 6,
             sessions_to_scan: int = 12) -> str:
    """Ask a peer (or every peer) what it knows about something.

    Searches the peers' session transcripts for turns matching the question and
    returns the best hits, each labelled with its machine and session, so an
    answer can be traced back to the conversation that produced it.

    Args:
        question: what you want to know, in words.
        peer: one peer name; omit to ask every reachable peer.
        limit: maximum hits to return.
        sessions_to_scan: how many recent sessions per peer to search.
    """
    registry = _peers()
    if not registry.peers:
        return _err("No peers configured", hint="Set AGY_CONNECTOR_PEERS")

    if peer:
        target = next((p for p in registry.peers if p.name == peer), None)
        if target is None:
            return _err(f"Unknown peer '{peer}'", known=[p.name for p in registry.peers])
        hits = query_peer(target, question, limit=limit,
                          sessions_to_scan=sessions_to_scan)
    else:
        hits = query_all(registry, question, limit=limit)

    if not hits:
        return _ok({"question": question, "hits": [],
                    "note": "No matching turns. Try different words or more sessions."})
    return _ok({"question": question, "hits": [hit.to_dict() for hit in hits]})


@mcp.tool()
def peer_digest(peer: str, session_id: str) -> str:
    """Summarise one peer session: first request, latest reply, turn count.

    Args:
        peer: peer name from `peer_list`.
        session_id: session id from `peer_sessions` (the `ses_<peer>~...` form).
    """
    registry = _peers()
    target = next((p for p in registry.peers if p.name == peer), None)
    if target is None:
        return _err(f"Unknown peer '{peer}'", known=[p.name for p in registry.peers])
    return _ok(session_digest(target, session_id))


@mcp.tool()
def peer_messages(peer: str, session_id: str, limit: int = 40) -> str:
    """Read a peer session's turns, in order.

    Args:
        peer: peer name from `peer_list`.
        session_id: session id from `peer_sessions`.
        limit: maximum turns, newest kept.
    """
    registry = _peers()
    target = next((p for p in registry.peers if p.name == peer), None)
    if target is None:
        return _err(f"Unknown peer '{peer}'", known=[p.name for p in registry.peers])
    messages = target.get_messages(session_id, limit=limit) or []
    out: List[Dict[str, Any]] = []
    for message in messages:
        text = message.get("text") or ""
        if not text:
            for part in message.get("content") or []:
                if isinstance(part, dict) and part.get("type") == "text":
                    text = part.get("text", "")
                    break
        out.append({"type": message.get("type"), "text": text[:2000]})
    return _ok({"peer": peer, "session_id": session_id, "messages": out})


@mcp.tool()
def local_sessions(limit: int = 20, search: Optional[str] = None) -> str:
    """List this machine's Antigravity conversations, newest first.

    Args:
        limit: maximum sessions to return.
        search: optional substring filter on title or preview.
    """
    source = AntigravitySource()
    items = source.list_conversations(limit=limit, search=search)
    return _ok({"sessions": [
        {
            "conversation_id": meta.conversation_id,
            "title": meta.display_title,
            "steps": meta.step_count,
            "updated": meta.last_modified_ms,
            "workspace": meta.workspace,
        }
        for meta in items
    ], "total": source.count()})


def main(argv: Optional[List[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        prog="agy-connector-mcp",
        description="MCP tools for querying Antigravity sessions on other machines.",
    )
    parser.add_argument("--transport", default="stdio",
                        choices=["stdio", "http", "sse"])
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=47810)
    args = parser.parse_args(argv)

    if args.transport == "stdio":
        mcp.run()
    else:
        mcp.run(transport=args.transport, host=args.host, port=args.port)
    return 0


if __name__ == "__main__":
    sys.exit(main())
