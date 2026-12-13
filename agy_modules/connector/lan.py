"""Sessions across machines: Antigravity on one box, readable from another.

The point is not to copy conversations around. It is that one agent should be
able to ask another machine what it knows — "what did you find out about the
3D path on e5010?" — and get the real transcript instead of a summary.

How it works
------------
Each machine runs the connector (`agy-connector --host 0.0.0.0 --password ...`).
A peer is just another connector's base URL plus its password. `PeerRegistry`
fans out listing and fetching to every peer in parallel, with a short timeout so
a sleeping laptop cannot stall the UI.

Session IDs from a peer are namespaced as ``ses_<peer>~<uuid>``. The prefix is
what makes a session from another machine addressable in the App: opening it
routes back to the peer that owns it, and nothing is ever written there.

Discovery
---------
Two mechanisms, in this order:

1. ``--peer http://host:port#name`` — explicit, deterministic, works anywhere.
2. ``AGY_CONNECTOR_PEERS`` / a JSON file — same thing from the environment.
3. mDNS is deliberately *not* used: it would broadcast the existence of your
   conversation history on the network without an explicit opt-in.

Transport
---------
`urllib.request` from the standard library. No third-party HTTP client, so the
connector keeps working on a machine that has nothing installed but Python.
"""
from __future__ import annotations

import base64
import json
import os
import socket
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote, urlparse

from . import schema

DEFAULT_TIMEOUT = 2.5
DEFAULT_PEERS_ENV = "AGY_CONNECTOR_PEERS"
DEFAULT_PEERS_FILE = os.path.expanduser("~/.gemini/antigravity-cli/connector_peers.json")


def _basic_auth(password: str) -> str:
    token = base64.b64encode(f"opencode:{password}".encode("utf-8")).decode("ascii")
    return f"Basic {token}"


class Peer:
    """One other machine's connector."""

    def __init__(self, url: str, password: Optional[str] = None,
                 name: Optional[str] = None, timeout: float = DEFAULT_TIMEOUT):
        self.url = url.rstrip("/")
        self.password = password
        self.name = name or urlparse(self.url).hostname or self.url
        self.timeout = timeout

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return f"Peer({self.name!r}, {self.url!r})"

    # -- transport --------------------------------------------------------
    def _get(self, path: str, timeout: Optional[float] = None) -> Optional[Dict[str, Any]]:
        request = urllib.request.Request(f"{self.url}{path}")
        request.add_header("Accept", "application/json")
        if self.password:
            request.add_header("Authorization", _basic_auth(self.password))
        try:
            with urllib.request.urlopen(request, timeout=timeout or self.timeout) as response:
                return json.loads(response.read().decode("utf-8"))
        except (urllib.error.URLError, urllib.error.HTTPError, socket.timeout,
                json.JSONDecodeError, OSError):
            return None

    # -- namespacing ------------------------------------------------------
    def qualify(self, session_id_value: str) -> str:
        """`ses_<uuid>` -> `ses_<peer>~<uuid>` so it stays routable."""
        raw = session_id_value
        if raw.startswith(schema.SESSION_ID_PREFIX):
            raw = raw[len(schema.SESSION_ID_PREFIX):]
        return f"{schema.SESSION_ID_PREFIX}{self.name}~{raw}"

    def owns(self, session_id_value: str) -> bool:
        prefix = f"{schema.SESSION_ID_PREFIX}{self.name}~"
        return session_id_value.startswith(prefix)

    # -- API --------------------------------------------------------------
    def list_sessions(self, limit: int = 50) -> List[Dict[str, Any]]:
        payload = self._get(f"/api/session?limit={int(limit)}")
        if not payload:
            return []
        out: List[Dict[str, Any]] = []
        for item in payload.get("data", []) or []:
            if not isinstance(item, dict) or "id" not in item:
                continue
            item = dict(item)
            item["id"] = self.qualify(item["id"])
            # Tag the origin so the App can show where a session lives.
            metadata = dict(item.get("metadata") or {})
            metadata["peer"] = self.name
            metadata["peerURL"] = self.url
            item["metadata"] = metadata
            out.append(item)
        return out

    def get_session(self, session_id_value: str) -> Optional[Dict[str, Any]]:
        if not self.owns(session_id_value):
            return None
        local = session_id_value.split("~", 1)[1]
        payload = self._get(f"/api/session/{quote(local, safe='')}")
        if not payload or "data" not in payload:
            return None
        item = dict(payload["data"])
        item["id"] = self.qualify(item.get("id", local))
        return item

    def get_messages(self, session_id_value: str,
                     limit: int = 200) -> Optional[List[Dict[str, Any]]]:
        if not self.owns(session_id_value):
            return None
        local = session_id_value.split("~", 1)[1]
        payload = self._get(
            f"/api/session/{quote(local, safe='')}/message?limit={int(limit)}"
        )
        if not payload:
            return None
        return payload.get("data") or []

    def info(self) -> Optional[Dict[str, Any]]:
        return self._get("/api/info")


class PeerRegistry:
    """Every peer, queried in parallel."""

    def __init__(self, peers: Optional[List[Peer]] = None):
        self.peers: List[Peer] = peers or []

    def __len__(self) -> int:
        return len(self.peers)

    @classmethod
    def from_specs(cls, specs: List[str],
                   tokens: Optional[Dict[str, str]] = None) -> "PeerRegistry":
        """`http://host:port#name` -> Peer; the token map is keyed by URL."""
        tokens = tokens or {}
        peers: List[Peer] = []
        for spec in specs:
            url, _, name = spec.partition("#")
            url = url.strip()
            if not url:
                continue
            if not url.startswith(("http://", "https://")):
                url = f"http://{url}"
            password = tokens.get(url.rstrip("/"))
            peers.append(Peer(url, password=password, name=name.strip() or None))
        return cls(peers)

    @classmethod
    def from_environment(cls, env: Optional[Dict[str, str]] = None) -> "PeerRegistry":
        """Read peers from `AGY_CONNECTOR_PEERS` or the peers file.

        The value is a comma-separated list of `url#name` entries; passwords
        come from `url=token` pairs in `AGY_CONNECTOR_PEER_TOKENS`.
        """
        env = env if env is not None else os.environ
        raw = env.get(DEFAULT_PEERS_ENV, "").strip()
        if not raw and os.path.exists(DEFAULT_PEERS_FILE):
            try:
                with open(DEFAULT_PEERS_FILE, encoding="utf-8") as handle:
                    data = json.load(handle)
                raw = ",".join(data.get("peers", []) or [])
            except Exception:
                raw = ""
        if not raw:
            return cls([])

        tokens: Dict[str, str] = {}
        token_raw = env.get("AGY_CONNECTOR_PEER_TOKENS", "").strip()
        for entry in token_raw.split(","):
            url, _, token = entry.partition("=")
            if url.strip():
                tokens[url.strip().rstrip("/")] = token.strip()

        specs = [part.strip() for part in raw.split(",") if part.strip()]
        return cls.from_specs(specs, tokens)

    # -- fan-out ----------------------------------------------------------
    def list_sessions(self, limit: int = 50) -> List[Dict[str, Any]]:
        if not self.peers:
            return []
        out: List[Dict[str, Any]] = []
        with ThreadPoolExecutor(max_workers=min(8, len(self.peers))) as pool:
            for sessions in pool.map(lambda p: p.list_sessions(limit=limit), self.peers):
                out.extend(sessions)
        return out

    def get_session(self, session_id_value: str) -> Optional[Dict[str, Any]]:
        for peer in self.peers:
            if peer.owns(session_id_value):
                return peer.get_session(session_id_value)
        return None

    def get_messages(self, session_id_value: str,
                     limit: int = 200) -> Optional[List[Dict[str, Any]]]:
        for peer in self.peers:
            if peer.owns(session_id_value):
                return peer.get_messages(session_id_value, limit=limit)
        return None

    def health(self) -> List[Tuple[str, bool, Optional[str]]]:
        """(name, reachable, version) for each peer — the CLI's status view."""
        def probe(peer: Peer) -> Tuple[str, bool, Optional[str]]:
            info = peer.info()
            if not info:
                return (peer.name, False, None)
            return (peer.name, True, info.get("version"))

        if not self.peers:
            return []
        with ThreadPoolExecutor(max_workers=min(8, len(self.peers))) as pool:
            return list(pool.map(probe, self.peers))
