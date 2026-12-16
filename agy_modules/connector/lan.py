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
what makes a session from another machine addressable in the App: listing,
reading and continuation calls (prompt, interrupt, fork, …) are routed back to
the peer that owns it via the authenticated peer link. An ``X-Agy-Peer-Hop``
header prevents forwarding loops between instances.

Pairing\n-------\n``PeerStore`` persists paired instances in ``peers.json`` (0600); its public\n``list()`` projection exposes only name and URL, never stored tokens.\n``POST /api/connector/peer/invite`` issues a one-time code that another\nconnector redeems through ``POST /api/connector/peer/claim``.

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
import threading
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


PEER_HOP_HEADER = "X-Agy-Peer-Hop"


class PeerStore:
    """Persisted paired peer records (0600 file, tokens never exposed by list()).

    ``list()`` is the safe projection returned over HTTP and in logs: it
    carries name and URL only. Internal callers use ``records()`` to build
    :class:`Peer` objects that actually authenticate.
    """

    def __init__(self, path: Optional[str] = None, directory: Optional[str] = None):
        if path is not None:
            self.path = path
        elif directory is not None:
            self.path = os.path.join(directory, "peers.json")
        else:
            self.path = os.path.join(
                os.path.expanduser("~/.gemini/antigravity-cli/connector"),
                "peers.json",
            )
        self._lock = threading.Lock()

    def _load(self) -> List[Dict[str, Any]]:
        try:
            with open(self.path, "r", encoding="utf-8") as handle:
                data = json.load(handle)
        except (OSError, json.JSONDecodeError):
            return []
        entries = data.get("peers") if isinstance(data, dict) else data
        if not isinstance(entries, list):
            return []
        out: List[Dict[str, Any]] = []
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            url = str(entry.get("url") or "").strip().rstrip("/")
            if not url:
                continue
            out.append({
                "name": str(entry.get("name") or urlparse(url).hostname or url).strip(),
                "url": url,
                "token": entry.get("token") or entry.get("password") or "",
            })
        return out

    def _save(self, entries: List[Dict[str, Any]]) -> None:
        directory = os.path.dirname(self.path) or "."
        os.makedirs(directory, exist_ok=True)
        tmp = f"{self.path}.tmp.{os.getpid()}"
        payload = {
            "peers": [
                {"name": e["name"], "url": e["url"], "token": e.get("token") or ""}
                for e in entries
            ]
        }
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2)
        os.chmod(tmp, 0o600)
        os.replace(tmp, self.path)
        try:
            os.chmod(self.path, 0o600)
        except OSError:
            pass

    def add(self, url: str, name: Optional[str] = None,
            token: Optional[str] = None) -> Dict[str, Any]:
        url = str(url or "").strip().rstrip("/")
        if not url:
            raise ValueError("peer url is required")
        if not url.startswith(("http://", "https://")):
            url = f"http://{url}"
        peer_name = str(name or "").strip() or urlparse(url).hostname or url
        with self._lock:
            entries = self._load()
            entries = [
                e for e in entries
                if e.get("name") != peer_name and e.get("url") != url
            ]
            entry = {"name": peer_name, "url": url, "token": token or ""}
            entries.append(entry)
            self._save(entries)
        return {"name": peer_name, "url": url}

    def remove(self, name_or_url: str) -> bool:
        key = str(name_or_url or "").strip()
        with self._lock:
            entries = self._load()
            kept = [e for e in entries if e.get("name") != key and e.get("url") != key.rstrip("/")]
            if len(kept) == len(entries):
                return False
            self._save(kept)
            return True

    def list(self) -> List[Dict[str, Any]]:
        """Safe public view: never includes tokens/secrets."""
        return [
            {"name": e["name"], "url": e["url"]}
            for e in self._load()
        ]

    def records(self) -> List[Dict[str, Any]]:
        return self._load()

    def peers(self, timeout: float = DEFAULT_TIMEOUT) -> List["Peer"]:
        return [
            Peer(e["url"], password=e.get("token") or None,
                 name=e["name"], timeout=timeout)
            for e in self._load()
        ]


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
    def _request_raw(self, method: str, path: str,
                     body: Optional[bytes] = None,
                     content_type: Optional[str] = None,
                     timeout: Optional[float] = None,
                     hop_header: bool = True) -> Tuple[int, bytes, str]:
        """Authenticated HTTP call returning ``(status, body, content_type)``."""
        request = urllib.request.Request(
            f"{self.url}{path}", data=body, method=method
        )
        request.add_header("Accept", "application/json")
        if self.password:
            request.add_header("Authorization", _basic_auth(self.password))
        if hop_header:
            request.add_header(PEER_HOP_HEADER, "1")
        if body is not None:
            request.add_header("Content-Type", content_type or "application/json")
        try:
            with urllib.request.urlopen(request, timeout=timeout or self.timeout) as response:
                raw = response.read()
                return (
                    int(getattr(response, "status", 200)),
                    raw,
                    response.headers.get("Content-Type", ""),
                )
        except urllib.error.HTTPError as exc:
            try:
                raw = exc.read()
            except Exception:
                raw = b""
            return int(exc.code), raw, exc.headers.get("Content-Type", "") if exc.headers else ""
        except (urllib.error.URLError, socket.timeout, OSError):
            return 0, b"", ""

    def forward(self, method: str, local_path: str,
                query_string: str = "",
                body: Optional[bytes] = None,
                content_type: Optional[str] = None,
                timeout: Optional[float] = None) -> Tuple[int, bytes, str]:
        path = local_path
        if query_string:
            path = f"{path}?{query_string}"
        return self._request_raw(
            method, path, body=body, content_type=content_type,
            timeout=timeout, hop_header=True,
        )

    def _get(self, path: str, timeout: Optional[float] = None) -> Optional[Dict[str, Any]]:
        status, raw, _ = self._request_raw("GET", path, timeout=timeout)
        if status != 200 or not raw:
            return None
        try:
            return json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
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

    def unqualify(self, session_id_value: str) -> str:
        """`ses_<peer>~<remote>` -> the owner's `ses_<remote>` session ID."""
        raw = session_id_value.split("~", 1)[1] if "~" in session_id_value else session_id_value
        if raw.startswith(schema.SESSION_ID_PREFIX):
            return raw
        return f"{schema.SESSION_ID_PREFIX}{raw}"

    # -- API --------------------------------------------------------------
    def _qualify_items(self, items: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        for item in items:
            if not isinstance(item, dict) or "id" not in item:
                continue
            item = dict(item)
            item["id"] = self.qualify(item["id"])
            metadata = dict(item.get("metadata") or {})
            metadata["peer"] = self.name
            metadata["peerURL"] = self.url
            item["metadata"] = metadata
            out.append(item)
        return out

    def list_sessions(self, limit: int = 50) -> List[Dict[str, Any]]:
        payload = self._get(f"/api/session?limit={int(limit)}")
        if not payload:
            return []
        return self._qualify_items(payload.get("data", []) or [])

    def list_sessions_query(self, params: Optional[Dict[str, str]] = None,
                            limit: int = 50) -> List[Dict[str, Any]]:
        """Forward list filters (search, archived, parent, order, …) to the peer."""
        query: Dict[str, str] = {"limit": str(int(limit))}
        for key, value in (params or {}).items():
            if value is None or value == "":
                continue
            query[key] = str(value)
        query.setdefault("limit", str(int(limit)))
        qs = "&".join(f"{quote(str(k), safe='')}={quote(str(v), safe='')}"
                      for k, v in query.items())
        payload = self._get(f"/api/session?{qs}")
        if not payload:
            return []
        return self._qualify_items(payload.get("data", []) or [])

    def get_session(self, session_id_value: str) -> Optional[Dict[str, Any]]:
        if not self.owns(session_id_value):
            return None
        local = self.unqualify(session_id_value)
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
        local = self.unqualify(session_id_value)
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
        file_records: List[Dict[str, Any]] = []
        if not raw and os.path.exists(DEFAULT_PEERS_FILE):
            try:
                with open(DEFAULT_PEERS_FILE, encoding="utf-8") as handle:
                    data = json.load(handle)
                entries = data.get("peers", []) if isinstance(data, dict) else []
                if entries and isinstance(entries[0], dict):
                    file_records = [
                        {
                            "url": str(e.get("url") or "").strip().rstrip("/"),
                            "name": str(e.get("name") or "").strip(),
                            "token": str(e.get("token") or e.get("password") or ""),
                        }
                        for e in entries if isinstance(e, dict) and e.get("url")
                    ]
                else:
                    raw = ",".join(str(e) for e in entries or [])
            except Exception:
                raw = ""
        tokens: Dict[str, str] = {}
        token_raw = env.get("AGY_CONNECTOR_PEER_TOKENS", "").strip()
        for entry in token_raw.split(","):
            url, _, token = entry.partition("=")
            if url.strip():
                tokens[url.strip().rstrip("/")] = token.strip()

        if file_records:
            peers = [
                Peer(
                    rec["url"],
                    password=rec["token"] or None,
                    name=rec["name"] or None,
                )
                for rec in file_records
            ]
            # Environment overrides/additions take precedence by URL.
            env_specs = [part.strip() for part in raw.split(",") if part.strip()]
            if env_specs:
                for extra in cls.from_specs(env_specs, tokens).peers:
                    peers = [p for p in peers if p.url != extra.url]
                    peers.append(extra)
            return cls(peers)

        if not raw:
            return cls([])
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

    def add(self, peer: "Peer") -> None:
        """Append a peer unless one with the same name/url already exists."""
        self.peers = [
            p for p in self.peers if p.name != peer.name and p.url != peer.url
        ]
        self.peers.append(peer)

    def remove(self, name: str) -> bool:
        before = len(self.peers)
        self.peers = [p for p in self.peers if p.name != name]
        return len(self.peers) != before

    def peer_for(self, session_id_value: str) -> Optional["Peer"]:
        for peer in self.peers:
            if peer.owns(session_id_value):
                return peer
        return None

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
