"""Pairing and stored credentials — the part `opencode pair` depends on.

Why this exists
---------------
`opencode pair` issues a one-time code and prints `/auth/connect/<code>` links.
Opening a link on the phone hands that code to the server, which answers with a
session token; the App stores the token and uses it instead of the password.
Without that exchange the App can only be configured by typing a password by
hand, and a password typed into a phone is exactly what the pairing flow exists
to avoid.

Two stores, both under `~/.gemini/antigravity-cli/connector/`:

``pairing.json``
    Codes issued but not yet consumed, each with an expiry. A code works once;
    consuming it deletes it, so a leaked link cannot be replayed.
``credentials.json``
    Stored integration credentials, which the App lists, activates and removes.
    Values are secret: the file is created 0600 and never logged.

Session tokens are `<expiry>.<hmac>` signed with a key derived from the server
password, the same construction opencode uses, so rotating the password revokes
every token at once.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

DEFAULT_STATE_DIR = os.path.expanduser("~/.gemini/antigravity-cli/connector")
PAIRING_TTL_SECONDS = 300          # opencode uses 5 minutes
SESSION_TTL_SECONDS = 400 * 24 * 3600   # RFC 6265bis caps cookies at 400 days


def _state_dir(path: Optional[str] = None) -> str:
    directory = path or DEFAULT_STATE_DIR
    os.makedirs(directory, exist_ok=True)
    return directory


def _read_json(path: str, default: Any) -> Any:
    if not os.path.exists(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, json.JSONDecodeError):
        return default


def _write_json(path: str, payload: Any) -> None:
    """Write atomically and 0600: these files hold secrets."""
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


# ---------------------------------------------------------------------------
# Pairing
# ---------------------------------------------------------------------------

@dataclass
class PairingStore:
    """One-time codes, with expiry. A consumed code is gone."""

    directory: Optional[str] = None
    ttl: int = PAIRING_TTL_SECONDS
    filename: str = "pairing.json"
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    @property
    def path(self) -> str:
        return os.path.join(_state_dir(self.directory), self.filename)

    def _load(self) -> Dict[str, float]:
        data = _read_json(self.path, {})
        return {str(k): float(v) for k, v in (data or {}).items()}

    def _save(self, codes: Dict[str, float]) -> None:
        _write_json(self.path, codes)

    def issue(self) -> Dict[str, Any]:
        """A fresh code and its lifetime, exactly as `server.pair` returns."""
        code = secrets.token_urlsafe(16)
        with self._lock:
            codes = self._load()
            now = time.time()
            # Drop expired codes while we are here, so the file cannot grow.
            codes = {k: v for k, v in codes.items() if v > now}
            codes[code] = now + self.ttl
            self._save(codes)
        return {"code": code, "expires_in": self.ttl}

    def consume(self, code: str) -> bool:
        """True when the code was valid; it is deleted either way it existed."""
        if not code:
            return False
        with self._lock:
            codes = self._load()
            expiry = codes.pop(code, None)
            self._save(codes)
        return expiry is not None and expiry > time.time()

    def pending(self) -> int:
        now = time.time()
        with self._lock:
            return sum(1 for expiry in self._load().values() if expiry > now)


# ---------------------------------------------------------------------------
# Session tokens
# ---------------------------------------------------------------------------

def _signing_key(password: str) -> bytes:
    return hashlib.sha256(f"agy-connector-session:{password}".encode("utf-8")).digest()


def issue_session(password: str, now: Optional[float] = None) -> Optional[str]:
    """`<expiry>.<hmac>` — accepted anywhere the password is."""
    if not password:
        return None
    stamp = str(int((now if now is not None else time.time()) + SESSION_TTL_SECONDS))
    mac = hmac.new(_signing_key(password), stamp.encode("ascii"), hashlib.sha256).hexdigest()
    return f"{stamp}.{mac}"


def verify_session(token: str, password: str) -> bool:
    """True for a token this password issued, before its expiry."""
    if not token or not password or "." not in token:
        return False
    stamp, _, mac = token.partition(".")
    if not stamp.isdigit():
        return False
    expected = hmac.new(_signing_key(password), stamp.encode("ascii"),
                        hashlib.sha256).hexdigest()
    if not hmac.compare_digest(mac, expected):
        return False
    return int(stamp) > time.time()


# ---------------------------------------------------------------------------
# Credentials
# ---------------------------------------------------------------------------

@dataclass
class CredentialStore:
    """Integration credentials the App lists, activates and removes.

    `value` is secret. It is written to a 0600 file and never included in a log
    line; callers that render it must be deliberate about it.
    """

    directory: Optional[str] = None
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    @property
    def path(self) -> str:
        return os.path.join(_state_dir(self.directory), "credentials.json")

    def _load(self) -> List[Dict[str, Any]]:
        data = _read_json(self.path, [])
        return [entry for entry in (data or []) if isinstance(entry, dict)]

    def _save(self, entries: List[Dict[str, Any]]) -> None:
        _write_json(self.path, entries)

    def list(self) -> List[Dict[str, Any]]:
        return self._load()

    def create(self, integration_id: str, label: str, value: Any,
               credential_id: Optional[str] = None,
               activate: bool = True) -> Dict[str, Any]:
        entry = {
            "id": credential_id or f"cred_{secrets.token_hex(8)}",
            "integrationID": integration_id,
            "label": label or integration_id,
            "active": False,
            "value": value,
        }
        with self._lock:
            entries = self._load()
            if any(e.get("id") == entry["id"] for e in entries):
                raise ValueError(f"credential {entry['id']} already exists")
            if activate or not any(e.get("integrationID") == integration_id
                                   for e in entries):
                entry["active"] = True
                for other in entries:
                    if other.get("integrationID") == integration_id:
                        other["active"] = False
            entries.append(entry)
            self._save(entries)
        return entry

    def activate(self, credential_id: str) -> bool:
        with self._lock:
            entries = self._load()
            target = next((e for e in entries if e.get("id") == credential_id), None)
            if target is None:
                return False
            for entry in entries:
                if entry.get("integrationID") == target.get("integrationID"):
                    entry["active"] = entry.get("id") == credential_id
            self._save(entries)
        return True

    def remove(self, credential_id: str) -> bool:
        with self._lock:
            entries = self._load()
            kept = [e for e in entries if e.get("id") != credential_id]
            if len(kept) == len(entries):
                return False
            # Removing the active credential promotes another, so the
            # integration is never left with none active but some stored.
            removed = next(e for e in entries if e.get("id") == credential_id)
            if removed.get("active"):
                for entry in kept:
                    if entry.get("integrationID") == removed.get("integrationID"):
                        entry["active"] = True
                        break
            self._save(kept)
        return True

    def update(self, credential_id: str, label: Optional[str] = None,
               value: Any = None) -> Optional[Dict[str, Any]]:
        with self._lock:
            entries = self._load()
            for entry in entries:
                if entry.get("id") != credential_id:
                    continue
                if label is not None:
                    entry["label"] = label
                if value is not None:
                    entry["value"] = value
                self._save(entries)
                return entry
        return None


def resolve_password(explicit: Optional[str] = None,
                     state_dir: Optional[str] = None) -> Optional[str]:
    """The server password, from a flag, the environment, or the stored file.

    Storing it is what lets the service start without a flag, which is what a
    background service needs.
    """
    if explicit:
        return explicit
    from_env = os.environ.get("AGY_CONNECTOR_PASSWORD")
    if from_env:
        return from_env
    data = _read_json(os.path.join(_state_dir(state_dir), "server.json"), {})
    password = (data or {}).get("password")
    return password or None


def store_password(password: str, state_dir: Optional[str] = None,
                   host: Optional[str] = None, port: Optional[int] = None) -> str:
    """Persist the password (and last bind address) for service restarts."""
    path = os.path.join(_state_dir(state_dir), "server.json")
    data = _read_json(path, {}) or {}
    data["password"] = password
    if host:
        data["host"] = host
    if port:
        data["port"] = port
    _write_json(path, data)
    return path


def stored_endpoint(state_dir: Optional[str] = None) -> tuple:
    """The last bind address, so a service start needs no flags.

    Returns `(host, port)`, either of which may be None when nothing was
    stored yet; the caller decides its own defaults.
    """
    data = _read_json(os.path.join(_state_dir(state_dir), "server.json"), {}) or {}
    host = data.get("host") or None
    port = data.get("port")
    try:
        port = int(port) if port is not None else None
    except (TypeError, ValueError):
        port = None
    return host, port
