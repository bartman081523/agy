"""UNIX-socket PTY bridge between `agy-connector` and live `agy-full` TUIs.

When a user has a conversation open in `agy-full` (via `quota_guard.py`),
spawning a separate `agy --conversation <id> --print` process races against
the TUI's active SQLite WAL (`TRAJ_STORAGE_V1_INVARIANT`) and prevents the
running TUI from displaying new turns.

Instead, each interactive `quota_guard.py` session exposes a local `0600`
UNIX-domain socket keyed by its active conversation UUID. When `agy-connector`
receives a prompt for an open conversation, it forwards the prompt straight
into the TUI's PTY via bracketed paste + CR; otherwise it falls back to
headless `agy --print`.
"""
from __future__ import annotations

import json
import os
import re
import socket
import threading
import time
from typing import Any, Callable, Dict, Optional, Tuple

_UUID_PATTERN = r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
_LOG_CID_RE = re.compile(
    r"(?:Resuming conversation|Streaming conversation|"
    r"Starting conversation update stream for|Created conversation)\s+"
    rf"({_UUID_PATTERN})"
)


def tui_dir(directory: Optional[str] = None) -> str:
    """Directory holding per-conversation TUI control sockets."""
    if directory:
        return directory
    override = os.environ.get("AGY_TUI_DIR")
    if override:
        return override
    return os.path.expanduser("~/.gemini/antigravity-cli/connector/tui")


def socket_path(conversation_id: str, directory: Optional[str] = None) -> str:
    """Return the UNIX socket path for *conversation_id*."""
    safe = os.path.basename(conversation_id.strip())
    return os.path.join(tui_dir(directory), f"{safe}.sock")


def extract_conversation_id_from_log_line(line: str) -> Optional[str]:
    """Extract a conversation UUID from an Antigravity CLI log line."""
    match = _LOG_CID_RE.search(line)
    return match.group(1) if match else None


def scan_log_for_cid(log_path: str, offset: int = 0) -> Tuple[Optional[str], int]:
    """Read new bytes from *log_path* and return `(latest_cid, new_offset)`."""
    if not log_path or not os.path.exists(log_path):
        return None, offset
    try:
        size = os.path.getsize(log_path)
        if size < offset:
            offset = 0
        if size == offset:
            return None, offset
        with open(log_path, "r", encoding="utf-8", errors="ignore") as handle:
            handle.seek(offset)
            chunk = handle.read()
            new_offset = handle.tell()
    except OSError:
        return None, offset

    latest: Optional[str] = None
    for line in chunk.splitlines():
        found = extract_conversation_id_from_log_line(line)
        if found:
            latest = found
    return latest, new_offset


def write_pty_prompt(
    master_fd: int,
    text: str,
    writer: Optional[Callable[[int, bytes], int]] = None,
    submit_delay: float = 0.05,
) -> None:
    """Inject *text* into Bubbletea/readline PTY using bracketed paste + CR."""
    write_fn = writer or os.write
    # Strip any bracketed-paste terminators / NULs so user text cannot break
    # out of the paste envelope prematurely.
    cleaned = (
        text.replace("\x00", "")
        .replace("\x1b[200~", "")
        .replace("\x1b[201~", "")
        .replace("\r\n", "\n")
    )
    payload = b"\x1b[200~" + cleaned.encode("utf-8", errors="replace") + b"\x1b[201~"
    write_fn(master_fd, payload)
    if submit_delay > 0:
        time.sleep(submit_delay)
    write_fn(master_fd, b"\r")


def _strip_escape_sequences(raw: bytes) -> List[bytes]:
    """Split a PTY stdin chunk into logical tokens, dropping CSI/SS3/OSC control sequences."""
    tokens: List[bytes] = []
    i = 0
    n = len(raw)
    while i < n:
        b = raw[i]
        if b == 0x1B:
            if raw[i:i + 6] == b"\x1b[200~":
                tokens.append(b"\x1b[200~")
                i += 6
                continue
            if raw[i:i + 6] == b"\x1b[201~":
                tokens.append(b"\x1b[201~")
                i += 6
                continue
            if i + 1 < n and raw[i + 1] == ord("["):
                # CSI sequence: consume until final byte 0x40..0x7E
                j = i + 2
                while j < n and not (0x40 <= raw[j] <= 0x7E):
                    j += 1
                seq = raw[i:min(j + 1, n)]
                if seq in (b"\x1b[13;2u", b"\x1b[13;5u", b"\x1b[13;3u"):
                    tokens.append(b"\n")
                i = min(j + 1, n)
                continue
            if i + 1 < n and raw[i + 1] == ord("O"):
                i = min(i + 3, n)
                continue
            if i + 1 < n and raw[i + 1] in (13, 10):
                # Alt+Enter inserts a newline without submitting.
                tokens.append(b"\n")
                i += 2
                continue
            if i + 1 < n:
                i += 2
                continue
            i += 1
            continue
        # Preserve contiguous non-escape spans or individual control bytes.
        if b < 0x20 or b == 0x7F:
            tokens.append(raw[i:i + 1])
            i += 1
            continue
        j = i + 1
        while j < n and raw[j] != 0x1B and raw[j] >= 0x20 and raw[j] != 0x7F:
            j += 1
        tokens.append(raw[i:j])
        i = j
    return tokens


class TuiDraftBuffer:
    """Tracks the user's unsent terminal input draft across PTY stdin chunks."""

    def __init__(self, max_chars: int = 8192) -> None:
        self._chars: List[str] = []
        self._utf8_pending = bytearray()
        self._in_paste = False
        self._max_chars = max_chars

    def clear(self) -> None:
        self._chars.clear()
        self._utf8_pending.clear()
        self._in_paste = False

    def text(self) -> str:
        return "".join(self._chars)

    def feed(self, data: bytes) -> None:
        if not data:
            return
        for tok in _strip_escape_sequences(data):
            if tok == b"\x1b[200~":
                self._in_paste = True
                continue
            if tok == b"\x1b[201~":
                self._in_paste = False
                continue
            if len(tok) == 1 and not self._in_paste:
                b = tok[0]
                if b == 13:  # \r submits the TUI prompt
                    self.clear()
                    continue
                if b == 10:  # Ctrl+J / LF inserts newline
                    if len(self._chars) < self._max_chars:
                        self._chars.append("\n")
                    continue
                if b in (127, 8):  # Backspace
                    self._utf8_pending.clear()
                    if self._chars:
                        self._chars.pop()
                    continue
                if b in (21, 3, 24):  # Ctrl+U (kill line) or Ctrl+C / Ctrl+X
                    self._utf8_pending.clear()
                    if b == 21 and "\n" in self._chars:
                        # Kill back to start of current line only.
                        raw_str = "".join(self._chars)
                        prefix, _, _ = raw_str.rpartition("\n")
                        self._chars = list(prefix + "\n")
                    else:
                        self._chars.clear()
                    continue
                if b == 23:  # Ctrl+W (delete word backward)
                    self._utf8_pending.clear()
                    while self._chars and self._chars[-1] in (" ", "\t"):
                        self._chars.pop()
                    while self._chars and self._chars[-1] not in (" ", "\t", "\n"):
                        self._chars.pop()
                    continue
                if b < 0x20:
                    continue
            # Printable UTF-8 text (or pasted newlines)
            self._utf8_pending.extend(tok)
            decoded = self._decode_complete_utf8()
            for ch in decoded:
                if ch == "\r":
                    if self._in_paste and len(self._chars) < self._max_chars:
                        self._chars.append("\n")
                    else:
                        self.clear()
                        break
                elif ch == "\n" or ch == "\t" or ord(ch) >= 0x20:
                    if len(self._chars) < self._max_chars:
                        self._chars.append(ch)

    def _decode_complete_utf8(self) -> str:
        raw = bytes(self._utf8_pending)
        if not raw:
            return ""
        # Check trailing incomplete multi-byte UTF-8 sequence (at most 3 bytes).
        cut = len(raw)
        for back in range(1, min(4, len(raw)) + 1):
            lead = raw[-back]
            if (lead & 0xC0) == 0xC0:
                expected = 2 if (lead & 0xE0) == 0xC0 else (3 if (lead & 0xF0) == 0xE0 else 4)
                if back < expected:
                    cut = len(raw) - back
                break
            elif (lead & 0x80) == 0:
                break
        complete = raw[:cut]
        self._utf8_pending = bytearray(raw[cut:])
        return complete.decode("utf-8", errors="replace")


def inject_isolated_prompt(
    master_fd: int,
    text: str,
    draft: Optional[TuiDraftBuffer] = None,
    writer: Optional[Callable[[int, bytes], int]] = None,
    submit_delay: float = 0.05,
    clear_delay: float = 0.02,
    restore_delay: float = 0.08,
) -> str:
    """Clear any active terminal draft, submit *text*, then restore the saved draft.

    Returns the saved terminal draft that was isolated and restored.
    """
    write_fn = writer or os.write
    saved = draft.text() if draft is not None else ""
    if saved:
        line_count = saved.count("\n") + 1
        clear_seq = b"\x05\x15\x0b" + (b"\x7f\x05\x15\x0b" * max(0, line_count - 1))
        write_fn(master_fd, clear_seq)
        if clear_delay > 0:
            time.sleep(clear_delay)
    write_pty_prompt(master_fd, text, writer=write_fn, submit_delay=submit_delay)
    if saved:
        if restore_delay > 0:
            time.sleep(restore_delay)
        cleaned_saved = (
            saved.replace("\x00", "")
            .replace("\x1b[200~", "")
            .replace("\x1b[201~", "")
        )
        write_fn(
            master_fd,
            b"\x1b[200~" + cleaned_saved.encode("utf-8", errors="replace") + b"\x1b[201~",
        )
    return saved


def _request(
    sock_path: str,
    payload: Dict[str, Any],
    timeout: float = 1.0,
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    if not sock_path or not os.path.exists(sock_path):
        return None, "not_found"
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    client.settimeout(timeout)
    try:
        client.connect(sock_path)
        client.sendall((json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8"))
        buf = bytearray()
        while len(buf) < 65536:
            chunk = client.recv(4096)
            if not chunk:
                break
            buf.extend(chunk)
            if b"\n" in chunk:
                break
        line = bytes(buf).split(b"\n", 1)[0].decode("utf-8", errors="replace").strip()
        if not line:
            return None, "empty_response"
        return json.loads(line), None
    except ConnectionRefusedError:
        try:
            os.unlink(sock_path)
        except OSError:
            pass
        return None, "connection_refused"
    except FileNotFoundError:
        return None, "not_found"
    except Exception as exc:
        return None, f"{type(exc).__name__}: {exc}"
    finally:
        try:
            client.close()
        except OSError:
            pass


def ping_tui(
    conversation_id: str,
    directory: Optional[str] = None,
    timeout: float = 0.35,
) -> Optional[Dict[str, Any]]:
    """Return status dict from a live `agy-full` TUI socket, or None."""
    resp, _ = _request(socket_path(conversation_id, directory), {"op": "ping"}, timeout=timeout)
    if resp and resp.get("ok"):
        return resp
    return None


def has_live_tui(
    conversation_id: str,
    directory: Optional[str] = None,
    timeout: float = 0.35,
) -> bool:
    """Return True if an active `agy-full` TUI responds on the conversation socket."""
    return ping_tui(conversation_id, directory=directory, timeout=timeout) is not None


def interrupt_tui(
    conversation_id: str,
    directory: Optional[str] = None,
    timeout: float = 1.0,
) -> Tuple[bool, Optional[str]]:
    """Send Escape (`\\x1b`) to a live `agy-full` TUI to cancel an active turn."""
    resp, err = _request(
        socket_path(conversation_id, directory),
        {"op": "interrupt"},
        timeout=timeout,
    )
    if err is not None:
        return False, err
    if not resp or not resp.get("ok"):
        return False, (resp or {}).get("error") or "tui_rejected"
    return True, None


def send_tui_prompt(
    conversation_id: str,
    text: str,
    directory: Optional[str] = None,
    timeout: float = 1.5,
) -> Tuple[bool, Optional[str]]:
    """Send *text* to a live `agy-full` TUI for *conversation_id*."""
    resp, err = _request(
        socket_path(conversation_id, directory),
        {"op": "prompt", "text": text},
        timeout=timeout,
    )
    if err is not None:
        return False, err
    if not resp or not resp.get("ok"):
        return False, (resp or {}).get("error") or "tui_rejected"
    return True, None


class TuiControlServer:
    """Listens on `<tui_dir>/<cid>.sock` and forwards prompts into *master_fd*."""

    def __init__(
        self,
        master_fd: int,
        cid: Optional[str] = None,
        directory: Optional[str] = None,
        process_alive: Optional[Callable[[], bool]] = None,
        writer: Optional[Callable[[int, bytes], int]] = None,
        submit_delay: float = 0.05,
        clear_delay: float = 0.02,
        restore_delay: float = 0.08,
    ) -> None:
        self._master_fd = master_fd
        self._directory = directory
        self._process_alive = process_alive or (lambda: True)
        self._writer = writer
        self._submit_delay = submit_delay
        self._clear_delay = clear_delay
        self._restore_delay = restore_delay
        self._lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._draft = TuiDraftBuffer()
        self._stop = threading.Event()
        self._cid: Optional[str] = None
        self._sock: Optional[socket.socket] = None
        self._sock_path: Optional[str] = None
        self._thread: Optional[threading.Thread] = None
        self._last_pty_output_ts: float = 0.0
        if cid:
            self.set_cid(cid)

    def note_pty_output(self) -> None:
        """Record timestamp of recent PTY output from the hosted `agy` child process."""
        self._last_pty_output_ts = time.monotonic()

    def write_user_bytes(self, data: bytes) -> None:
        """Forward user terminal stdin bytes to PTY while tracking unsent draft state."""
        write_fn = self._writer or os.write
        with self._write_lock:
            self._draft.feed(data)
            write_fn(self._master_fd, data)

    def clear_draft(self) -> None:
        """Reset tracked terminal draft (e.g. after intercepting `/login`)."""
        with self._write_lock:
            self._draft.clear()

    def draft_text(self) -> str:
        with self._write_lock:
            return self._draft.text()

    @property
    def cid(self) -> Optional[str]:
        return self._cid

    def set_cid(self, cid: Optional[str]) -> None:
        if not cid:
            return
        with self._lock:
            if cid == self._cid and self._sock is not None:
                return
            self._close_socket_locked()
            self._cid = cid
            dest_dir = tui_dir(self._directory)
            os.makedirs(dest_dir, mode=0o700, exist_ok=True)
            path = socket_path(cid, dest_dir)
            if os.path.exists(path):
                try:
                    os.unlink(path)
                except OSError:
                    pass
            srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            srv.bind(path)
            try:
                os.chmod(path, 0o600)
            except OSError:
                pass
            srv.listen(8)
            srv.settimeout(0.25)
            self._sock = srv
            self._sock_path = path
            if self._thread is None or not self._thread.is_alive():
                self._stop.clear()
                self._thread = threading.Thread(
                    target=self._serve_loop,
                    daemon=True,
                    name="AgyTuiControl",
                )
                self._thread.start()

    def _serve_loop(self) -> None:
        while not self._stop.is_set():
            with self._lock:
                srv = self._sock
            if srv is None:
                time.sleep(0.1)
                continue
            try:
                conn, _ = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                if self._stop.is_set():
                    break
                time.sleep(0.05)
                continue
            try:
                self._handle_conn(conn)
            finally:
                try:
                    conn.close()
                except OSError:
                    pass

    def _handle_conn(self, conn: socket.socket) -> None:
        conn.settimeout(2.0)
        buf = bytearray()
        while len(buf) < 1024 * 1024:
            chunk = conn.recv(4096)
            if not chunk:
                break
            buf.extend(chunk)
            if b"\n" in chunk:
                break
        line = bytes(buf).split(b"\n", 1)[0].decode("utf-8", errors="replace").strip()
        try:
            req = json.loads(line) if line else {}
        except Exception:
            req = {}
        op = req.get("op")
        if op == "ping":
            last_ts = self._last_pty_output_ts
            age_ms = int((time.monotonic() - last_ts) * 1000) if last_ts > 0 else None
            resp: Dict[str, Any] = {
                "ok": bool(self._process_alive()),
                "cid": self._cid,
                "pid": os.getpid(),
                "last_pty_output_ms": age_ms,
                "pty_busy": age_ms is not None and age_ms < 2500,
            }
        elif op == "interrupt":
            if not self._process_alive():
                resp = {"ok": False, "error": "process_exited"}
            else:
                write_fn = self._writer or os.write
                try:
                    with self._write_lock:
                        write_fn(self._master_fd, b"\x1b")
                    resp = {
                        "ok": True,
                        "cid": self._cid,
                        "pid": os.getpid(),
                        "signal": "escape",
                    }
                except OSError as exc:
                    resp = {"ok": False, "error": f"pty_write_failed: {exc}"}
        elif op == "prompt":
            text = (req.get("text") or "").strip()
            if not text:
                resp = {"ok": False, "error": "empty_prompt"}
            elif not self._process_alive():
                resp = {"ok": False, "error": "process_exited"}
            else:
                try:
                    with self._write_lock:
                        restored = inject_isolated_prompt(
                            self._master_fd,
                            text,
                            draft=self._draft,
                            writer=self._writer,
                            submit_delay=self._submit_delay,
                            clear_delay=self._clear_delay,
                            restore_delay=self._restore_delay,
                        )
                    resp = {
                        "ok": True,
                        "cid": self._cid,
                        "pid": os.getpid(),
                        "draft_isolated": bool(restored),
                    }
                except OSError as exc:
                    resp = {"ok": False, "error": f"pty_write_failed: {exc}"}
        else:
            resp = {"ok": False, "error": f"unknown_op: {op}"}
        conn.sendall((json.dumps(resp, ensure_ascii=False) + "\n").encode("utf-8"))

    def _close_socket_locked(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
        if self._sock_path and os.path.exists(self._sock_path):
            try:
                os.unlink(self._sock_path)
            except OSError:
                pass
        self._sock_path = None

    def close(self) -> None:
        self._stop.set()
        with self._lock:
            self._close_socket_locked()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=1.0)
