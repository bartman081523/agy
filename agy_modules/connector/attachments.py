"""Prompt attachments for the OpenCode-App connector.

One place owns everything an attachment needs:

* **Ingest** — ``POST /api/session/<id>/prompt`` carries `files` entries
  (`data:…` URLs, `media:<sha256>` refs and `file://` URIs) plus
  `metadata.attachments` path references.  Every inline payload is decoded,
  validated (20 MiB limit like the reference server), MIME-detected and
  deduplicated into a content-addressed blob store under the connector state
  directory.
* **Execution** — inline files are materialized once per prompt into
  ``<state>/attachments/materialized/<hash>/`` so `agy --print` (with
  ``--add-dir``) and the TUI bridge receive stable absolute paths in the
  effective prompt (`model_text`).  The App-visible prompt text stays exactly
  what the App sent (`text`), so chips/quote/page rendering is untouched.
* **Transcript** — prompt records map the client `msg_id` to UI text,
  metadata and lightweight file descriptors; the transcript rebuild attaches
  base64 `files` payloads from the blob store (inline `data` + `mime` + `name`
  + `bytes`), which the Android client decodes into images, Pasted Text cards
  and file chips without needing a media route.
* **Persistence** — blobs and records live outside ``connector-meta.json``
  (which is rewritten frequently and must stay small) and survive restarts.
"""
from __future__ import annotations

import base64
from collections import OrderedDict
from dataclasses import dataclass
import hashlib
import json
import mimetypes
import os
from pathlib import Path
import re
import tempfile
import threading
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, unquote, unquote_to_bytes, urlparse

from .meta_store import _read_json_file, _write_json_file

MAX_ATTACHMENT_BYTES = 20 * 1024 * 1024
# Several inline attachments can ride one prompt; base64 inflates by 4/3.
MAX_PROMPT_BODY_BYTES = 128 * 1024 * 1024
MAX_UPLOAD_BYTES = 512 * 1024 * 1024

_BASE64_CACHE_MAX_BYTES = 96 * 1024 * 1024
_BASE64_CACHE_MAX_ENTRIES = 32

_MIME_EXTENSIONS: Dict[str, str] = {
    "image/png": ".png",
    "image/jpeg": ".jpg",
    "image/gif": ".gif",
    "image/webp": ".webp",
    "image/bmp": ".bmp",
    "image/heic": ".heic",
    "image/heif": ".heif",
    "application/pdf": ".pdf",
    "text/plain": ".txt",
    "text/markdown": ".md",
    "application/json": ".json",
    "audio/mpeg": ".mp3",
    "audio/mp4": ".m4a",
    "audio/ogg": ".ogg",
    "audio/wav": ".wav",
    "video/mp4": ".mp4",
    "video/quicktime": ".mov",
    "video/webm": ".webm",
}

_EXT_MIMES: Dict[str, str] = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".gif": "image/gif",
    ".webp": "image/webp",
    ".bmp": "image/bmp",
    ".heic": "image/heic",
    ".heif": "image/heif",
    ".pdf": "application/pdf",
    ".txt": "text/plain",
    ".md": "text/markdown",
    ".json": "application/json",
    ".mp3": "audio/mpeg",
    ".m4a": "audio/mp4",
    ".ogg": "audio/ogg",
    ".wav": "audio/wav",
    ".mp4": "video/mp4",
    ".mov": "video/quicktime",
    ".webm": "video/webm",
}


class AttachmentError(ValueError):
    """Invalid or missing attachment payload (maps to HTTP 400)."""


def detect_mime(data: bytes, declared: str = "", name: str = "") -> str:
    """Pick a MIME type: magic bytes first, then declared type / extension."""
    head = data[:64]
    magic = ""
    if head.startswith(b"\x89PNG\r\n\x1a\n"):
        magic = "image/png"
    elif head.startswith(b"\xff\xd8\xff"):
        magic = "image/jpeg"
    elif head.startswith((b"GIF87a", b"GIF89a")):
        magic = "image/gif"
    elif head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        magic = "image/webp"
    elif head[:4] == b"RIFF" and head[8:12] == b"WAVE":
        magic = "audio/wav"
    elif head.startswith(b"%PDF-"):
        magic = "application/pdf"
    elif len(head) >= 12 and head[4:8] == b"ftyp":
        brand = head[8:12]
        magic = "video/quicktime" if brand == b"qt  " else "video/mp4"
    elif head.startswith(b"\x1a\x45\xdf\xa3"):
        # EBML container: WebM is the common browser-playable video form.
        magic = "video/webm"
    elif head.startswith(b"OggS"):
        magic = "video/ogg" if b"theora" in head else "audio/ogg"
    elif head.startswith(b"ID3") or head[:2] in (b"\xff\xfb", b"\xff\xf3", b"\xff\xf2"):
        magic = "audio/mpeg"
    elif head.startswith(b"fLaC"):
        magic = "audio/flac"
    if magic:
        return magic
    declared = (declared or "").split(";", 1)[0].strip().lower()
    if declared and declared != "application/octet-stream":
        return declared
    ext = os.path.splitext(name or "")[1].lower()
    if ext in _EXT_MIMES:
        return _EXT_MIMES[ext]
    guessed, _ = mimetypes.guess_type(name or "")
    if guessed:
        return guessed
    return "application/octet-stream"


def _extension_for(mime: str, name: str = "") -> str:
    ext = os.path.splitext(name or "")[1]
    if ext and len(ext) <= 12:
        return ext
    normalized = (mime or "").split(";", 1)[0].strip().lower()
    if normalized in _MIME_EXTENSIONS:
        return _MIME_EXTENSIONS[normalized]
    guessed = mimetypes.guess_extension(normalized) if normalized else None
    return guessed or ".bin"


def _default_name(mime: str) -> str:
    normalized = (mime or "").split(";", 1)[0].strip().lower()
    ext = _MIME_EXTENSIONS.get(normalized) or ".bin"
    if normalized.startswith("image/"):
        return "image" + ext
    if normalized == "application/pdf":
        return "attachment" + ext
    if normalized == "text/plain":
        return "attachment" + ext
    return "attachment" + ext


def sanitize_filename(name: str, fallback: str = "attachment.bin") -> str:
    """Keep a readable basename; strip path separators and control chars."""
    raw = (name or "").replace("\\", "/").split("/")[-1]
    raw = "".join(ch if (ch.isprintable() and ch not in '/:*?"<>|') else "_" for ch in raw)
    raw = raw.strip(" .")
    while ".." in raw:
        raw = raw.replace("..", ".")
    if not raw:
        raw = fallback
    if len(raw) > 120:
        stem, ext = os.path.splitext(raw)
        raw = stem[: max(1, 120 - len(ext))] + ext
    return raw


def _decode_base64(payload: str) -> bytes:
    cleaned = "".join(payload.split())
    if len(cleaned) % 4 != 0:
        raise AttachmentError("Invalid base64 attachment data")
    try:
        return base64.b64decode(cleaned, validate=True)
    except Exception:
        raise AttachmentError("Invalid base64 attachment data")


def _parse_data_uri(uri: str) -> Tuple[str, bytes]:
    comma = uri.find(",")
    if comma < 0:
        raise AttachmentError("Invalid data URL attachment")
    meta = uri[5:comma]
    payload = uri[comma + 1:]
    parts = [part.strip() for part in meta.split(";")]
    is_base64 = any(part.lower() == "base64" for part in parts[1:])
    declared = parts[0].lower() if parts and parts[0] else ""
    if is_base64:
        data = _decode_base64(payload)
    else:
        data = unquote_to_bytes(payload)
    return declared, data


def _file_uri_path(uri: str) -> Tuple[str, Dict[str, List[str]]]:
    parsed = urlparse(uri)
    if parsed.scheme != "file":
        raise AttachmentError(f"Unsupported attachment URI: {uri[:120]}")
    if parsed.netloc and parsed.netloc not in ("localhost",):
        raise AttachmentError(f"Invalid file URI: {uri[:120]}")
    return unquote(parsed.path), parse_qs(parsed.query)


@dataclass
class _ParsedFile:
    data: bytes
    mime: str
    name: str
    mention: Optional[Any] = None
    origin_path: Optional[str] = None


@dataclass
class PreparedPrompt:
    text: str
    metadata: Optional[Dict[str, Any]]
    model_text: str
    files_payload: List[Dict[str, Any]]
    record_files: List[Dict[str, Any]]
    materialized_dir: Optional[str]
    materialized_in_workspace: bool
    has_content: bool


class AttachmentStore:
    """Content-addressed blob store + lightweight prompt records."""

    def __init__(self, directory: Path) -> None:
        self.directory = Path(directory) / "attachments"
        self.blob_dir = self.directory / "blobs"
        self.materialized_root = self.directory / "materialized"
        self.records_path = self.directory / "prompt-records.json"
        self._lock = threading.RLock()
        self._records: Dict[str, Dict[str, Any]] = {}
        loaded = _read_json_file(self.records_path, {"version": 1, "records": {}})
        records = loaded.get("records") if isinstance(loaded, dict) else None
        if isinstance(records, dict):
            self._records = {
                str(k): v for k, v in records.items() if isinstance(v, dict)
            }
        self._b64_cache: "OrderedDict[str, str]" = OrderedDict()
        self._b64_cache_bytes = 0
        self.revision = 0

    # -- blobs ------------------------------------------------------------
    def _blob_path(self, sha: str) -> Path:
        if not re.match(r"^[0-9a-f]{64}$", sha or ""):
            raise AttachmentError("Invalid blob hash")
        return self.blob_dir / sha

    def put_blob(self, data: bytes) -> str:
        sha = hashlib.sha256(data).hexdigest()
        self.blob_dir.mkdir(parents=True, exist_ok=True)
        target = self.blob_dir / sha
        if not target.is_file():
            fd, tmp_name = tempfile.mkstemp(prefix=".tmp-", dir=str(self.blob_dir))
            try:
                with os.fdopen(fd, "wb") as handle:
                    handle.write(data)
                os.chmod(tmp_name, 0o600)
                os.replace(tmp_name, target)
            except Exception:
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass
                raise
        self._cache_base64(sha, base64.b64encode(data).decode("ascii"))
        return sha

    def read_blob(self, sha: str) -> Optional[bytes]:
        try:
            path = self._blob_path(sha)
        except AttachmentError:
            return None
        try:
            return path.read_bytes()
        except OSError:
            return None

    def _cache_base64(self, sha: str, encoded: str) -> None:
        size = len(encoded)
        if size > _BASE64_CACHE_MAX_BYTES:
            return
        with self._lock:
            old = self._b64_cache.pop(sha, None)
            if old is not None:
                self._b64_cache_bytes -= len(old)
            self._b64_cache[sha] = encoded
            self._b64_cache_bytes += size
            while (
                len(self._b64_cache) > _BASE64_CACHE_MAX_ENTRIES
                or self._b64_cache_bytes > _BASE64_CACHE_MAX_BYTES
            ):
                _, evicted = self._b64_cache.popitem(last=False)
                self._b64_cache_bytes -= len(evicted)

    def base64_of(self, sha: str) -> Optional[str]:
        with self._lock:
            cached = self._b64_cache.get(sha)
            if cached is not None:
                self._b64_cache.move_to_end(sha)
                return cached
        data = self.read_blob(sha)
        if data is None:
            return None
        encoded = base64.b64encode(data).decode("ascii")
        self._cache_base64(sha, encoded)
        return encoded

    # -- records ----------------------------------------------------------
    def _save_records_locked(self) -> None:
        _write_json_file(self.records_path, {"version": 1, "records": self._records})

    def save_record(self, msg_id: str, record: Dict[str, Any]) -> None:
        with self._lock:
            stored = dict(record)
            stored["id"] = msg_id
            self._records[msg_id] = stored
            self.revision += 1
            self._save_records_locked()

    def get_record(self, msg_id: str) -> Optional[Dict[str, Any]]:
        if not msg_id:
            return None
        with self._lock:
            rec = self._records.get(msg_id)
            return dict(rec) if isinstance(rec, dict) else None

    def forget_record(self, msg_id: str) -> None:
        with self._lock:
            if msg_id in self._records:
                self._records.pop(msg_id, None)
                self.revision += 1
                self._save_records_locked()

    def transcript_files(self, record: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """`files` array for Session.Message.User / inbox payloads (inline data)."""
        if not record:
            return []
        out: List[Dict[str, Any]] = []
        for item in record.get("files") or []:
            if not isinstance(item, dict):
                continue
            sha = str(item.get("sha") or "")
            encoded = self.base64_of(sha) if sha else None
            if encoded is None:
                continue
            entry: Dict[str, Any] = {
                "data": encoded,
                "mime": str(item.get("mime") or "application/octet-stream"),
                "name": str(item.get("name") or "attachment"),
                "bytes": int(item.get("bytes") or 0),
            }
            mention = item.get("mention")
            if mention is not None:
                entry["mention"] = mention
            out.append(entry)
        return out

    def user_message_fields(
        self, msg_id: str
    ) -> Optional[Tuple[str, Optional[Dict[str, Any]], List[Dict[str, Any]]]]:
        """`(text, metadata, files)` for a prompt record, or None."""
        rec = self.get_record(msg_id)
        if rec is None:
            return None
        metadata = rec.get("metadata")
        return (
            str(rec.get("text") or ""),
            dict(metadata) if isinstance(metadata, dict) else None,
            self.transcript_files(rec),
        )

    def add_dirs_for_record(self, msg_id: Optional[str]) -> List[str]:
        if not msg_id:
            return []
        rec = self.get_record(msg_id)
        if not rec or rec.get("materialized_in_workspace"):
            return []
        directory = rec.get("materialized_dir") if rec else None
        if isinstance(directory, str) and directory and os.path.isdir(directory):
            return [directory]
        return []

    # -- materialization --------------------------------------------------
    def _materialize_dir_for(self, msg_id: str,
                             workspace_dir: Optional[str] = None) -> Tuple[Path, bool]:
        """Choose a directory reachable by `agy`; returns `(dir, inside_workspace)`."""
        safe = hashlib.sha256(str(msg_id or "").encode("utf-8")).hexdigest()[:32]
        if workspace_dir:
            try:
                ws = Path(workspace_dir)
                if ws.is_dir() and os.access(str(ws), os.W_OK):
                    return ws / ".agy-connector-attachments" / safe, True
            except OSError:
                pass
        return self.materialized_root / safe, False

    def _materialize(
        self, msg_id: str, files: List[_ParsedFile],
        workspace_dir: Optional[str] = None,
    ) -> Tuple[Optional[str], bool, Dict[int, str]]:
        """Write inline files to disk; return `(dir, inside_workspace, {index: path})`."""
        targets = {
            idx: item for idx, item in enumerate(files) if item.origin_path is None
        }
        if not targets:
            return None, False, {}
        folder, inside = self._materialize_dir_for(msg_id, workspace_dir)
        folder.mkdir(parents=True, exist_ok=True)
        os.chmod(folder, 0o700)
        used: set[str] = set()
        paths: Dict[int, str] = {}
        for idx, item in targets.items():
            base = sanitize_filename(item.name, _default_name(item.mime))
            if "." not in base:
                base += _extension_for(item.mime, item.name)
            candidate = base
            counter = 2
            stem, ext = os.path.splitext(base)
            while candidate.lower() in used:
                candidate = f"{stem}-{counter}{ext}"
                counter += 1
            used.add(candidate.lower())
            target = folder / candidate
            fd, tmp_name = tempfile.mkstemp(prefix=".tmp-", dir=str(folder))
            try:
                with os.fdopen(fd, "wb") as handle:
                    handle.write(item.data)
                os.chmod(tmp_name, 0o600)
                os.replace(tmp_name, target)
            except Exception:
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass
                raise
            paths[idx] = str(target)
        return str(folder), inside, paths

    # -- prompt preparation ----------------------------------------------
    def prepare_prompt(
        self, body: Dict[str, Any], *, msg_id: str, conversation: str,
        workspace_dir: Optional[str] = None,
    ) -> PreparedPrompt:
        raw_text = body.get("text")
        if raw_text is None:
            ui_text = ""
        elif isinstance(raw_text, str):
            ui_text = raw_text
        else:
            raise AttachmentError("text must be a string")

        metadata = body.get("metadata")
        if metadata is not None and not isinstance(metadata, dict):
            raise AttachmentError("metadata must be an object")
        if isinstance(metadata, dict):
            metadata = json.loads(json.dumps(metadata))

        raw_files = body.get("files")
        if raw_files is None:
            raw_files = []
        if not isinstance(raw_files, list):
            raise AttachmentError("files must be a list")

        parsed: List[_ParsedFile] = []
        for index, entry in enumerate(raw_files):
            if not isinstance(entry, dict):
                raise AttachmentError(f"files[{index}] must be an object")
            uri = entry.get("uri")
            if not isinstance(uri, str) or not uri.strip():
                raise AttachmentError(f"files[{index}].uri is required")
            uri = uri.strip()
            input_name = entry.get("name") if isinstance(entry.get("name"), str) else ""
            mention = entry.get("mention")
            if uri.startswith("data:"):
                declared, data = _parse_data_uri(uri)
                if len(data) > MAX_ATTACHMENT_BYTES:
                    label = input_name or "inline attachment"
                    raise AttachmentError(
                        f"Attachment exceeds the {MAX_ATTACHMENT_BYTES} byte limit: {label}"
                    )
                mime = detect_mime(data, declared, input_name)
                name = input_name or _default_name(mime)
                parsed.append(_ParsedFile(data, mime, name, mention))
            elif uri.startswith("media:"):
                sha = uri[len("media:"):].strip()
                if not re.match(r"^[0-9a-f]{64}$", sha):
                    raise AttachmentError(f"Invalid media reference: {uri}")
                data = self.read_blob(sha)
                if data is None:
                    raise AttachmentError(f"Attachment is no longer stored: {uri}")
                if len(data) > MAX_ATTACHMENT_BYTES:
                    label = input_name or uri
                    raise AttachmentError(
                        f"Attachment exceeds the {MAX_ATTACHMENT_BYTES} byte limit: {label}"
                    )
                mime = detect_mime(data, "", input_name)
                name = input_name or _default_name(mime)
                parsed.append(_ParsedFile(data, mime, name, mention))
            elif uri.startswith("file://"):
                path, query = _file_uri_path(uri)
                if not path:
                    raise AttachmentError(f"Invalid file URI: {uri}")
                if os.path.isdir(path):
                    try:
                        names = sorted(os.listdir(path))
                    except OSError:
                        raise AttachmentError(f"Unable to read attachment: {uri}")
                    entries = [
                        name + (os.sep if os.path.isdir(os.path.join(path, name)) else "")
                        for name in names
                    ]
                    data = "\n".join(entries).encode("utf-8")
                    mime = "text/plain"
                    name = input_name or (os.path.basename(path.rstrip("/")) or "directory")
                    parsed.append(
                        _ParsedFile(data, mime, name, mention, origin_path=path)
                    )
                    continue
                try:
                    size = os.path.getsize(path)
                except OSError:
                    raise AttachmentError(f"Unable to read attachment: {uri}")
                if size > MAX_ATTACHMENT_BYTES:
                    raise AttachmentError(
                        f"Attachment exceeds the {MAX_ATTACHMENT_BYTES} byte limit: {uri}"
                    )
                try:
                    data = Path(path).read_bytes()
                except OSError:
                    raise AttachmentError(f"Unable to read attachment: {uri}")
                name = input_name or os.path.basename(path) or "attachment"
                declared = ""
                mime = detect_mime(data, declared, name)
                if mime == "application/octet-stream":
                    mime = _EXT_MIMES.get(os.path.splitext(name)[1].lower(), mime)
                # Optional line range (`?start=1&end=20`) on plain text files.
                if mime == "text/plain" and (query.get("start") or query.get("end")):
                    try:
                        start = int((query.get("start") or ["1"])[0])
                        end = int((query.get("end") or ["0"])[0])
                        lines = data.decode("utf-8", "replace").split("\n")
                        data = "\n".join(lines[max(0, start - 1):end]).encode("utf-8")
                    except (TypeError, ValueError):
                        pass
                parsed.append(
                    _ParsedFile(data, mime, name, mention, origin_path=path)
                )
            else:
                raise AttachmentError(f"Unsupported attachment URI: {uri[:120]}")

        refs: List[Dict[str, str]] = []
        if isinstance(metadata, dict):
            raw_refs = metadata.get("attachments")
            if isinstance(raw_refs, list):
                for item in raw_refs:
                    if not isinstance(item, dict):
                        continue
                    path = item.get("path")
                    if isinstance(path, str) and path.strip():
                        refs.append({
                            "name": str(item.get("name") or os.path.basename(path)),
                            "mime": str(item.get("mime") or ""),
                            "path": path.strip(),
                        })

        comments = metadata.get("comments") if isinstance(metadata, dict) else None
        page = metadata.get("page") if isinstance(metadata, dict) else None
        has_content = bool(ui_text.strip()) or bool(parsed) or bool(refs) or bool(comments) or bool(page)

        # Persist blobs first; materialization then needs deterministic paths.
        record_files: List[Dict[str, Any]] = []
        for item in parsed:
            sha = self.put_blob(item.data)
            spec: Dict[str, Any] = {
                "sha": sha,
                "mime": item.mime,
                "name": item.name,
                "bytes": len(item.data),
            }
            if item.mention is not None:
                spec["mention"] = item.mention
            record_files.append(spec)

        try:
            materialized_dir, materialized_in_workspace, materialized_paths = self._materialize(
                msg_id, parsed, workspace_dir
            )
        except OSError as exc:
            raise AttachmentError(f"Could not store attachment: {exc}")

        model_lines: List[str] = []
        if ui_text:
            model_lines.append(ui_text)
        existing_text = ui_text
        added_lines: List[str] = []

        def _append_reference(line: str, path_hint: str) -> None:
            if path_hint and path_hint in existing_text:
                return
            if line in added_lines:
                return
            added_lines.append(line)

        has_image = False
        for index, item in enumerate(parsed):
            if item.origin_path is not None:
                path = item.origin_path
                _append_reference(f"Attached file: `{path}`", path)
                continue
            path = materialized_paths.get(index)
            if not path:
                continue
            lowered = item.mime.lower()
            if lowered.startswith("image/"):
                has_image = True
                _append_reference(f"Attached image: `{path}`", path)
            elif lowered == "text/plain":
                _append_reference(f"Attached text file: `{path}`", path)
            else:
                _append_reference(f"Attached file: `{path}`", path)
        for ref in refs:
            _append_reference(f"Attached file: `{ref['path']}`", ref["path"])
        if has_image:
            added_lines.append(
                "Use your file-reading tool to view the attached image before answering."
            )
        if added_lines:
            if model_lines:
                model_text = model_lines[0] + "\n" + "\n".join(added_lines)
            else:
                model_text = "\n".join(added_lines)
        else:
            model_text = ui_text

        record = {
            "conversation": conversation,
            "text": ui_text,
            "metadata": metadata,
            "files": record_files,
            "model_text": model_text,
            "materialized_dir": materialized_dir,
            "materialized_in_workspace": materialized_in_workspace,
        }
        if has_content:
            self.save_record(msg_id, record)
        files_payload = self.transcript_files(record)
        return PreparedPrompt(
            text=ui_text,
            metadata=metadata,
            model_text=model_text,
            files_payload=files_payload,
            record_files=record_files,
            materialized_dir=materialized_dir,
            materialized_in_workspace=materialized_in_workspace,
            has_content=has_content,
        )
