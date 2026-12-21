"""Dynamic account, provider, and model catalog + execution resolver for `agy-connector`.

Exposes safe (non-secret) views of configured Google OAuth accounts, the
OpenCode Go gateway, and their supported models for the OpenCode App bottom
selectors, plus per-run command/env resolution for headless `agy --print`.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

from agy_modules.connector import schema

DEFAULT_ACCOUNTS_PATH = os.path.expanduser("~/.gemini/antigravity-cli/accounts.json")
DEFAULT_QUOTAS_PATH = os.path.expanduser("~/.gemini/antigravity-cli/account_quotas.json")
DEFAULT_SETTINGS_PATH = os.path.expanduser("~/.gemini/antigravity-cli/settings.json")
DEFAULT_GO_BASE_URL = "http://127.0.0.1:8849"
DEFAULT_GO_SETTINGS_TEMPLATE = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "..", "agy-go-settings.json")
)

DEFAULT_GOOGLE_MODELS: List[Tuple[str, str]] = [
    ("gemini-4-hydrogen-medium", "Gemini 4 Hydrogen (Medium)"),
    ("gemini-4-hydrogen-high", "Gemini 4 Hydrogen (High)"),
    ("gemini-4-hydrogen-xhigh", "Gemini 4 Hydrogen (XHigh)"),
    ("gemini-4-hydrogen-low", "Gemini 4 Hydrogen (Low)"),
    ("gemini-2.5-pro", "Gemini 2.5 Pro"),
    ("gemini-2.5-flash", "Gemini 2.5 Flash"),
]

_EXCLUDED_MODEL_SUBSTRINGS = ("embedding", "-decision", "text-embedding")

_GOOGLE_REASONING_LEVELS = ("medium", "high", "xhigh", "low")


def normalize_model_id(model_id: Optional[str], provider_id: Optional[str] = "google") -> str:
    """Map stale/display model labels to canonical provider model IDs."""
    raw = str(model_id or "").strip()
    if not raw or raw == "antigravity":
        return raw
    prov = str(provider_id or "google").strip().lower() or "google"
    if prov not in ("google", ""):
        return raw
    low = raw.lower()
    # Older settings files stored human labels (sometimes for an old model
    # generation). Normalize them to the current canonical Gemini 4 IDs.
    m = re.match(
        r"^gemini\s+(?:3\.8\s+flash|4\s+hydrogen)(?:\s*\((medium|high|xhigh|low)\)|\s+(medium|high|xhigh|low))?$",
        low,
    )
    if m:
        level = (m.group(1) or m.group(2) or "medium").strip()
        return f"gemini-4-hydrogen-{level}"
    m2 = re.match(r"^gemini-3\.8-flash(?:-(medium|high|xhigh|low))?$", low)
    if m2:
        level = (m2.group(1) or "medium")
        return f"gemini-4-hydrogen-{level}"
    return raw


def _is_opencode_go_slot(slot: Dict[str, Any]) -> bool:
    name = str(slot.get("name") or "").lower()
    base_url = str(slot.get("base_url") or "").lower()
    env = slot.get("env") if isinstance(slot.get("env"), dict) else {}
    gemini_url = str(env.get("GOOGLE_GEMINI_BASE_URL") or "").lower()
    return (
        "opencode-go" in name
        or "opencode" in name
        or ":8849" in base_url
        or ":8849" in gemini_url
        or "opencode.ai" in base_url
    )


def _strip_port_suffix(url: str) -> str:
    url = url.strip().rstrip("/")
    if url.endswith("/v1"):
        url = url[:-3]
    elif url.endswith("/v1beta"):
        url = url[:-7]
    return url


def _format_model_name(model_id: str) -> str:
    if model_id.startswith("Gemini ") or " (" in model_id:
        return model_id
    return model_id


def canonical_agent_id(agent_id: Optional[str]) -> str:
    """Strip any trailing live quota badge (e.g. ` (5h 61% · W 90%)`) from an agent id."""
    raw = str(agent_id or "").strip()
    if not raw:
        return ""
    m = re.match(r"^(.+?)\s+\((?:5h\s|verify|no license|no licensed slot|.+?%|.+?·.*)\)$", raw)
    return m.group(1).strip() if m else raw


def _slot_remaining_pct(slot: Dict[str, Any]) -> Optional[float]:
    """Effective remaining quota of a slot: rt_quota.pct, else the lowest bucket pct."""
    rt = slot.get("rt_quota") if isinstance(slot.get("rt_quota"), dict) else {}
    if not rt:
        return None
    pct = rt.get("pct")
    if isinstance(pct, (int, float)):
        return float(pct)
    buckets = [b for b in (rt.get("buckets") or []) if isinstance(b, dict)]
    vals = [float(b["pct"]) for b in buckets if isinstance(b.get("pct"), (int, float))]
    return min(vals) if vals else None


def _format_slot_quota_badge(slot: Dict[str, Any], now_ts: float) -> Tuple[str, str]:
    """Return `(short_badge, long_description)` from non-secret `rt_quota` metadata."""
    rt = slot.get("rt_quota")
    if not isinstance(rt, dict):
        return "", ""
    err = str(rt.get("error") or "").strip().lower()
    details = str(rt.get("details") or "")
    exhausted_until = float(slot.get("exhausted_until") or rt.get("reset_ts") or 0.0)
    buckets = [b for b in (rt.get("buckets") or []) if isinstance(b, dict)]

    if not rt.get("is_licensed", True) and not buckets:
        if "VALIDATION_REQUIRED" in details or "Verify your account" in details:
            return "verify", "Verification required on Google account"
        if err:
            return "no license", f"No active license ({err})"
        return "no license", "No active license"

    if _is_opencode_go_slot(slot):
        by_win: Dict[str, float] = {}
        for b in buckets:
            win = str(b.get("window") or "").lower()
            if win and isinstance(b.get("pct"), (int, float)):
                by_win[win] = float(b["pct"])
        parts: List[str] = []
        if "rolling" in by_win:
            parts.append(f"5h {round(by_win['rolling'])}%")
        if "weekly" in by_win:
            parts.append(f"W {round(by_win['weekly'])}%")
        if "monthly" in by_win:
            parts.append(f"M {round(by_win['monthly'])}%")
        if parts:
            short = " · ".join(parts)
            return short, f"OpenCode Go Quota: {short}"
        if isinstance(rt.get("pct"), (int, float)):
            short = f"{round(float(rt['pct']))}%"
            return short, f"OpenCode Go Quota: {short}"
        return "", ""

    # CloudCode buckets list Gemini Models first (`5h`, `weekly`), then 3P (`5h`, `weekly`).
    five_h = next((b.get("pct") for b in buckets if str(b.get("window") or "").lower() == "5h"), None)
    weekly = next((b.get("pct") for b in buckets if str(b.get("window") or "").lower() == "weekly"), None)
    parts = []
    if isinstance(five_h, (int, float)):
        parts.append(f"5h {round(float(five_h))}%")
    if isinstance(weekly, (int, float)):
        parts.append(f"W {round(float(weekly))}%")
    is_exhausted = exhausted_until > now_ts
    if is_exhausted:
        parts.append("limit")
    if parts:
        short = " · ".join(parts)
        return short, f"Gemini Quota: {short}"
    if isinstance(rt.get("pct"), (int, float)):
        short = f"{round(float(rt['pct']))}%"
        return short, f"Quota: {short}"
    return "", ""


class AccountsCatalog:
    """Cached reader for local Antigravity & OpenCode Go accounts and models."""

    def __init__(
        self,
        accounts_path: Optional[str] = None,
        settings_path: Optional[str] = None,
        go_base_url: Optional[str] = None,
        agy_command: Optional[List[str]] = None,
        enable_live_probes: Optional[bool] = None,
        ttl_seconds: float = 180.0,
        quotas_path: Optional[str] = None,
    ) -> None:
        self.accounts_path = accounts_path if accounts_path is not None else DEFAULT_ACCOUNTS_PATH
        if quotas_path is not None:
            self.quotas_path = quotas_path
        elif accounts_path is None:
            self.quotas_path = DEFAULT_QUOTAS_PATH
        else:
            self.quotas_path = os.path.join(os.path.dirname(self.accounts_path), "account_quotas.json")
        self.settings_path = settings_path if settings_path is not None else DEFAULT_SETTINGS_PATH
        self.go_base_url = go_base_url
        self.agy_command = list(agy_command) if agy_command else ["agy"]
        if enable_live_probes is None:
            enable_live_probes = os.environ.get("AGY_CONNECTOR_LIVE_MODEL_PROBE", "1") == "1"
        self.enable_live_probes = enable_live_probes
        self.ttl_seconds = ttl_seconds
        self._lock = threading.Lock()
        self._google_cache: Optional[Tuple[float, List[Tuple[str, str]]]] = None
        self._go_cache: Optional[Tuple[float, List[Tuple[str, str]]]] = None
        self._probe_started = False
        self._accounts_cache: Optional[Tuple[str, int, int, List[Dict[str, Any]]]] = None
        self._quota_cache: Optional[Tuple[str, int, int, Optional[str], Dict[str, Dict[str, Any]]]] = None
        self._settings_cache: Optional[Tuple[str, int, int, str]] = None

    @staticmethod
    def _file_stamp(path: str) -> Optional[Tuple[int, int]]:
        try:
            st = os.stat(path)
            return (int(st.st_mtime_ns), int(st.st_size))
        except OSError:
            return None

    def _load_accounts_raw(self) -> List[Dict[str, Any]]:
        for candidate in (self.accounts_path,):
            if not candidate or not os.path.exists(candidate):
                continue
            stamp = self._file_stamp(candidate)
            if stamp is not None:
                with self._lock:
                    cached = self._accounts_cache
                    if cached is not None and cached[0] == candidate and cached[1:3] == stamp:
                        return cached[3]
            try:
                with open(candidate, "r", encoding="utf-8") as fh:
                    raw = json.load(fh)
                if isinstance(raw, list):
                    result = [x for x in raw if isinstance(x, dict)]
                elif isinstance(raw, dict):
                    accts = raw.get("accounts")
                    if isinstance(accts, list):
                        result = [x for x in accts if isinstance(x, dict)]
                    else:
                        result = []
                        for k, v in raw.items():
                            if k != "_active" and isinstance(v, dict) and v.get("name"):
                                result.append(v)
                else:
                    result = []
                if stamp is not None:
                    with self._lock:
                        self._accounts_cache = (candidate, stamp[0], stamp[1], result)
                return result
            except Exception:
                return []
        return []

    def _load_quota_map(self) -> Tuple[Optional[str], Dict[str, Dict[str, Any]]]:
        """Return `(active_account_name, {account_name: quota_slot_dict})`."""
        path = self.quotas_path
        if not path or not os.path.exists(path):
            return None, {}
        stamp = self._file_stamp(path)
        if stamp is not None:
            with self._lock:
                cached = self._quota_cache
                if cached is not None and cached[0] == path and cached[1:3] == stamp:
                    return cached[3], cached[4]
        try:
            with open(path, "r", encoding="utf-8") as fh:
                raw = json.load(fh)
        except Exception:
            return None, {}
        if not isinstance(raw, dict):
            return None, {}
        active_idx = raw.get("_active")
        active_name: Optional[str] = None
        by_name: Dict[str, Dict[str, Any]] = {}
        for k, v in raw.items():
            if k == "_active" or not isinstance(v, dict):
                continue
            name = str(v.get("name") or "").strip()
            if not name:
                continue
            by_name[name] = v
            if active_idx is not None and (str(v.get("index")) == str(active_idx) or k == str(active_idx)):
                active_name = name
        if stamp is not None:
            with self._lock:
                self._quota_cache = (path, stamp[0], stamp[1], active_name, by_name)
        return active_name, by_name

    def _auto_quota_badge(
        self,
        accounts: List[Dict[str, Any]],
        active_name: Optional[str],
        quota_map: Dict[str, Dict[str, Any]],
        now_ts: float,
    ) -> Tuple[str, str]:
        if not quota_map:
            return "", "Automatische Account-Rotation nach verbleibendem Quota"
        best_slot: Optional[Dict[str, Any]] = None
        if active_name and active_name in quota_map:
            cand = quota_map[active_name]
            if not _is_opencode_go_slot(cand) and self._slot_eligible(cand, now_ts):
                best_slot = cand
        if best_slot is None:
            scored: List[Tuple[float, Dict[str, Any]]] = []
            for slot in accounts:
                name = str(slot.get("name") or "").strip()
                q_entry = quota_map.get(name, slot)
                if _is_opencode_go_slot(q_entry):
                    continue
                if not self._slot_eligible(q_entry, now_ts):
                    continue
                pct = _slot_remaining_pct(q_entry)
                scored.append((pct if pct is not None else 0.0, q_entry))
            if scored:
                scored.sort(key=lambda pair: pair[0], reverse=True)
                best_slot = scored[0][1]
        if best_slot is None:
            return "no licensed slot", "Kein aktives Google-Konto mit freiem Quota"
        name = str(best_slot.get("name") or "").strip()
        short_name = name.split("@", 1)[0] if "@" in name else name
        badge, _ = _format_slot_quota_badge(best_slot, now_ts)
        if badge:
            first_metric = badge.split(" · ")[0]
            return f"{short_name} · {first_metric}", f"Auto-Rotation aktiv: {name} ({badge})"
        return short_name, f"Auto-Rotation aktiv: {name}"

    def _default_google_model(self) -> str:
        if self.settings_path and os.path.exists(self.settings_path):
            stamp = self._file_stamp(self.settings_path)
            if stamp is not None:
                with self._lock:
                    cached = self._settings_cache
                    if cached is not None and cached[0] == self.settings_path and cached[1:3] == stamp:
                        return cached[3]
            try:
                with open(self.settings_path, "r", encoding="utf-8") as fh:
                    data = json.load(fh)
                if isinstance(data, dict):
                    m = str(data.get("model") or "").strip()
                    if m and m != "antigravity":
                        result = normalize_model_id(m, "google")
                        if stamp is not None:
                            with self._lock:
                                self._settings_cache = (
                                    self.settings_path, stamp[0], stamp[1], result
                                )
                        return result
            except Exception:
                pass
        return DEFAULT_GOOGLE_MODELS[0][0]

    def _probe_google_models_sync(self) -> List[Tuple[str, str]]:
        if not self.enable_live_probes:
            return []
        try:
            proc = subprocess.run(
                self.agy_command + ["models"],
                capture_output=True,
                text=True,
                timeout=4.0,
            )
            if proc.returncode != 0:
                return []
            out: List[Tuple[str, str]] = []
            for raw_line in proc.stdout.splitlines():
                line = raw_line.strip().lstrip("⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏ ").strip()
                if not line or line.lower().startswith("fetching") or "  " not in line:
                    continue
                parts = line.split(None, 1)
                if len(parts) == 2 and parts[0] and parts[1]:
                    mid, label = parts[0].strip(), parts[1].strip()
                    if " " not in mid and not any(bad in mid.lower() for bad in _EXCLUDED_MODEL_SUBSTRINGS):
                        out.append((mid, label))
            return out
        except Exception:
            return []

    def _maybe_warm_google_cache(self) -> None:
        if not self.enable_live_probes:
            return
        with self._lock:
            now = time.monotonic()
            if self._google_cache is not None and (now - self._google_cache[0]) < self.ttl_seconds:
                return
            if self._probe_started:
                return
            self._probe_started = True

        def _bg() -> None:
            try:
                items = self._probe_google_models_sync()
                with self._lock:
                    self._google_cache = (time.monotonic(), items)
            finally:
                with self._lock:
                    self._probe_started = False

        threading.Thread(target=_bg, daemon=True, name="ConnectorGoogleModels").start()

    def _google_models(self) -> List[Tuple[str, str]]:
        seen: Dict[str, str] = {}
        with self._lock:
            cached = self._google_cache[1] if self._google_cache else []
        if not cached:
            self._maybe_warm_google_cache()
        for mid, label in cached:
            norm = normalize_model_id(mid, "google")
            seen[norm] = label
        default_m = self._default_google_model()
        if default_m and default_m not in seen:
            seen[default_m] = _format_model_name(default_m)
        for mid, label in DEFAULT_GOOGLE_MODELS:
            seen.setdefault(mid, label)
        return list(seen.items())

    def _detect_go_base_url(self, accounts: List[Dict[str, Any]]) -> Optional[str]:
        if self.go_base_url is not None:
            return _strip_port_suffix(self.go_base_url) if self.go_base_url else None
        for slot in accounts:
            if _is_opencode_go_slot(slot):
                env = slot.get("env") if isinstance(slot.get("env"), dict) else {}
                raw = str(env.get("GOOGLE_GEMINI_BASE_URL") or slot.get("base_url") or DEFAULT_GO_BASE_URL)
                base = _strip_port_suffix(raw)
                if base:
                    return base
        return None

    def _probe_go_models(self, base_url: Optional[str]) -> List[Tuple[str, str]]:
        if not base_url or not self.enable_live_probes:
            return []
        now = time.monotonic()
        with self._lock:
            if self._go_cache is not None and (now - self._go_cache[0]) < self.ttl_seconds:
                return list(self._go_cache[1])
        url = base_url.rstrip("/") + "/v1beta/models"
        items: List[Tuple[str, str]] = []
        try:
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=1.0) as resp:
                data = json.loads(resp.read().decode("utf-8", errors="replace"))
            for entry in data.get("models") or []:
                if not isinstance(entry, dict):
                    continue
                raw_name = str(entry.get("name") or "").strip()
                mid = raw_name[7:] if raw_name.startswith("models/") else raw_name
                if not mid:
                    continue
                if any(bad in mid.lower() for bad in _EXCLUDED_MODEL_SUBSTRINGS):
                    continue
                label = str(entry.get("displayName") or mid).strip()
                items.append((mid, label))
        except (urllib.error.URLError, TimeoutError, ValueError, OSError):
            pass
        if items:
            with self._lock:
                self._go_cache = (time.monotonic(), list(items))
        return items

    def _go_models(self, accounts: List[Dict[str, Any]]) -> List[Tuple[str, str]]:
        base_url = self._detect_go_base_url(accounts)
        seen: Dict[str, str] = {}
        for mid, label in self._probe_go_models(base_url):
            seen[mid] = label
        for slot in accounts:
            if _is_opencode_go_slot(slot):
                m = str(slot.get("model") or "").strip()
                if m and m not in seen:
                    seen[m] = _format_model_name(m)
        if os.path.exists(DEFAULT_GO_SETTINGS_TEMPLATE):
            try:
                with open(DEFAULT_GO_SETTINGS_TEMPLATE, "r", encoding="utf-8") as fh:
                    gs = json.load(fh)
                cm = ((gs.get("customModelsConfig") or {}).get("customModels")) or {}
                if isinstance(cm, dict):
                    for mid, cfg in cm.items():
                        if mid and isinstance(cfg, dict) and mid not in seen:
                            seen[mid] = str(cfg.get("label") or mid)
                dm = str(gs.get("model") or "").strip()
                if dm and dm not in seen:
                    seen[dm] = _format_model_name(dm)
            except Exception:
                pass
        return list(seen.items())

    def display_agent_id(self, agent_id: Optional[str]) -> str:
        """Map canonical or formatted agent name to the current display `id` with quota badge."""
        canon = canonical_agent_id(agent_id)
        if not canon or canon == "antigravity":
            canon = "auto"
        for entry in self.list_agents():
            if canonical_agent_id(entry["id"]) == canon:
                return entry["id"]
        return canon

    def default_selection(self) -> Tuple[str, str, str]:
        """Return `(agent_id, model_id, provider_id)` for sessions without overrides."""
        default_google = self._default_google_model()
        return (self.display_agent_id("auto"), default_google, "google")

    def list_agents(self) -> List[Dict[str, Any]]:
        """Return OpenCode Agent entries for `auto`, Google accounts, and OpenCode Go."""
        accounts = self._load_accounts_raw()
        default_google = self._default_google_model()
        active_name, quota_map = self._load_quota_map()
        now_ts = time.time()

        auto_badge, auto_desc = self._auto_quota_badge(accounts, active_name, quota_map, now_ts)
        auto_display = f"auto ({auto_badge})" if auto_badge else "auto"
        agents: List[Dict[str, Any]] = [
            schema.agent_info(
                agent_id=auto_display,
                name=auto_display,
                model_id=default_google,
                provider_id="google",
                description=auto_desc,
            )
        ]
        seen_ids = {"auto"}
        for slot in accounts:
            name = str(slot.get("name") or "").strip()
            if not name or name in seen_ids:
                continue
            seen_ids.add(name)
            q_entry = dict(slot)
            if name in quota_map:
                merged_q = dict(quota_map[name])
                if "exhausted_until" not in merged_q and "exhausted_until" in slot:
                    merged_q["exhausted_until"] = slot["exhausted_until"]
                q_entry = merged_q
            badge, quota_desc = _format_slot_quota_badge(q_entry, now_ts)
            display_id = f"{name} ({badge})" if badge else name
            if _is_opencode_go_slot(slot):
                go_model = str(slot.get("model") or "deepseek-v4.1-flash").strip()
                agents.append(schema.agent_info(
                    agent_id=display_id,
                    name=display_id,
                    model_id=go_model,
                    provider_id="opencode-go",
                    description=quota_desc or f"OpenCode Go Gateway ({go_model})",
                ))
            else:
                prov = str(slot.get("provider") or "google").strip().lower() or "google"
                slot_model = str(slot.get("model") or "").strip()
                if prov == "google" and not slot_model:
                    slot_model = default_google
                elif not slot_model:
                    slot_model = default_google
                slot_model = normalize_model_id(slot_model, prov)
                agents.append(schema.agent_info(
                    agent_id=display_id,
                    name=display_id,
                    model_id=slot_model,
                    provider_id=prov,
                    description=quota_desc or f"Account ({prov}): {name}",
                ))
        return agents

    def list_providers(self) -> List[Dict[str, Any]]:
        """Return connected OpenCode Provider entries (Google + OpenCode Go + customs)."""
        accounts = self._load_accounts_raw()
        providers: List[Dict[str, Any]] = [
            schema.provider_info("google", "Google (Antigravity)", package="google")
        ]
        seen = {"google"}
        has_go = any(_is_opencode_go_slot(s) for s in accounts) or bool(self.go_base_url)
        if has_go:
            providers.append(schema.provider_info("opencode-go", "OpenCode Go", package="opencode-go"))
            seen.add("opencode-go")
        for slot in accounts:
            if _is_opencode_go_slot(slot):
                continue
            prov = str(slot.get("provider") or "").strip().lower()
            if prov and prov != "custom" and prov not in seen:
                seen.add(prov)
                providers.append(schema.provider_info(prov, prov.capitalize(), package=prov))
        return providers

    def list_models(self) -> List[Dict[str, Any]]:
        """Return OpenCode Model entries across all configured Google and OpenCode Go accounts."""
        accounts = self._load_accounts_raw()
        models: List[Dict[str, Any]] = []
        seen: set[Tuple[str, str]] = set()
        for mid, label in self._google_models():
            key = ("google", mid)
            if key not in seen:
                seen.add(key)
                models.append(schema.model_info(mid, provider="google", name=label))
        has_go = any(_is_opencode_go_slot(s) for s in accounts) or bool(self.go_base_url)
        if has_go:
            for mid, label in self._go_models(accounts):
                key = ("opencode-go", mid)
                if key not in seen:
                    seen.add(key)
                    models.append(schema.model_info(mid, provider="opencode-go", name=label))
        for slot in accounts:
            if _is_opencode_go_slot(slot):
                continue
            prov = str(slot.get("provider") or "google").strip().lower() or "google"
            mid = str(slot.get("model") or "").strip()
            if prov not in ("google", "custom") and mid and (prov, mid) not in seen:
                seen.add((prov, mid))
                models.append(schema.model_info(mid, provider=prov, name=_format_model_name(mid)))
        return models

    def resolve_execution(
        self,
        agent_id: str,
        model_id: str,
        provider_id: str,
        base_env: Optional[Dict[str, str]] = None,
        settings_dir: Optional[str] = None,
    ) -> Tuple[List[str], Dict[str, str]]:
        """Compute `(extra_cli_flags, env_dict)` for running `agy --print` with chosen account/model.

        Selection is owned entirely by the catalog: explicit account -> exact
        slot; provider `opencode-go` -> Go slot; otherwise `auto` picks the
        active or best eligible Google slot using the catalog's quota map.
        """
        env = dict(base_env if base_env is not None else os.environ)
        accounts = self._load_accounts_raw()
        active_name, quota_map = self._load_quota_map()
        now_ts = time.time()
        prov = str(provider_id or "google").strip().lower() or "google"
        canon_agent = canonical_agent_id(agent_id)
        selected_slot: Optional[Dict[str, Any]] = None

        if canon_agent and canon_agent not in ("auto", "antigravity"):
            for slot in accounts:
                if str(slot.get("name") or "").strip() == canon_agent:
                    selected_slot = slot
                    break
        if selected_slot is None and prov == "opencode-go":
            for slot in accounts:
                if _is_opencode_go_slot(slot):
                    selected_slot = slot
                    break
        if selected_slot is None and canon_agent in ("", "auto", "antigravity"):
            selected_slot = self._select_auto_slot(accounts, active_name, quota_map, now_ts, prov)
        elif selected_slot is None and accounts and not canon_agent:
            selected_slot = self._select_auto_slot(accounts, active_name, quota_map, now_ts, prov)

        cmd_flags: List[str] = []
        is_go = prov == "opencode-go"
        if selected_slot is not None:
            is_go = is_go or _is_opencode_go_slot(selected_slot)
            try:
                from agy_modules.infrastruktur.quota_guard import AccountProfile
                prof = AccountProfile.from_dict(selected_slot)
                cmd_flags, env = prof.apply_to_environment_and_cmd([], env)
            except Exception:
                slot_env = selected_slot.get("env") if isinstance(selected_slot.get("env"), dict) else {}
                env.update({str(k): str(v) for k, v in slot_env.items()})
                prefix = selected_slot.get("cli_prefix")
                if isinstance(prefix, list):
                    cmd_flags.extend(str(x) for x in prefix)

        return self._apply_explicit_model(
            cmd_flags, env, normalize_model_id(model_id, prov if prov != "opencode-go" else "opencode-go"),
            prov, is_go=is_go, settings_dir=settings_dir,
        )

    @staticmethod
    def _slot_eligible(slot: Dict[str, Any], now_ts: float) -> bool:
        rt = slot.get("rt_quota") if isinstance(slot.get("rt_quota"), dict) else {}
        if not bool(rt.get("is_licensed", False)):
            return False
        try:
            if float(slot.get("exhausted_until") or 0.0) > now_ts:
                return False
        except (TypeError, ValueError):
            pass
        # A slot at 0% (e.g. Gemini weekly exhausted while a disabled/other
        # model-group 5h bucket still reads ~100%) is NOT eligible for auto.
        pct = _slot_remaining_pct(slot)
        if pct is not None and pct <= 0.0:
            return False
        return True

    def _select_auto_slot(
        self,
        accounts: List[Dict[str, Any]],
        active_name: Optional[str],
        quota_map: Dict[str, Dict[str, Any]],
        now_ts: float,
        provider_id: str,
    ) -> Optional[Dict[str, Any]]:
        if provider_id == "opencode-go":
            for slot in accounts:
                if _is_opencode_go_slot(slot):
                    return slot
            return None
        eligible: List[Tuple[float, Dict[str, Any]]] = []
        for slot in accounts:
            if _is_opencode_go_slot(slot):
                continue
            name = str(slot.get("name") or "").strip()
            q_entry = quota_map.get(name, slot)
            if not self._slot_eligible(q_entry, now_ts):
                continue
            if name and active_name and name == active_name:
                return slot
            pct = _slot_remaining_pct(q_entry)
            eligible.append((pct if pct is not None else 0.0, slot))
        if eligible:
            eligible.sort(key=lambda pair: pair[0], reverse=True)
            return eligible[0][1]
        # No quota telemetry: keep previous deterministic first Google slot.
        for slot in accounts:
            if not _is_opencode_go_slot(slot):
                return slot
        return accounts[0] if accounts else None

    def _apply_explicit_model(
        self,
        cmd_flags: List[str],
        env: Dict[str, str],
        model_id: str,
        provider_id: str,
        is_go: bool,
        settings_dir: Optional[str] = None,
    ) -> Tuple[List[str], Dict[str, str]]:
        chosen = normalize_model_id((model_id or "").strip(),
                                    "google" if not is_go else provider_id)
        if not chosen or chosen == "antigravity":
            return cmd_flags, env

        cleaned: List[str] = []
        i = 0
        while i < len(cmd_flags):
            arg = cmd_flags[i]
            if arg == "--model" and i + 1 < len(cmd_flags):
                i += 2
                continue
            if arg.startswith("--model="):
                i += 1
                continue
            if is_go and arg == "--settings" and i + 1 < len(cmd_flags):
                i += 2
                continue
            if is_go and arg.startswith("--settings="):
                i += 1
                continue
            cleaned.append(arg)
            i += 1

        if is_go:
            settings_path = self._ensure_go_settings_file(chosen, settings_dir=settings_dir)
            if settings_path:
                cleaned.extend(["--settings", settings_path])
        cleaned.extend(["--model", chosen])
        env["AGY_MODEL"] = chosen
        env["MODEL"] = chosen
        return cleaned, env

    def _ensure_go_settings_file(self, model_id: str, settings_dir: Optional[str] = None) -> Optional[str]:
        template: Dict[str, Any] = {}
        if os.path.exists(DEFAULT_GO_SETTINGS_TEMPLATE):
            try:
                with open(DEFAULT_GO_SETTINGS_TEMPLATE, "r", encoding="utf-8") as fh:
                    loaded = json.load(fh)
                if isinstance(loaded, dict):
                    template = loaded
            except Exception:
                template = {}
        if template.get("model") == model_id and os.path.exists(DEFAULT_GO_SETTINGS_TEMPLATE):
            return DEFAULT_GO_SETTINGS_TEMPLATE

        custom_models = dict((template.get("customModelsConfig") or {}).get("customModels") or {})
        base_entry = dict(next(iter(custom_models.values()), {}))
        base_entry.update({
            "modelId": model_id,
            "modelName": f"gemini-api://{model_id}",
            "label": _format_model_name(model_id),
            "apiProvider": base_entry.get("apiProvider") or "API_PROVIDER_GOOGLE_GEMINI",
            "maxTokens": base_entry.get("maxTokens") or 1000000,
            "modelFeatures": base_entry.get("modelFeatures") or {
                "supportsImages": True,
                "supportsVideo": False,
                "supportsPdf": True,
                "supportsAudio": False,
                "supportsToolCalls": True,
                "supportsThinking": True,
                "zeroShotCapable": True,
            },
            "toolFormatterType": base_entry.get("toolFormatterType") or "TOOL_FORMATTER_TYPE_NONE",
        })
        payload = {
            "modelProvider": "gemini",
            "model": model_id,
            "customModelsConfig": {"customModels": {model_id: base_entry}},
        }
        dest_dir = settings_dir or os.path.join(tempfile.gettempdir(), "agy-connector-go-settings")
        os.makedirs(dest_dir, mode=0o700, exist_ok=True)
        digest = hashlib.sha1(model_id.encode("utf-8")).hexdigest()[:12]
        out_path = os.path.join(dest_dir, f"go_{digest}.json")
        with open(out_path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2)
        try:
            os.chmod(out_path, 0o600)
        except OSError:
            pass
        return out_path
