"""Quota Auto-Fallback Engine, Agentic Tool-Calling Loop & Official Native API / Local LLM Runner (v1.1.44).

Design principles:
- 100% official REST APIs only (Gemini, OpenAI, Anthropic, OpenRouter, DeepSeek, Groq,
  Ollama, LM Studio, llama.cpp, vLLM, and OpenAI-compatible local/cloud endpoints).
- Zero-PII & Secret-Safe: raw API keys never appear in API responses, error messages,
  cooldown reasons, fallback history, SSE events, or logs.
- Hardened SSRF endpoint validation: http/https only, blocks non-canonical numeric/hex/octal
  IPv4 encodings, IPv6-mapped IPv4 metadata addresses, cloud metadata IPs/hosts, and credentials.
- Agentic Tool-Calling Loop (`read_file`, `write_file`, `edit_file`, `list_dir`, `search_files`,
  `run_command`) with workspace path jail, `max_tool_steps`, ACP permission broker hook, and
  automatic fallback to text-only mode when a model does not support tool calling.
- Thread-safe with atomic JSON persistence and non-blocking Hot-Reload support.
"""

from __future__ import annotations

import concurrent.futures
import copy
import datetime
import hashlib
import ipaddress
import json
import math
import os
import re
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Callable

from .hooks import CoreHookRegistry, CoreHooks, ensure_core_hooks


# ---------------------------------------------------------------------------
# Exceptions (mapped to HTTP 400 / 429 / 502 in heydani_server.py)
# ---------------------------------------------------------------------------
class FallbackValidationError(ValueError):
    """Raised on malformed fallback or LLM runner payloads (HTTP 400)."""

    def __init__(self, message: str, code: str = "INVALID_PAYLOAD", details: dict[str, Any] | None = None) -> None:
        super().__init__(str(message or "Invalid payload."))
        self.code = str(code or "INVALID_PAYLOAD")
        self.message = str(message or "Invalid payload.")
        self.details = dict(details or {})


class QuotaCooldownActiveError(RuntimeError):
    """Raised when quota/rate-limit is active and no non-cooldown fallback succeeded (HTTP 429)."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "QUOTA_COOLDOWN_ACTIVE",
        provider: str = "",
        model: str = "",
        retry_after_sec: int = 0,
        active_cooldowns: list[dict[str, Any]] | None = None,
        attempts: list[dict[str, Any]] | None = None,
    ) -> None:
        super().__init__(str(message or "Quota or cooldown active."))
        self.code = str(code or "QUOTA_COOLDOWN_ACTIVE")
        self.message = str(message or "Quota or cooldown active.")
        self.provider = str(provider or "")
        self.model = str(model or "")
        self.retry_after_sec = max(0, int(retry_after_sec or 0))
        self.active_cooldowns = list(active_cooldowns or [])
        self.attempts = list(attempts or [])


class RunnerHttpError(RuntimeError):
    """HTTP error raised by a Native API or Local LLM endpoint with status code preserved."""

    def __init__(self, status_code: int, message: str, *, provider: str = "", model: str = "") -> None:
        safe_msg = sanitize_text_zero_pii(message)
        super().__init__(f"HTTP {int(status_code)}: {safe_msg}")
        self.status_code = int(status_code)
        self.provider = str(provider or "")
        self.model = str(model or "")
        self.raw_message = safe_msg


# ---------------------------------------------------------------------------
# Constants & Official Provider / Local LLM Presets
# ---------------------------------------------------------------------------
DEFAULT_COOLDOWN_SEC = 1800  # 30 minutes
MIN_COOLDOWN_SEC = 60
MAX_COOLDOWN_SEC = 86400
DEFAULT_COOLDOWN_MINUTES = 30
MIN_COOLDOWN_MINUTES = 1
MAX_COOLDOWN_MINUTES = 1440
MAX_FALLBACK_CHAIN_LEN = 32
MAX_FALLBACK_HISTORY_LEN = 50
DEFAULT_RUNNER_TIMEOUT_SEC = 120.0
MIN_RUNNER_TIMEOUT_SEC = 3.0
MAX_RUNNER_TIMEOUT_SEC = 600.0
DEFAULT_MAX_TOOL_STEPS = 8
MAX_TOOL_STEPS_CAP = 24

PROVIDER_ALIASES: dict[str, str] = {
    "llamacpp": "llama_cpp",
    "llama.cpp": "llama_cpp",
    "llama-cpp": "llama_cpp",
    "lm-studio": "lmstudio",
    "lm_studio": "lmstudio",
    "google": "gemini",
    "gemini_direct": "gemini",
    "claude": "anthropic",
}


def normalize_provider_id(raw: str) -> str:
    p = str(raw or "").strip().lower()
    return PROVIDER_ALIASES.get(p, p)


NATIVE_LLM_PRESETS: dict[str, dict[str, Any]] = {
    "gemini": {
        "provider": "gemini",
        "kind": "native",
        "mode": "native_api",
        "name": "Google Gemini API",
        "base_url": "https://generativelanguage.googleapis.com/v1beta",
        "default_model": "gemini-2.5-flash",
        "models": [
            {"id": "gemini-2.5-flash", "name": "Gemini 2.5 Flash"},
            {"id": "gemini-2.5-pro", "name": "Gemini 2.5 Pro"},
            {"id": "gemini-2.0-flash", "name": "Gemini 2.0 Flash"},
        ],
        "requires_api_key": True,
        "protocol": "gemini",
    },
    "openai": {
        "provider": "openai",
        "kind": "native",
        "mode": "native_api",
        "name": "OpenAI API",
        "base_url": "https://api.openai.com/v1",
        "default_model": "gpt-4o-mini",
        "models": [
            {"id": "gpt-4o-mini", "name": "GPT-4o mini"},
            {"id": "gpt-4o", "name": "GPT-4o"},
            {"id": "o4-mini", "name": "o4-mini"},
        ],
        "requires_api_key": True,
        "protocol": "openai",
    },
    "anthropic": {
        "provider": "anthropic",
        "kind": "native",
        "mode": "native_api",
        "name": "Anthropic Claude API",
        "base_url": "https://api.anthropic.com/v1",
        "default_model": "claude-3-7-sonnet-latest",
        "models": [
            {"id": "claude-3-7-sonnet-latest", "name": "Claude 3.7 Sonnet"},
            {"id": "claude-3-5-haiku-latest", "name": "Claude 3.5 Haiku"},
            {"id": "claude-sonnet-4-20250514", "name": "Claude Sonnet 4"},
        ],
        "requires_api_key": True,
        "protocol": "anthropic",
    },
    "openrouter": {
        "provider": "openrouter",
        "kind": "native",
        "mode": "native_api",
        "name": "OpenRouter API",
        "base_url": "https://openrouter.ai/api/v1",
        "default_model": "openai/gpt-4o-mini",
        "models": [
            {"id": "openai/gpt-4o-mini", "name": "OpenRouter GPT-4o mini"},
            {"id": "anthropic/claude-3.7-sonnet", "name": "OpenRouter Claude 3.7 Sonnet"},
            {"id": "google/gemini-2.5-flash", "name": "OpenRouter Gemini 2.5 Flash"},
        ],
        "requires_api_key": True,
        "protocol": "openai",
    },
    "deepseek": {
        "provider": "deepseek",
        "kind": "native",
        "mode": "native_api",
        "name": "DeepSeek API",
        "base_url": "https://api.deepseek.com/v1",
        "default_model": "deepseek-chat",
        "models": [
            {"id": "deepseek-chat", "name": "DeepSeek Chat"},
            {"id": "deepseek-reasoner", "name": "DeepSeek Reasoner"},
        ],
        "requires_api_key": True,
        "protocol": "openai",
    },
    "groq": {
        "provider": "groq",
        "kind": "native",
        "mode": "native_api",
        "name": "Groq API",
        "base_url": "https://api.groq.com/openai/v1",
        "default_model": "llama-3.3-70b-versatile",
        "models": [
            {"id": "llama-3.3-70b-versatile", "name": "Llama 3.3 70B Versatile"},
            {"id": "llama-3.1-8b-instant", "name": "Llama 3.1 8B Instant"},
        ],
        "requires_api_key": True,
        "protocol": "openai",
    },
    "custom_openai": {
        "provider": "custom_openai",
        "kind": "native",
        "mode": "native_api",
        "name": "Custom OpenAI-Compatible API",
        "base_url": "https://api.openai.com/v1",
        "default_model": "gpt-4o-mini",
        "models": [{"id": "gpt-4o-mini", "name": "gpt-4o-mini"}],
        "requires_api_key": True,
        "protocol": "openai",
    },
}

LOCAL_LLM_PRESETS: dict[str, dict[str, Any]] = {
    "ollama": {
        "provider": "ollama",
        "kind": "local",
        "mode": "local_llm",
        "name": "Ollama (Local)",
        "base_url": "http://127.0.0.1:11434",
        "default_model": "llama3.2",
        "models": [
            {"id": "llama3.2", "name": "Llama 3.2"},
            {"id": "qwen2.5-coder:7b", "name": "Qwen 2.5 Coder 7B"},
            {"id": "deepseek-r1:8b", "name": "DeepSeek R1 8B"},
        ],
        "requires_api_key": False,
        "protocol": "ollama",
    },
    "lmstudio": {
        "provider": "lmstudio",
        "kind": "local",
        "mode": "local_llm",
        "name": "LM Studio (Local)",
        "base_url": "http://127.0.0.1:1234/v1",
        "default_model": "local-model",
        "models": [{"id": "local-model", "name": "Loaded Local Model"}],
        "requires_api_key": False,
        "protocol": "openai",
    },
    "llama_cpp": {
        "provider": "llama_cpp",
        "kind": "local",
        "mode": "local_llm",
        "name": "llama.cpp Server (Local)",
        "base_url": "http://127.0.0.1:8080/v1",
        "default_model": "local-model",
        "models": [{"id": "local-model", "name": "llama.cpp Model"}],
        "requires_api_key": False,
        "protocol": "openai",
    },
    "vllm": {
        "provider": "vllm",
        "kind": "local",
        "mode": "local_llm",
        "name": "vLLM Server (Local)",
        "base_url": "http://127.0.0.1:8000/v1",
        "default_model": "local-model",
        "models": [{"id": "local-model", "name": "vLLM Model"}],
        "requires_api_key": False,
        "protocol": "openai",
    },
    "local_openai": {
        "provider": "local_openai",
        "kind": "local",
        "mode": "local_llm",
        "name": "Custom Local LLM (OpenAI-Compatible)",
        "base_url": "http://127.0.0.1:1234/v1",
        "default_model": "local-model",
        "models": [{"id": "local-model", "name": "Local Model"}],
        "requires_api_key": False,
        "protocol": "openai",
    },
}

ALL_LLM_PRESETS: dict[str, dict[str, Any]] = {**NATIVE_LLM_PRESETS, **LOCAL_LLM_PRESETS}
LOCAL_PROVIDER_IDS: frozenset[str] = frozenset(LOCAL_LLM_PRESETS.keys())

_FORBIDDEN_SECRET_FIELDS: frozenset[str] = frozenset(
    {
        "api_key",
        "apikey",
        "secret",
        "secret_key",
        "token",
        "access_token",
        "refresh_token",
        "authorization",
        "password",
        "private_key",
        "x-api-key",
        "x-goog-api-key",
    }
)

_BLOCKED_METADATA_HOSTS: frozenset[str] = frozenset(
    {
        "169.254.169.254",
        "169.254.170.2",
        "100.100.100.200",
        "metadata.google.internal",
        "metadata.goog",
        "metadata",
        "instance-data",
        "fd00:ec2::254",
    }
)

_BLOCKED_IP_NETWORKS: tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...] = (
    ipaddress.ip_network("169.254.0.0/16"),   # Cloud metadata & link-local IPv4
    ipaddress.ip_network("100.100.100.200/32"),  # Alibaba Cloud metadata
    ipaddress.ip_network("0.0.0.0/8"),        # Unspecified / "this network"
    ipaddress.ip_network("fe80::/10"),        # IPv6 link-local
    ipaddress.ip_network("fd00:ec2::/32"),    # AWS IPv6 IMDS
    ipaddress.ip_network("::/128"),           # IPv6 unspecified
)


# ---------------------------------------------------------------------------
# Secret Masking, Zero-PII Sanitization & Hardened SSRF URL Validation
# ---------------------------------------------------------------------------
_SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bAIza[0-9A-Za-z\-_]{20,}\b"), "[REDACTED_API_KEY]"),
    (re.compile(r"\bsk-(?:proj-|ant-|live-|test-)?[0-9A-Za-z\-_]{12,}\b"), "[REDACTED_API_KEY]"),
    (re.compile(r"\bgsk_[0-9A-Za-z\-_]{16,}\b"), "[REDACTED_API_KEY]"),
    (re.compile(r"\bxai-[0-9A-Za-z\-_]{16,}\b"), "[REDACTED_API_KEY]"),
    (re.compile(r"\bgh[pousr]_[0-9A-Za-z]{20,}\b"), "[REDACTED_TOKEN]"),
    (re.compile(r"(?i)(Bearer\s+)[A-Za-z0-9\-._~+/]+=*"), r"\1[REDACTED_TOKEN]"),
    (re.compile(r"(?i)([?&](?:key|api_key|apikey|token|access_token)=)[^&\s\"']+"), r"\1[REDACTED]"),
    (re.compile(r"(?i)\b(x-api-key|x-goog-api-key|api_key|authorization)\s*[:=]\s*['\"]?([^\s,'\";\}]+)['\"]?"), r"\1=[REDACTED]"),
    (re.compile(r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b"), "[REDACTED_EMAIL]"),
    (re.compile(r"(?i)[A-Za-z]:\\Users\\[^\s\"'<>|]+"), "[REDACTED_PATH]"),
    (re.compile(r"/(?:Users|home)/[^\s\"'<>|]+"), "[REDACTED_PATH]"),
)


def mask_secret_value(val: str) -> str:
    s = str(val or "").strip()
    if not s:
        return ""
    if len(s) <= 8:
        return "*" * len(s)
    return s[:4] + "..." + s[-4:]


def sanitize_text_zero_pii(text: str, max_len: int = 320) -> str:
    out = str(text or "").strip()
    if not out:
        return ""
    for pat, repl in _SECRET_PATTERNS:
        out = pat.sub(repl, out)
    out = re.sub(r"\s+", " ", out).strip()
    if len(out) > max_len:
        out = out[: max_len - 3].rstrip() + "..."
    return out


def _is_ip_blocked(ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    candidates: list[ipaddress.IPv4Address | ipaddress.IPv6Address] = [ip_obj]
    if isinstance(ip_obj, ipaddress.IPv6Address):
        if ip_obj.ipv4_mapped is not None:
            candidates.append(ip_obj.ipv4_mapped)
        if ip_obj.sixtofour is not None:
            candidates.append(ip_obj.sixtofour)
        if ip_obj.teredo is not None:
            candidates.extend(ip_obj.teredo)
        # Also catch deprecated IPv4-compatible IPv6 ::a9fe:a9fe (high 96 bits == 0, low 32 bits != 0, 1)
        val_int = int(ip_obj)
        if val_int > 1 and (val_int >> 32) == 0:
            try:
                candidates.append(ipaddress.IPv4Address(val_int & 0xFFFFFFFF))
            except Exception:
                pass
    for c in candidates:
        if c.is_link_local or c.is_multicast or c.is_unspecified:
            return True
        for net in _BLOCKED_IP_NETWORKS:
            if c.version == net.version and c in net:
                return True
    return False


def _looks_like_noncanonical_numeric_ip(host: str) -> bool:
    """Detect decimal integer, hex, octal, or shorthand IPv4 encodings used for SSRF bypasses."""
    h = host.strip().rstrip(".")
    if not h:
        return True
    # Pure integer (e.g. 2852039166 or 2130706433) or hex integer (e.g. 0xa9fea9fe)
    if re.fullmatch(r"(?:0[xX][0-9a-fA-F]+|[0-9]+)", h):
        return True
    # Dotted numeric labels (all labels look like decimal, hex 0x.., or octal 0..)
    parts = h.split(".")
    if 2 <= len(parts) <= 4 and all(re.fullmatch(r"(?:0[xX][0-9a-fA-F]+|[0-9]+)", p) for p in parts):
        # Canonical IPv4 MUST have exactly 4 decimal octets with NO hex and NO leading zeros (except "0")
        if len(parts) != 4:
            return True
        for p in parts:
            if p.lower().startswith("0x"):
                return True
            if len(p) > 1 and p.startswith("0"):
                return True
            if int(p) > 255:
                return True
    return False


def validate_endpoint_url(url: str, *, allow_empty: bool = False) -> str:
    raw = str(url or "").strip()
    if not raw:
        if allow_empty:
            return ""
        raise FallbackValidationError("Endpoint base_url is required.", code="INVALID_BASE_URL")
    if len(raw) > 512 or any(ord(ch) < 32 for ch in raw):
        raise FallbackValidationError("Endpoint base_url is invalid or too long.", code="INVALID_BASE_URL")
    parsed = urllib.parse.urlparse(raw)
    scheme = (parsed.scheme or "").lower()
    if scheme not in ("http", "https"):
        raise FallbackValidationError(
            "Endpoint base_url must use http:// or https://.",
            code="INVALID_URL_SCHEME",
        )
    if parsed.username or parsed.password:
        raise FallbackValidationError(
            "Endpoint base_url must not contain embedded credentials.",
            code="INVALID_URL_CREDENTIALS",
        )
    try:
        _ = parsed.port
    except ValueError:
        raise FallbackValidationError("Endpoint base_url has an invalid port.", code="INVALID_BASE_URL")
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    if not host:
        raise FallbackValidationError("Endpoint base_url is missing a hostname.", code="INVALID_BASE_URL")
    if "%" in host:
        raise FallbackValidationError("Endpoint base_url host must not contain zone identifiers.", code="BLOCKED_ENDPOINT_HOST")
    if host in _BLOCKED_METADATA_HOSTS or host.endswith(".metadata.google.internal") or host.endswith(".internal.cloudapp.net"):
        raise FallbackValidationError(
            "Endpoint base_url host is not permitted.",
            code="BLOCKED_ENDPOINT_HOST",
        )
    if _looks_like_noncanonical_numeric_ip(host):
        raise FallbackValidationError(
            "Non-canonical numeric/hex/octal IP hosts are not permitted.",
            code="BLOCKED_ENDPOINT_IP",
        )
    ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address | None = None
    try:
        ip_obj = ipaddress.ip_address(host)
    except ValueError:
        ip_obj = None
    if ip_obj is not None:
        if _is_ip_blocked(ip_obj):
            raise FallbackValidationError(
                "Endpoint base_url IP address is not permitted.",
                code="BLOCKED_ENDPOINT_IP",
            )
    else:
        # Domain name: verify allowed hostname characters
        if not re.fullmatch(r"[a-z0-9](?:[a-z0-9\-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9\-]{0,61}[a-z0-9])?)*", host):
            raise FallbackValidationError("Endpoint base_url contains an invalid hostname.", code="INVALID_BASE_URL")
    return raw.rstrip("/")


def _iso_utc(ts: float) -> str:
    try:
        dt = datetime.datetime.fromtimestamp(float(ts), tz=datetime.timezone.utc)
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception:
        return ""


def _atomic_write_json(path: str, payload: dict[str, Any]) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    tmp = f"{path}.{uuid.uuid4().hex[:6]}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


# ---------------------------------------------------------------------------
# Strict Quota / Rate-Limit & CLI / Model-Unavailable Error Classifier
# ---------------------------------------------------------------------------
_QUOTA_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)\bHTTP\s*(?:429|529)\b"),
    re.compile(r"(?i)\bstatus[_\s]*code\s*[:=]\s*(?:429|529)\b"),
    re.compile(r"(?i)\berror[_\s]*(?:code)?\s*[:=]\s*(?:429|529)\b"),
    re.compile(r"(?i)\btoo\s+many\s+requests\b"),
    re.compile(r"(?i)\brate[_\s-]?limit(?:ed|_exceeded|\s+exceeded|\s+reached)?\b"),
    re.compile(r"(?i)\binsufficient[_\s-]?quota\b"),
    re.compile(r"(?i)\bquota[_\s-]?(?:exceeded|exhausted|reached|depleted|limit)\b"),
    re.compile(r"(?i)\bexceeded\s+(?:your\s+)?(?:current\s+)?quota\b"),
    re.compile(r"(?i)\bresource[_\s-]?exhausted\b"),
    re.compile(r"(?i)\boverloaded[_\s-]?error\b"),
    re.compile(r"(?i)\b(?:api|server|service|system|backend|engine|provider|model)\s+(?:is\s+)?(?:currently\s+|temporarily\s+)?overloaded\b"),
    re.compile(r"(?i)\b(?:currently|temporarily)\s+overloaded\b"),
    re.compile(r"(?i)\bcredit\s+balance\s+is\s+too\s+low\b"),
    re.compile(r"(?i)\bbilling\s+hard\s+limit\b"),
    re.compile(r"(?i)\b(?:daily|monthly|usage|rpm|tpm)\s+limit(?:\s+(?:reached|exceeded))?\b"),
    re.compile(r"(?i)\b(?:requests|tokens)\s+per\s+minute\b"),
    re.compile(r"(?i)\bcapacity\s+exceeded\b"),
    re.compile(r"(?i)\bquota_cooldown_active\b"),
)

_UNAVAILABLE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("model_unavailable", re.compile(r"(?i)\bmodel[_\s-]?(?:unavailable|not[_\s-]?found|does\s+not\s+exist|is\s+not\s+available|deprecated|overloaded)\b")),
    ("model_unavailable", re.compile(r"(?i)\bno\s+such\s+model\b")),
    ("model_unavailable", re.compile(r"(?i)\bHTTP\s*(?:502|503|504)\b")),
    ("model_unavailable", re.compile(r"(?i)\b(?:service|server|backend)\s+(?:temporarily\s+)?unavailable\b")),
    ("model_unavailable", re.compile(r"(?i)\btemporarily\s+unavailable\b")),
    ("model_unavailable", re.compile(r"(?i)\bconnection\s+(?:refused|failed|reset)\b")),
    ("cli_unavailable", re.compile(r"(?i)\b(?:cli|command|executable|binary)\s+(?:not\s+found|not\s+installed|unavailable)\b")),
    ("cli_unavailable", re.compile(r"(?i)\b(?:acp_start_failed|process\s+exited|not\s+installed|failed\s+to\s+start\s+acp|startup\s+crash(?:ed)?|crashed\s+(?:on|at|during)\s+startup|cli\s+crash(?:ed)?)\b")),
    ("cli_unavailable", re.compile(r"(?i)không\s+tìm\s+thấy\s+(?:công\s+cụ|kết\s+nối|file\s+chạy)")),
)


def extract_http_status(exc_or_msg: Any) -> int:
    if isinstance(exc_or_msg, RunnerHttpError):
        return int(exc_or_msg.status_code)
    if isinstance(exc_or_msg, QuotaCooldownActiveError):
        return 429
    if isinstance(exc_or_msg, urllib.error.HTTPError):
        return int(getattr(exc_or_msg, "code", 0) or 0)
    code_attr = getattr(exc_or_msg, "status_code", None) or getattr(exc_or_msg, "code", None)
    if isinstance(code_attr, int) and 100 <= code_attr <= 599:
        return code_attr
    txt = str(exc_or_msg or "")
    m = re.search(r"\bHTTP\s+(\d{3})\b", txt, flags=re.IGNORECASE)
    if m:
        try:
            return int(m.group(1))
        except Exception:
            pass
    m2 = re.search(r"\bstatus[_\s]*code\s*[:=]\s*(\d{3})\b", txt, flags=re.IGNORECASE)
    if m2:
        try:
            return int(m2.group(1))
        except Exception:
            pass
    return 0


def classify_fallback_error(exc_or_msg: Any, http_status: int | None = None) -> tuple[bool, str, str]:
    """Classify an exception/message into `(should_fallback, category, zero_pii_reason)`.

    Categories: `'quota'`, `'model_unavailable'`, `'cli_unavailable'`, or `'none'`.
    Avoids false positives on plain text containing '429' or 'quota' without error context.
    """
    if isinstance(exc_or_msg, (InterruptedError, KeyboardInterrupt, FallbackValidationError)):
        return False, "none", sanitize_text_zero_pii(str(exc_or_msg), max_len=240)
    status = int(http_status) if http_status is not None else extract_http_status(exc_or_msg)
    raw_msg = str(exc_or_msg or "").strip()
    safe_reason = sanitize_text_zero_pii(raw_msg, max_len=240)
    if status in (429, 529):
        return True, "quota", safe_reason or f"HTTP {status} rate limit / quota exceeded"
    for pat in _QUOTA_PATTERNS:
        if pat.search(raw_msg):
            return True, "quota", safe_reason or "Quota or rate limit exceeded"
    if status in (502, 503, 504):
        return True, "model_unavailable", safe_reason or f"HTTP {status} service unavailable"
    for cat, pat in _UNAVAILABLE_PATTERNS:
        if pat.search(raw_msg):
            return True, cat, safe_reason or f"Provider {cat}"
    return False, "none", safe_reason


def is_quota_or_rate_limit_error(exc_or_msg: Any, http_status: int | None = None) -> tuple[bool, str]:
    ok, cat, reason = classify_fallback_error(exc_or_msg, http_status=http_status)
    return (ok and cat == "quota"), reason


# ---------------------------------------------------------------------------
# Normalization Helpers for Fallback Chain Entries
# ---------------------------------------------------------------------------
def canonical_cooldown_key(provider: str, model: str = "", tool_id: str = "") -> str:
    p = normalize_provider_id(provider)
    m = str(model or "").strip().lower()
    t = str(tool_id or "").strip().lower()
    eff_p = p or t or "unknown"
    return f"{eff_p}::{m}" if m else eff_p


def infer_provider_from_tool_id(tool_id: str) -> str:
    tid = str(tool_id or "").strip()
    low = tid.lower()
    if low.startswith("native:"):
        return normalize_provider_id(low.split(":", 1)[1].strip() or "native")
    if low.startswith("local:"):
        return normalize_provider_id(low.split(":", 1)[1].strip() or "local")
    if low == "api:gemini_direct":
        return "gemini"
    if low.startswith("api:"):
        return normalize_provider_id(low.split(":", 1)[1].strip() or "api")
    return normalize_provider_id(low or "unknown")


def normalize_fallback_entry(raw: Any, index: int = 0) -> dict[str, Any]:
    """Normalize a fallback_chain entry from either str or dict. Rejects malformed entries."""
    if isinstance(raw, str):
        s = raw.strip()
        if not s or len(s) > 200:
            raise FallbackValidationError(
                f"Invalid fallback_chain entry at index {index}: string must be non-empty.",
                code="INVALID_FALLBACK_ITEM",
            )
        provider = ""
        model = ""
        tool_id = ""
        connector_id = ""
        if s.lower().startswith(("native:", "local:", "api:")):
            if "/" in s:
                left, model = s.split("/", 1)
            else:
                left, model = s, ""
            tool_id = left.strip()
            provider = infer_provider_from_tool_id(tool_id)
            low_tid = tool_id.lower()
            if low_tid.startswith("api:"):
                connector_id = tool_id.split(":", 1)[1].strip()
                tool_id = f"api:{connector_id}"
            elif low_tid.startswith("local:"):
                tool_id = f"local:{normalize_provider_id(tool_id.split(':', 1)[1])}"
            elif low_tid.startswith("native:"):
                tool_id = f"native:{normalize_provider_id(tool_id.split(':', 1)[1])}"
        elif ":" in s:
            left, right = s.split(":", 1)
            provider = normalize_provider_id(left)
            model = right.strip()
        elif "/" in s:
            left, right = s.split("/", 1)
            provider = normalize_provider_id(left)
            model = right.strip()
        else:
            provider = normalize_provider_id(s)
            model = ""

        if not provider and not tool_id:
            raise FallbackValidationError(
                f"Invalid fallback_chain entry at index {index}.",
                code="INVALID_FALLBACK_ITEM",
            )
        if not tool_id:
            if provider in LOCAL_PROVIDER_IDS:
                tool_id = f"local:{provider}"
            elif provider in NATIVE_LLM_PRESETS:
                tool_id = f"native:{provider}"
            elif provider.endswith("_acp") or provider == "antigravity_ide":
                tool_id = provider
            else:
                tool_id = f"native:{provider}"
        if not model and provider in ALL_LLM_PRESETS:
            model = str(ALL_LLM_PRESETS[provider].get("default_model") or "")
        safe_label = sanitize_text_zero_pii(f"{provider}/{model}" if model else provider, max_len=96)
        item_id = f"fb_{hashlib.sha256(f'{tool_id}|{provider}|{model}'.encode('utf-8')).hexdigest()[:10]}"
        return {
            "id": item_id,
            "provider": provider,
            "model": model,
            "tool_id": tool_id,
            "connector_id": connector_id,
            "label": safe_label,
            "enabled": True,
        }

    if isinstance(raw, dict):
        clean_in = {
            str(k): v
            for k, v in raw.items()
            if str(k).strip().lower() not in _FORBIDDEN_SECRET_FIELDS
        }
        raw_prov = str(clean_in.get("provider") or "").strip()
        model = str(clean_in.get("model") or clean_in.get("model_id") or "").strip()
        tool_id = str(clean_in.get("tool_id") or "").strip()
        connector_id = str(clean_in.get("connector_id") or "").strip()
        runner_id = str(clean_in.get("runner_id") or "").strip()

        if raw_prov.lower().startswith(("native:", "local:", "api:")):
            if "/" in raw_prov:
                left_p, right_m = raw_prov.split("/", 1)
                if not model:
                    model = right_m.strip()
            else:
                left_p = raw_prov
            p_prefix, p_rest = left_p.split(":", 1)
            p_prefix_low = p_prefix.strip().lower()
            p_rest_clean = p_rest.strip()
            if p_prefix_low == "api":
                if not connector_id and p_rest_clean:
                    connector_id = p_rest_clean
                if not tool_id and p_rest_clean:
                    tool_id = f"api:{p_rest_clean}"
                provider = infer_provider_from_tool_id(f"api:{p_rest_clean}")
            elif p_prefix_low == "local":
                norm_rest = normalize_provider_id(p_rest_clean)
                provider = norm_rest
                if not tool_id and norm_rest:
                    tool_id = f"local:{norm_rest}"
            else:
                norm_rest = normalize_provider_id(p_rest_clean)
                provider = norm_rest
                if not tool_id and norm_rest:
                    tool_id = f"native:{norm_rest}"
        elif "/" in raw_prov and not model:
            left_p, right_m = raw_prov.split("/", 1)
            provider = normalize_provider_id(left_p)
            model = right_m.strip()
        else:
            provider = normalize_provider_id(raw_prov)

        if tool_id:
            if "/" in tool_id and tool_id.lower().startswith(("native:", "local:", "api:")):
                left_t, right_m = tool_id.split("/", 1)
                tool_id = left_t.strip()
                if not model:
                    model = right_m.strip()
            low_t = tool_id.lower()
            if low_t.startswith("local:"):
                tool_id = f"local:{normalize_provider_id(tool_id.split(':', 1)[1])}"
            elif low_t.startswith("native:"):
                tool_id = f"native:{normalize_provider_id(tool_id.split(':', 1)[1])}"
            elif low_t.startswith("api:"):
                cid_part = tool_id.split(":", 1)[1].strip()
                tool_id = f"api:{cid_part}"
                if not connector_id and cid_part:
                    connector_id = cid_part

        if runner_id and not tool_id:
            if runner_id.lower().startswith(("native:", "local:", "api:")):
                low_r = runner_id.lower()
                if low_r.startswith("local:"):
                    tool_id = f"local:{normalize_provider_id(runner_id.split(':', 1)[1])}"
                elif low_r.startswith("native:"):
                    tool_id = f"native:{normalize_provider_id(runner_id.split(':', 1)[1])}"
                else:
                    cid_r = runner_id.split(":", 1)[1].strip()
                    tool_id = f"api:{cid_r}"
                    if not connector_id and cid_r:
                        connector_id = cid_r
            elif provider in LOCAL_PROVIDER_IDS:
                tool_id = f"local:{normalize_provider_id(runner_id)}"
            else:
                tool_id = f"native:{normalize_provider_id(runner_id)}"
        if connector_id and not tool_id:
            tool_id = f"api:{connector_id}"
        if tool_id and not provider:
            provider = infer_provider_from_tool_id(tool_id)
        if not provider and not tool_id:
            raise FallbackValidationError(
                f"Fallback entry at index {index} requires 'provider' or 'tool_id'.",
                code="INVALID_FALLBACK_ITEM",
            )
        if not tool_id:
            if provider in LOCAL_PROVIDER_IDS:
                tool_id = f"local:{provider}"
            elif provider in NATIVE_LLM_PRESETS:
                tool_id = f"native:{provider}"
            elif provider.endswith("_acp") or provider == "antigravity_ide":
                tool_id = provider
            else:
                tool_id = f"native:{provider}"
        if not model and provider in ALL_LLM_PRESETS:
            model = str(ALL_LLM_PRESETS[provider].get("default_model") or "")
        enabled = bool(clean_in.get("enabled", True))
        raw_label = str(clean_in.get("label") or clean_in.get("name") or "").strip()
        label = sanitize_text_zero_pii(raw_label or (f"{provider}/{model}" if model else provider), max_len=96)
        raw_id = str(clean_in.get("id") or "").strip()[:64]
        item_id = raw_id or f"fb_{hashlib.sha256(f'{tool_id}|{provider}|{model}'.encode('utf-8')).hexdigest()[:10]}"
        return {
            "id": item_id,
            "provider": provider,
            "model": model,
            "tool_id": tool_id,
            "connector_id": connector_id,
            "label": label,
            "enabled": enabled,
        }

    raise FallbackValidationError(
        f"Invalid fallback_chain entry type at index {index}: expected dict or str.",
        code="INVALID_FALLBACK_ITEM",
    )


def _validate_cooldown_minutes(val: Any) -> int:
    if isinstance(val, bool) or val is None:
        raise FallbackValidationError(
            f"cooldown_minutes must be an integer between {MIN_COOLDOWN_MINUTES} and {MAX_COOLDOWN_MINUTES}.",
            code="INVALID_COOLDOWN_MINUTES",
        )
    if isinstance(val, float):
        if not val.is_integer():
            raise FallbackValidationError(
                f"cooldown_minutes must be an integer between {MIN_COOLDOWN_MINUTES} and {MAX_COOLDOWN_MINUTES}.",
                code="INVALID_COOLDOWN_MINUTES",
            )
        ival = int(val)
    elif isinstance(val, int):
        ival = val
    elif isinstance(val, str) and re.fullmatch(r"\s*\d+\s*", val):
        ival = int(val.strip())
    else:
        raise FallbackValidationError(
            f"cooldown_minutes must be an integer between {MIN_COOLDOWN_MINUTES} and {MAX_COOLDOWN_MINUTES}.",
            code="INVALID_COOLDOWN_MINUTES",
        )
    if ival < MIN_COOLDOWN_MINUTES or ival > MAX_COOLDOWN_MINUTES:
        raise FallbackValidationError(
            f"cooldown_minutes must be between {MIN_COOLDOWN_MINUTES} and {MAX_COOLDOWN_MINUTES}.",
            code="INVALID_COOLDOWN_MINUTES",
        )
    return ival


def validate_timeout_sec(
    raw: Any,
    *,
    default: float = DEFAULT_RUNNER_TIMEOUT_SEC,
    min_sec: float = 0.2,
    max_sec: float = MAX_RUNNER_TIMEOUT_SEC,
) -> float:
    """Validate timeout_sec strictly; raise FallbackValidationError (HTTP 400) on bad types, NaN/Inf, or out-of-range values."""
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return float(default)
    if isinstance(raw, bool):
        raise FallbackValidationError("Invalid timeout_sec: boolean is not allowed.", code="INVALID_TIMEOUT")
    try:
        val = float(raw)
    except Exception:
        raise FallbackValidationError("Invalid timeout_sec: must be a finite number.", code="INVALID_TIMEOUT")
    if not math.isfinite(val):
        raise FallbackValidationError("Invalid timeout_sec: must be a finite number.", code="INVALID_TIMEOUT")
    if val < float(min_sec) or val > float(max_sec):
        raise FallbackValidationError(
            f"timeout_sec must be between {min_sec:g} and {max_sec:g}.",
            code="INVALID_TIMEOUT",
        )
    return val


def _validate_cooldown_sec(val: Any, *, allow_zero: bool = False) -> int:
    if isinstance(val, bool) or val is None:
        raise FallbackValidationError(
            f"cooldown_sec must be an integer between {MIN_COOLDOWN_SEC} and {MAX_COOLDOWN_SEC}.",
            code="INVALID_COOLDOWN_SEC",
        )
    if isinstance(val, float):
        if not val.is_integer():
            raise FallbackValidationError("cooldown_sec must be an integer.", code="INVALID_COOLDOWN_SEC")
        ival = int(val)
    elif isinstance(val, int):
        ival = val
    elif isinstance(val, str) and re.fullmatch(r"\s*\d+\s*", val):
        ival = int(val.strip())
    else:
        raise FallbackValidationError("cooldown_sec must be an integer.", code="INVALID_COOLDOWN_SEC")
    if allow_zero and ival == 0:
        return 0
    if ival < MIN_COOLDOWN_SEC or ival > MAX_COOLDOWN_SEC:
        raise FallbackValidationError(
            f"cooldown_sec must be between {MIN_COOLDOWN_SEC} and {MAX_COOLDOWN_SEC}.",
            code="INVALID_COOLDOWN_SEC",
        )
    return ival


# ---------------------------------------------------------------------------
# Quota Auto-Fallback Manager
# ---------------------------------------------------------------------------
class QuotaFallbackManager:
    """Manages Fallback Chain order, cooldown duration (`cooldown_sec` / `cooldown_minutes`), active cooldowns, and history."""

    def __init__(
        self,
        runtime_dir: str,
        on_change: Callable[[dict[str, Any]], None] | None = None,
        hooks: CoreHooks | CoreHookRegistry | None = None,
    ) -> None:
        self._runtime_dir = os.path.abspath(runtime_dir)
        os.makedirs(self._runtime_dir, exist_ok=True)
        self._config_path = os.path.join(self._runtime_dir, "acp_fallback_config.json")
        self._lock = threading.RLock()
        self._on_change = on_change
        self._hooks: CoreHooks = ensure_core_hooks(hooks)

        self._enabled: bool = True
        self._cooldown_sec: int = DEFAULT_COOLDOWN_SEC
        self._cooldown_minutes: int = DEFAULT_COOLDOWN_MINUTES
        self._fallback_chain: list[dict[str, Any]] = []
        self._cooldowns: dict[str, dict[str, Any]] = {}
        self._history: list[dict[str, Any]] = []
        self._updated_ts: float = round(time.time(), 3)

        self._load_locked()

    @property
    def cooldown_sec(self) -> int:
        with self._lock:
            return int(self._cooldown_sec)

    def set_on_change(self, fn: Callable[[dict[str, Any]], None] | None) -> None:
        with self._lock:
            self._on_change = fn

    def _emit_change(self) -> None:
        cb = None
        snap: dict[str, Any] = {}
        with self._lock:
            cb = self._on_change
            snap = self._snapshot_locked()
        if cb is not None:
            try:
                cb(snap)
            except Exception:
                pass

    def _prune_expired_locked(self, now: float | None = None) -> bool:
        t_now = time.time() if now is None else float(now)
        expired_keys = [
            k
            for k, item in self._cooldowns.items()
            if not isinstance(item, dict) or float(item.get("expires_at") or 0.0) <= t_now
        ]
        if not expired_keys:
            return False
        for k in expired_keys:
            self._cooldowns.pop(k, None)
        return True

    def _load_locked(self) -> None:
        if not os.path.isfile(self._config_path):
            return
        try:
            with open(self._config_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                return
            if "enabled" in data:
                self._enabled = bool(data.get("enabled", True))
            has_sec = "cooldown_sec" in data and data.get("cooldown_sec") is not None
            has_min = "cooldown_minutes" in data and data.get("cooldown_minutes") is not None
            if has_sec and has_min:
                try:
                    file_sec = _validate_cooldown_sec(data.get("cooldown_sec"))
                    file_min = _validate_cooldown_minutes(data.get("cooldown_minutes"))
                    if file_min * 60 != file_sec and file_sec == self._cooldown_sec:
                        self._cooldown_minutes = file_min
                        self._cooldown_sec = file_min * 60
                    else:
                        self._cooldown_sec = file_sec
                        self._cooldown_minutes = max(1, int(round(file_sec / 60.0)))
                except FallbackValidationError:
                    self._cooldown_sec = DEFAULT_COOLDOWN_SEC
                    self._cooldown_minutes = DEFAULT_COOLDOWN_MINUTES
            elif has_sec:
                try:
                    self._cooldown_sec = _validate_cooldown_sec(data.get("cooldown_sec"))
                    self._cooldown_minutes = max(1, int(round(self._cooldown_sec / 60.0)))
                except FallbackValidationError:
                    self._cooldown_sec = DEFAULT_COOLDOWN_SEC
                    self._cooldown_minutes = DEFAULT_COOLDOWN_MINUTES
            elif has_min:
                try:
                    self._cooldown_minutes = _validate_cooldown_minutes(data.get("cooldown_minutes"))
                    self._cooldown_sec = self._cooldown_minutes * 60
                except FallbackValidationError:
                    self._cooldown_sec = DEFAULT_COOLDOWN_SEC
                    self._cooldown_minutes = DEFAULT_COOLDOWN_MINUTES
            raw_chain = data.get("fallback_chain")
            if isinstance(raw_chain, list):
                parsed: list[dict[str, Any]] = []
                for idx, item in enumerate(raw_chain[:MAX_FALLBACK_CHAIN_LEN]):
                    try:
                        parsed.append(normalize_fallback_entry(item, idx))
                    except FallbackValidationError:
                        continue
                self._fallback_chain = parsed
            raw_cds = data.get("active_cooldowns")
            now = time.time()
            loaded_cds: dict[str, dict[str, Any]] = {}
            if isinstance(raw_cds, list):
                for cd in raw_cds:
                    if not isinstance(cd, dict):
                        continue
                    exp = float(cd.get("expires_at") or 0.0)
                    if exp <= now:
                        continue
                    prov = normalize_provider_id(str(cd.get("provider") or ""))
                    mod = str(cd.get("model") or "").strip()
                    tid = str(cd.get("tool_id") or "").strip()
                    key = str(cd.get("key") or canonical_cooldown_key(prov, mod, tid)).strip().lower()
                    loaded_cds[key] = {
                        "key": key,
                        "provider": prov,
                        "model": mod,
                        "tool_id": tid,
                        "started_at": float(cd.get("started_at") or now),
                        "expires_at": round(exp, 3),
                        "expires_at_iso": _iso_utc(exp),
                        "reason": sanitize_text_zero_pii(str(cd.get("reason") or "quota_exceeded"), max_len=240),
                        "category": str(cd.get("category") or "quota"),
                        "http_status": int(cd.get("http_status") or 429),
                    }
            self._cooldowns = loaded_cds
            raw_hist = data.get("history")
            if isinstance(raw_hist, list):
                self._history = [dict(h) for h in raw_hist[-MAX_FALLBACK_HISTORY_LEN:] if isinstance(h, dict)]
            self._updated_ts = float(data.get("updated_ts") or time.time())
        except Exception:
            pass

    def _save_locked(self) -> None:
        self._prune_expired_locked()
        payload = {
            "enabled": bool(self._enabled),
            "cooldown_sec": int(self._cooldown_sec),
            "cooldown_minutes": int(self._cooldown_minutes),
            "fallback_chain": copy.deepcopy(self._fallback_chain),
            "active_cooldowns": list(self._cooldowns.values()),
            "history": list(self._history[-MAX_FALLBACK_HISTORY_LEN:]),
            "updated_ts": round(self._updated_ts, 3),
        }
        try:
            _atomic_write_json(self._config_path, payload)
        except Exception:
            pass

    def reload_from_disk(self) -> dict[str, Any]:
        with self._lock:
            self._load_locked()
            self._prune_expired_locked()
            return self._snapshot_locked()

    def _format_cooldowns_locked(self, now: float | None = None) -> list[dict[str, Any]]:
        t_now = time.time() if now is None else float(now)
        self._prune_expired_locked(t_now)
        out: list[dict[str, Any]] = []
        for cd in sorted(self._cooldowns.values(), key=lambda x: float(x.get("expires_at") or 0.0)):
            exp = float(cd.get("expires_at") or 0.0)
            rem = max(0, int(round(exp - t_now)))
            out.append(
                {
                    "key": str(cd.get("key") or ""),
                    "provider": str(cd.get("provider") or ""),
                    "model": str(cd.get("model") or ""),
                    "tool_id": str(cd.get("tool_id") or ""),
                    "started_at": float(cd.get("started_at") or 0.0),
                    "expires_at": round(exp, 3),
                    "expires_at_iso": str(cd.get("expires_at_iso") or _iso_utc(exp)),
                    "remaining_sec": rem,
                    "reason": sanitize_text_zero_pii(str(cd.get("reason") or ""), max_len=240),
                    "category": str(cd.get("category") or "quota"),
                    "http_status": int(cd.get("http_status") or 429),
                }
            )
        return out

    def _snapshot_locked(self) -> dict[str, Any]:
        cds = self._format_cooldowns_locked()
        return {
            "ok": True,
            "enabled": bool(self._enabled),
            "auto_fallback": bool(self._enabled),
            "cooldown_sec": int(self._cooldown_sec),
            "cooldown_minutes": int(self._cooldown_minutes),
            "fallback_chain": copy.deepcopy(self._fallback_chain),
            "active_cooldowns": cds,
            "active_cooldown_count": len(cds),
            "history": copy.deepcopy(self._history[-MAX_FALLBACK_HISTORY_LEN:]),
            "updated_ts": round(self._updated_ts, 3),
        }

    def get_config(self) -> dict[str, Any]:
        with self._lock:
            pruned = self._prune_expired_locked()
            if pruned:
                self._save_locked()
            return self._snapshot_locked()

    def get_cooldowns_snapshot(self) -> dict[str, Any]:
        with self._lock:
            pruned = self._prune_expired_locked()
            if pruned:
                self._save_locked()
            cds = self._format_cooldowns_locked()
            return {
                "ok": True,
                "cooldown_sec": int(self._cooldown_sec),
                "cooldown_minutes": int(self._cooldown_minutes),
                "active_cooldowns": cds,
                "cooldowns": cds,
                "count": len(cds),
                "history": copy.deepcopy(self._history[-MAX_FALLBACK_HISTORY_LEN:]),
            }

    def record_history(
        self,
        *,
        event: str,
        from_provider: str = "",
        from_model: str = "",
        to_provider: str = "",
        to_model: str = "",
        category: str = "quota",
        reason: str = "",
        node_id: str = "",
        workflow_id: str = "",
    ) -> dict[str, Any]:
        now = round(time.time(), 3)
        rec = {
            "ts": now,
            "ts_iso": _iso_utc(now),
            "event": str(event or "fallback_switch")[:48],
            "from_provider": normalize_provider_id(from_provider),
            "from_model": str(from_model or "")[:120],
            "to_provider": normalize_provider_id(to_provider),
            "to_model": str(to_model or "")[:120],
            "category": str(category or "quota")[:32],
            "reason": sanitize_text_zero_pii(reason, max_len=200),
            "node_id": str(node_id or "")[:64],
            "workflow_id": str(workflow_id or "")[:64],
        }
        with self._lock:
            self._history.append(rec)
            if len(self._history) > MAX_FALLBACK_HISTORY_LEN:
                self._history = self._history[-MAX_FALLBACK_HISTORY_LEN:]
            self._updated_ts = now
            self._save_locked()
        self._hooks.emit("on_fallback_event", str(rec.get("event") or "fallback_switch"), dict(rec))
        return rec

    def compute_revision(self) -> str:
        with self._lock:
            snap = self._snapshot_locked()
        raw = json.dumps(
            {
                "enabled": snap["enabled"],
                "cooldown_sec": snap["cooldown_sec"],
                "fallback_chain": snap["fallback_chain"],
                "active_cooldowns": [(c["key"], c["expires_at"]) for c in snap["active_cooldowns"]],
            },
            sort_keys=True,
            ensure_ascii=False,
        ).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()[:16]

    def update_config(self, payload: Any) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise FallbackValidationError("Fallback config payload must be a JSON object.", code="INVALID_PAYLOAD")

        action = str(payload.get("action") or "").strip().lower()
        if action == "clear_cooldown":
            return self.clear_cooldown(
                provider=str(payload.get("provider") or ""),
                model=str(payload.get("model") or ""),
                key=str(payload.get("key") or ""),
                tool_id=str(payload.get("tool_id") or ""),
                clear_all=bool(payload.get("all", payload.get("clear_all", False))),
            )

        with self._lock:
            changed = False

            if "enabled" in payload or "auto_fallback" in payload:
                raw_en = payload["enabled"] if "enabled" in payload else payload["auto_fallback"]
                if not isinstance(raw_en, bool):
                    raise FallbackValidationError("'enabled' must be a boolean.", code="INVALID_ENABLED")
                self._enabled = raw_en
                changed = True

            if "cooldown_sec" in payload or "fallback_cooldown_sec" in payload:
                cd_raw = payload["cooldown_sec"] if "cooldown_sec" in payload else payload["fallback_cooldown_sec"]
                self._cooldown_sec = _validate_cooldown_sec(cd_raw)
                self._cooldown_minutes = max(1, int(round(self._cooldown_sec / 60.0)))
                changed = True
            elif "cooldown_minutes" in payload:
                self._cooldown_minutes = _validate_cooldown_minutes(payload["cooldown_minutes"])
                self._cooldown_sec = self._cooldown_minutes * 60
                changed = True

            if "fallback_chain" in payload:
                raw_chain = payload["fallback_chain"]
                if not isinstance(raw_chain, list):
                    raise FallbackValidationError("'fallback_chain' must be a list.", code="INVALID_FALLBACK_CHAIN")
                if len(raw_chain) > MAX_FALLBACK_CHAIN_LEN:
                    raise FallbackValidationError(
                        f"'fallback_chain' exceeds max length ({MAX_FALLBACK_CHAIN_LEN}).",
                        code="FALLBACK_CHAIN_TOO_LONG",
                    )
                normalized: list[dict[str, Any]] = []
                seen_ids: set[str] = set()
                for idx, item in enumerate(raw_chain):
                    norm = normalize_fallback_entry(item, idx)
                    base_id = norm["id"]
                    while norm["id"] in seen_ids:
                        norm["id"] = f"{base_id}_{uuid.uuid4().hex[:4]}"
                    seen_ids.add(norm["id"])
                    normalized.append(norm)
                self._fallback_chain = normalized
                changed = True

            if action == "add":
                raw_item = payload.get("item") if "item" in payload else payload.get("entry")
                if raw_item is None:
                    raise FallbackValidationError("Action 'add' requires 'item'.", code="MISSING_ITEM")
                if len(self._fallback_chain) >= MAX_FALLBACK_CHAIN_LEN:
                    raise FallbackValidationError(
                        f"Fallback chain cannot exceed {MAX_FALLBACK_CHAIN_LEN} entries.",
                        code="FALLBACK_CHAIN_TOO_LONG",
                    )
                norm = normalize_fallback_entry(raw_item, len(self._fallback_chain))
                existing_ids = {x["id"] for x in self._fallback_chain}
                if norm["id"] in existing_ids:
                    norm["id"] = f"{norm['id']}_{uuid.uuid4().hex[:4]}"
                pos = payload.get("index")
                if isinstance(pos, int) and not isinstance(pos, bool) and 0 <= pos <= len(self._fallback_chain):
                    self._fallback_chain.insert(pos, norm)
                else:
                    self._fallback_chain.append(norm)
                changed = True

            elif action == "remove":
                rem_id = str(payload.get("id") or "").strip()
                rem_idx = payload.get("index")
                rem_prov = normalize_provider_id(str(payload.get("provider") or ""))
                rem_mod = str(payload.get("model") or "").strip().lower()
                before = len(self._fallback_chain)
                if rem_id:
                    self._fallback_chain = [x for x in self._fallback_chain if x.get("id") != rem_id]
                elif isinstance(rem_idx, int) and not isinstance(rem_idx, bool):
                    if rem_idx < 0 or rem_idx >= len(self._fallback_chain):
                        raise FallbackValidationError("Fallback index out of range.", code="INVALID_INDEX")
                    self._fallback_chain.pop(rem_idx)
                elif rem_prov:
                    self._fallback_chain = [
                        x
                        for x in self._fallback_chain
                        if not (
                            normalize_provider_id(str(x.get("provider") or "")) == rem_prov
                            and (not rem_mod or str(x.get("model") or "").lower() == rem_mod)
                        )
                    ]
                else:
                    raise FallbackValidationError(
                        "Action 'remove' requires 'id', 'index', or 'provider'.",
                        code="INVALID_REMOVE_PARAMS",
                    )
                changed = changed or (len(self._fallback_chain) != before)

            elif action == "reorder":
                order = payload.get("order")
                if isinstance(order, list):
                    by_id = {x["id"]: x for x in self._fallback_chain}
                    if len(order) != len(self._fallback_chain) or set(str(x) for x in order) != set(by_id.keys()):
                        raise FallbackValidationError(
                            "'order' must contain every existing fallback item id exactly once.",
                            code="INVALID_REORDER",
                        )
                    self._fallback_chain = [by_id[str(x)] for x in order]
                    changed = True
                elif "from_index" in payload and "to_index" in payload:
                    fi = payload.get("from_index")
                    ti = payload.get("to_index")
                    if (
                        not isinstance(fi, int)
                        or isinstance(fi, bool)
                        or not isinstance(ti, int)
                        or isinstance(ti, bool)
                        or fi < 0
                        or fi >= len(self._fallback_chain)
                        or ti < 0
                        or ti >= len(self._fallback_chain)
                    ):
                        raise FallbackValidationError("Invalid from_index / to_index for reorder.", code="INVALID_REORDER")
                    moved = self._fallback_chain.pop(fi)
                    self._fallback_chain.insert(ti, moved)
                    changed = True
                else:
                    raise FallbackValidationError(
                        "Action 'reorder' requires 'order' or ('from_index' and 'to_index').",
                        code="INVALID_REORDER",
                    )

            elif action and action not in ("set", "update", "save"):
                raise FallbackValidationError(f"Unsupported fallback action: {action}", code="INVALID_ACTION")

            if not changed and not any(
                k in payload
                for k in ("enabled", "auto_fallback", "cooldown_minutes", "cooldown_sec", "fallback_cooldown_sec", "fallback_chain", "action")
            ):
                raise FallbackValidationError(
                    "Payload must include at least one of: enabled, cooldown_minutes, cooldown_sec, fallback_cooldown_sec, fallback_chain, action.",
                    code="EMPTY_UPDATE",
                )

            self._updated_ts = round(time.time(), 3)
            self._save_locked()
            snap = self._snapshot_locked()

        self._emit_change()
        return snap

    def mark_cooldown(
        self,
        provider: str,
        model: str = "",
        reason: str = "",
        *,
        tool_id: str = "",
        cooldown_minutes: int | None = None,
        cooldown_sec: int | None = None,
        http_status: int = 429,
        category: str = "quota",
        node_id: str = "",
        workflow_id: str = "",
    ) -> dict[str, Any]:
        if cooldown_sec is not None and int(cooldown_sec) > 0:
            eff_sec = _validate_cooldown_sec(cooldown_sec)
        elif cooldown_minutes is not None:
            eff_sec = _validate_cooldown_minutes(cooldown_minutes) * 60
        else:
            eff_sec = int(self._cooldown_sec)
        prov = normalize_provider_id(provider) or infer_provider_from_tool_id(tool_id)
        mod = str(model or "").strip()
        tid = str(tool_id or "").strip()
        key = canonical_cooldown_key(prov, mod, tid)
        now = time.time()
        exp = round(now + float(eff_sec), 3)
        safe_reason = sanitize_text_zero_pii(reason or "quota_exceeded", max_len=240)
        entry = {
            "key": key,
            "provider": prov,
            "model": mod,
            "tool_id": tid,
            "started_at": round(now, 3),
            "expires_at": exp,
            "expires_at_iso": _iso_utc(exp),
            "remaining_sec": int(eff_sec),
            "reason": safe_reason,
            "category": str(category or "quota"),
            "http_status": int(http_status or 429),
        }
        with self._lock:
            self._prune_expired_locked(now)
            self._cooldowns[key] = entry
            self._history.append(
                {
                    "ts": round(now, 3),
                    "ts_iso": _iso_utc(now),
                    "event": "cooldown_set",
                    "from_provider": prov,
                    "from_model": mod,
                    "to_provider": "",
                    "to_model": "",
                    "category": str(category or "quota"),
                    "reason": safe_reason,
                    "node_id": str(node_id or "")[:64],
                    "workflow_id": str(workflow_id or "")[:64],
                }
            )
            if len(self._history) > MAX_FALLBACK_HISTORY_LEN:
                self._history = self._history[-MAX_FALLBACK_HISTORY_LEN:]
            self._updated_ts = round(now, 3)
            self._save_locked()
        self._emit_change()
        self._hooks.emit("on_fallback_event", "cooldown_set", dict(entry))
        return dict(entry)

    def is_in_cooldown(self, provider: str, model: str = "", *, tool_id: str = "") -> dict[str, Any] | None:
        prov = normalize_provider_id(provider) or infer_provider_from_tool_id(tool_id)
        mod = str(model or "").strip()
        tid = str(tool_id or "").strip()
        exact_key = canonical_cooldown_key(prov, mod, tid)
        prov_only_key = canonical_cooldown_key(prov, "", tid)
        now = time.time()
        with self._lock:
            pruned = self._prune_expired_locked(now)
            hit = self._cooldowns.get(exact_key) or self._cooldowns.get(prov_only_key)
            if hit is None and tid:
                tid_low = tid.lower()
                for cd in self._cooldowns.values():
                    if str(cd.get("tool_id") or "").lower() == tid_low and (
                        not cd.get("model") or str(cd.get("model") or "").lower() == mod.lower()
                    ):
                        hit = cd
                        break
            if pruned:
                self._save_locked()
            if hit is None:
                return None
            exp = float(hit.get("expires_at") or 0.0)
            if exp <= now:
                return None
            return {
                **dict(hit),
                "remaining_sec": max(0, int(round(exp - now))),
            }

    def list_active_cooldowns(self) -> list[dict[str, Any]]:
        with self._lock:
            pruned = self._prune_expired_locked()
            if pruned:
                self._save_locked()
            return self._format_cooldowns_locked()

    def clear_cooldown(
        self,
        provider: str = "",
        model: str = "",
        key: str = "",
        tool_id: str = "",
        clear_all: bool = False,
    ) -> dict[str, Any]:
        c_key = str(key or "").strip().lower()
        c_prov = normalize_provider_id(provider) if str(provider or "").strip() != "*" else "*"
        c_mod = str(model or "").strip().lower()
        c_tid = str(tool_id or "").strip().lower()
        wipe_all = bool(clear_all) or c_prov == "*" or (not c_key and not c_prov and not c_mod and not c_tid)

        with self._lock:
            self._prune_expired_locked()
            before = len(self._cooldowns)
            if wipe_all:
                self._cooldowns.clear()
            else:
                kept: dict[str, dict[str, Any]] = {}
                for k, cd in self._cooldowns.items():
                    match = False
                    if c_key and k == c_key:
                        match = True
                    elif c_tid and str(cd.get("tool_id") or "").lower() == c_tid:
                        if not c_mod or str(cd.get("model") or "").lower() == c_mod:
                            match = True
                    elif c_prov and normalize_provider_id(str(cd.get("provider") or "")) == c_prov:
                        if not c_mod or str(cd.get("model") or "").lower() == c_mod:
                            match = True
                    elif c_mod and not c_prov and not c_tid and str(cd.get("model") or "").lower() == c_mod:
                        match = True
                    if not match:
                        kept[k] = cd
                self._cooldowns = kept
            cleared = max(0, before - len(self._cooldowns))
            self._updated_ts = round(time.time(), 3)
            self._save_locked()
            snap = self._snapshot_locked()

        self._emit_change()
        return {**snap, "cleared_count": cleared}

    def build_execution_candidates(
        self,
        primary_provider: str,
        primary_model: str,
        primary_tool_id: str = "",
        primary_connector_id: str = "",
        extra_chains: list[list[Any]] | None = None,
        allow_fallback: bool = True,
    ) -> list[dict[str, Any]]:
        p_prov = normalize_provider_id(primary_provider) or infer_provider_from_tool_id(primary_tool_id)
        p_mod = str(primary_model or "").strip()
        p_tid = str(primary_tool_id or "").strip()
        p_cid = str(primary_connector_id or "").strip()
        primary = {
            "id": "primary",
            "provider": p_prov,
            "model": p_mod,
            "tool_id": p_tid,
            "connector_id": p_cid,
            "label": f"{p_prov}/{p_mod}" if p_mod else p_prov,
            "enabled": True,
            "is_fallback": False,
        }
        candidates = [primary]
        if not allow_fallback or p_tid.lower() == "script":
            return candidates
        seen = {(p_prov, p_mod.lower(), p_tid.lower())}

        all_chains: list[list[Any]] = []
        if extra_chains:
            all_chains.extend(extra_chains)
        with self._lock:
            if self._enabled:
                all_chains.append(copy.deepcopy(self._fallback_chain))

        for chain in all_chains:
            if not isinstance(chain, list):
                continue
            for idx, raw_item in enumerate(chain):
                try:
                    item = raw_item if (isinstance(raw_item, dict) and "provider" in raw_item and "tool_id" in raw_item) else normalize_fallback_entry(raw_item, idx)
                except FallbackValidationError:
                    continue
                if not item.get("enabled", True):
                    continue
                prov = normalize_provider_id(str(item.get("provider") or ""))
                mod = str(item.get("model") or "").strip()
                tid = str(item.get("tool_id") or "").strip()
                if tid.lower() == "script" or prov == "script":
                    continue
                sig = (prov, mod.lower(), tid.lower())
                if sig in seen:
                    continue
                seen.add(sig)
                candidates.append({**item, "provider": prov, "is_fallback": True})
        return candidates


# ---------------------------------------------------------------------------
# Safe Workspace Tool-Calling Executor (read/write/edit/list/search/run)
# ---------------------------------------------------------------------------
AGENT_TOOL_SPECS: list[dict[str, Any]] = [
    {
        "name": "read_file",
        "description": "Read text contents of a file inside the workspace cwd.",
        "parameters": {
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "Relative path to the file inside cwd."},
                "start_line": {"type": "integer", "description": "Optional 1-based start line."},
                "end_line": {"type": "integer", "description": "Optional 1-based end line (inclusive)."},
            },
            "required": ["path"],
        },
    },
    {
        "name": "write_file",
        "description": "Create or overwrite a text file inside the workspace cwd.",
        "parameters": {
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "Relative path to the file inside cwd."},
                "content": {"type": "string", "description": "Full text content to write."},
            },
            "required": ["path", "content"],
        },
    },
    {
        "name": "edit_file",
        "description": "Replace an exact target text block in an existing file inside cwd.",
        "parameters": {
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "Relative path to the file inside cwd."},
                "target": {"type": "string", "description": "Exact text to replace."},
                "replacement": {"type": "string", "description": "Replacement text."},
            },
            "required": ["path", "target", "replacement"],
        },
    },
    {
        "name": "list_dir",
        "description": "List files and folders inside a directory within cwd.",
        "parameters": {
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "Relative directory path (default '.')."},
            },
        },
    },
    {
        "name": "search_files",
        "description": "Search for a text or regex pattern across files inside cwd.",
        "parameters": {
            "type": "object",
            "properties": {
                "pattern": {"type": "string", "description": "Substring or regex pattern to search."},
                "path": {"type": "string", "description": "Optional relative subdirectory inside cwd."},
                "max_results": {"type": "integer", "description": "Maximum matches to return (default 30)."},
            },
            "required": ["pattern"],
        },
    },
    {
        "name": "run_command",
        "description": "Run a shell command inside cwd and return stdout/stderr/exit_code.",
        "parameters": {
            "type": "object",
            "properties": {
                "command": {"type": "string", "description": "Shell command to execute."},
                "timeout_sec": {"type": "integer", "description": "Timeout in seconds (3..60, default 20)."},
            },
            "required": ["command"],
        },
    },
]

_SKIP_SEARCH_DIRS: frozenset[str] = frozenset({".git", "node_modules", "__pycache__", ".venv", "venv", "dist", "build_tmp"})


class WorkspaceToolExecutor:
    """Path-jailed workspace tool executor with optional ACP permission broker."""

    def __init__(
        self,
        cwd: str,
        permission_broker: Callable[[str, dict[str, Any]], bool] | None = None,
        hooks: CoreHooks | CoreHookRegistry | None = None,
        mcp_session: Any = None,
    ) -> None:
        self._cwd = os.path.realpath(os.path.abspath(cwd)) if cwd else os.getcwd()
        self._broker = permission_broker
        self._hooks: CoreHooks = ensure_core_hooks(hooks)
        self._mcp_session = mcp_session

    def _resolve_safe_path(self, rel_path: str) -> str:
        raw = str(rel_path or ".").strip() or "."
        joined = os.path.join(self._cwd, raw) if not os.path.isabs(raw) else raw
        real = os.path.realpath(os.path.abspath(joined))
        try:
            common = os.path.commonpath([self._cwd, real])
        except ValueError:
            raise ValueError("Path is outside the workspace cwd.")
        if common != self._cwd:
            raise ValueError("Path escapes the workspace cwd.")
        return real

    def _check_permission(self, tool_name: str, args: dict[str, Any]) -> bool:
        if self._broker is None:
            hook_dec = self._hooks.resolve_first(
                "on_permission_check",
                {"tool_name": tool_name, "args": dict(args), "cwd": self._cwd},
            )
            return True if hook_dec is None else bool(hook_dec)
        try:
            return bool(self._broker(tool_name, dict(args)))
        except Exception:
            return False

    def execute(self, tool_name: str, args: dict[str, Any]) -> dict[str, Any]:
        tname = str(tool_name or "").strip().lower()
        safe_args = args if isinstance(args, dict) else {}
        try:
            if tname == "read_file":
                fpath = self._resolve_safe_path(str(safe_args.get("path") or ""))
                if not os.path.isfile(fpath):
                    return {"ok": False, "error": "File not found."}
                with open(fpath, "r", encoding="utf-8", errors="replace") as f:
                    lines = f.readlines()
                s_line = max(1, int(safe_args.get("start_line") or 1))
                e_line = int(safe_args.get("end_line") or len(lines))
                e_line = max(s_line, min(len(lines), e_line))
                chunk = "".join(lines[s_line - 1 : e_line])
                truncated = False
                if len(chunk) > 32768:
                    chunk = chunk[:32768]
                    truncated = True
                return {
                    "ok": True,
                    "path": os.path.relpath(fpath, self._cwd).replace("\\", "/"),
                    "total_lines": len(lines),
                    "start_line": s_line,
                    "end_line": e_line,
                    "truncated": truncated,
                    "content": chunk,
                }

            if tname == "write_file":
                fpath = self._resolve_safe_path(str(safe_args.get("path") or ""))
                rel = os.path.relpath(fpath, self._cwd).replace("\\", "/")
                if not self._check_permission("write_file", {"path": rel}):
                    return {"ok": False, "error": "Permission denied by user."}
                content = str(safe_args.get("content") or "")
                os.makedirs(os.path.dirname(fpath) or self._cwd, exist_ok=True)
                with open(fpath, "w", encoding="utf-8") as f:
                    f.write(content)
                return {"ok": True, "path": rel, "bytes_written": len(content.encode("utf-8"))}

            if tname == "edit_file":
                fpath = self._resolve_safe_path(str(safe_args.get("path") or ""))
                if not os.path.isfile(fpath):
                    return {"ok": False, "error": "File not found."}
                rel = os.path.relpath(fpath, self._cwd).replace("\\", "/")
                target = str(safe_args.get("target") or "")
                replacement = str(safe_args.get("replacement") or "")
                if not target:
                    return {"ok": False, "error": "Target text is required."}
                if not self._check_permission("edit_file", {"path": rel}):
                    return {"ok": False, "error": "Permission denied by user."}
                with open(fpath, "r", encoding="utf-8", errors="replace") as f:
                    old_text = f.read()
                if target not in old_text:
                    return {"ok": False, "error": "Target text not found in file."}
                count = old_text.count(target)
                new_text = old_text.replace(target, replacement)
                with open(fpath, "w", encoding="utf-8") as f:
                    f.write(new_text)
                return {"ok": True, "path": rel, "replacements": count}

            if tname == "list_dir":
                dpath = self._resolve_safe_path(str(safe_args.get("path") or "."))
                if not os.path.isdir(dpath):
                    return {"ok": False, "error": "Directory not found."}
                entries: list[dict[str, Any]] = []
                for name in sorted(os.listdir(dpath))[:200]:
                    full = os.path.join(dpath, name)
                    entries.append(
                        {
                            "name": name,
                            "type": "dir" if os.path.isdir(full) else "file",
                            "size": os.path.getsize(full) if os.path.isfile(full) else 0,
                        }
                    )
                return {
                    "ok": True,
                    "path": os.path.relpath(dpath, self._cwd).replace("\\", "/"),
                    "entries": entries,
                }

            if tname == "search_files":
                pat_raw = str(safe_args.get("pattern") or "").strip()
                if not pat_raw:
                    return {"ok": False, "error": "Search pattern is required."}
                root_dir = self._resolve_safe_path(str(safe_args.get("path") or "."))
                max_res = max(1, min(100, int(safe_args.get("max_results") or 30)))
                try:
                    rx = re.compile(pat_raw, flags=re.IGNORECASE)
                except re.error:
                    rx = re.compile(re.escape(pat_raw), flags=re.IGNORECASE)
                matches: list[dict[str, Any]] = []
                for dirpath, dirnames, filenames in os.walk(root_dir):
                    dirnames[:] = [d for d in dirnames if d not in _SKIP_SEARCH_DIRS]
                    for fn in filenames:
                        if len(matches) >= max_res:
                            break
                        fp = os.path.join(dirpath, fn)
                        rel = os.path.relpath(fp, self._cwd).replace("\\", "/")
                        try:
                            if os.path.getsize(fp) > 512_000:
                                continue
                            with open(fp, "r", encoding="utf-8", errors="ignore") as f:
                                for lno, line in enumerate(f, start=1):
                                    if rx.search(line):
                                        matches.append({"path": rel, "line": lno, "text": line.strip()[:200]})
                                        if len(matches) >= max_res:
                                            break
                        except Exception:
                            continue
                    if len(matches) >= max_res:
                        break
                return {"ok": True, "pattern": pat_raw, "count": len(matches), "matches": matches}

            if tname == "run_command":
                cmd = str(safe_args.get("command") or "").strip()
                if not cmd:
                    return {"ok": False, "error": "Command is required."}
                if not self._check_permission("run_command", {"command": cmd}):
                    return {"ok": False, "error": "Permission denied by user."}
                t_sec = max(3, min(60, int(safe_args.get("timeout_sec") or 20)))
                proc = subprocess.run(
                    cmd,
                    shell=True,
                    cwd=self._cwd,
                    capture_output=True,
                    text=True,
                    timeout=t_sec,
                    encoding="utf-8",
                    errors="replace",
                )
                return {
                    "ok": proc.returncode == 0,
                    "exit_code": int(proc.returncode),
                    "stdout": (proc.stdout or "")[:12000],
                    "stderr": (proc.stderr or "")[:4000],
                }

            raw_tname = str(tool_name or "").strip()
            if self._mcp_session is not None and self._mcp_session.has_tool(raw_tname):
                if not self._check_permission(raw_tname, safe_args):
                    return {"ok": False, "error": "Permission denied by user."}
                return self._mcp_session.execute_tool(raw_tname, safe_args)

            return {"ok": False, "error": f"Unknown tool: {tname}"}
        except subprocess.TimeoutExpired:
            return {"ok": False, "error": "Command timed out."}
        except Exception as exc:
            return {"ok": False, "error": sanitize_text_zero_pii(str(exc), max_len=240)}


def _is_tools_unsupported_http_error(exc: Exception) -> bool:
    if not isinstance(exc, RunnerHttpError):
        return False
    if exc.status_code not in (400, 404, 422, 501):
        return False
    low = str(exc.raw_message or exc).lower()
    return any(
        tok in low
        for tok in (
            "does not support tools",
            "tool use is not supported",
            "tools not supported",
            "function calling is not supported",
            "unsupported",
            "unknown field",
            "unrecognized request argument",
            "tools",
            "function",
        )
    )


def _openai_tools_schema(extra_specs: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    all_specs = list(AGENT_TOOL_SPECS) + [s for s in (extra_specs or []) if isinstance(s, dict) and s.get("name")]
    return [
        {
            "type": "function",
            "function": {
                "name": s["name"],
                "description": s.get("description", ""),
                "parameters": s.get("parameters") or {"type": "object", "properties": {}},
            },
        }
        for s in all_specs
    ]


def _anthropic_tools_schema(extra_specs: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    all_specs = list(AGENT_TOOL_SPECS) + [s for s in (extra_specs or []) if isinstance(s, dict) and s.get("name")]
    return [
        {
            "name": s["name"],
            "description": s.get("description", ""),
            "input_schema": s.get("parameters") or {"type": "object", "properties": {}},
        }
        for s in all_specs
    ]


def _gemini_tools_schema(extra_specs: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    all_specs = list(AGENT_TOOL_SPECS) + [s for s in (extra_specs or []) if isinstance(s, dict) and s.get("name")]
    return [
        {
            "functionDeclarations": [
                {
                    "name": s["name"],
                    "description": s.get("description", ""),
                    "parameters": s.get("parameters") or {"type": "object", "properties": {}},
                }
                for s in all_specs
            ]
        }
    ]


# ---------------------------------------------------------------------------
# HTTP Helpers for Official Native APIs & Local LLM Runners (SSRF-Safe Redirects)
# ---------------------------------------------------------------------------
class _SafeHttpRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Validate every HTTP redirect target against SSRF rules and strip cross-origin auth headers."""

    def http_error_302(self, req, fp, code, msg, headers):
        loc = headers.get("location") or headers.get("uri") or ""
        if loc:
            resolved = urllib.parse.urljoin(req.full_url, str(loc).strip())
            try:
                validate_endpoint_url(resolved, allow_empty=False)
            except Exception:
                try:
                    fp.close()
                except Exception:
                    pass
                raise
        return super().http_error_302(req, fp, code, msg, headers)

    http_error_301 = http_error_303 = http_error_307 = http_error_308 = http_error_302

    _SENSITIVE_REDIRECT_HEADERS = frozenset(
        (
            "authorization",
            "proxy-authorization",
            "x-api-key",
            "x-goog-api-key",
            "xi-api-key",
            "api-key",
            "cookie",
        )
    )

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        resolved = urllib.parse.urljoin(req.full_url, str(newurl or "").strip())
        validate_endpoint_url(resolved, allow_empty=False)
        new_req = super().redirect_request(req, fp, code, msg, headers, resolved)
        if new_req is not None:
            orig_p = urllib.parse.urlparse(req.full_url)
            dest_p = urllib.parse.urlparse(resolved)
            orig_origin = (
                (orig_p.scheme or "").lower(),
                (orig_p.hostname or "").lower(),
                orig_p.port or (443 if (orig_p.scheme or "").lower() == "https" else 80),
            )
            dest_origin = (
                (dest_p.scheme or "").lower(),
                (dest_p.hostname or "").lower(),
                dest_p.port or (443 if (dest_p.scheme or "").lower() == "https" else 80),
            )
            if orig_origin != dest_origin:
                for hdr_dict in (new_req.headers, new_req.unredirected_hdrs):
                    for k in [hk for hk in list(hdr_dict.keys()) if str(hk).lower() in self._SENSITIVE_REDIRECT_HEADERS]:
                        hdr_dict.pop(k, None)
        return new_req


_SAFE_URL_OPENER = urllib.request.build_opener(_SafeHttpRedirectHandler())


def safe_urlopen(req: urllib.request.Request, timeout: float = DEFAULT_RUNNER_TIMEOUT_SEC):
    """Open an HTTP(S) request after validating initial URL and all redirect targets against SSRF."""
    validate_endpoint_url(req.full_url, allow_empty=False)
    return _SAFE_URL_OPENER.open(req, timeout=timeout)


def _http_request_json(
    method: str,
    url: str,
    payload: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = DEFAULT_RUNNER_TIMEOUT_SEC,
    provider: str = "",
    model: str = "",
) -> tuple[int, Any]:
    validate_endpoint_url(url, allow_empty=False)
    hdrs: dict[str, str] = {"Accept": "application/json"}
    body_bytes: bytes | None = None
    if payload is not None:
        hdrs["Content-Type"] = "application/json"
        body_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, data=body_bytes, headers=hdrs, method=method.upper())
    try:
        with safe_urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            status = int(getattr(resp, "status", 200) or 200)
            if not raw:
                return status, {}
            try:
                return status, json.loads(raw.decode("utf-8", "replace"))
            except Exception:
                return status, raw.decode("utf-8", "replace")
    except FallbackValidationError:
        raise
    except urllib.error.HTTPError as he:
        err_body = ""
        try:
            err_body = he.read().decode("utf-8", "replace")[:500]
        except Exception:
            err_body = str(he)
        raise RunnerHttpError(int(he.code), err_body or str(he.reason), provider=provider, model=model)
    except urllib.error.URLError as ue:
        raise RuntimeError(sanitize_text_zero_pii(f"Connection failed ({provider or 'llm'}): {ue.reason}", max_len=240))


# ---------------------------------------------------------------------------
# Official Native API & Local LLM Runner Manager
# ---------------------------------------------------------------------------
class NativeLocalLlmManager:
    """Manages official Native API providers and Local LLM runners with Zero-PII secret isolation."""

    def __init__(
        self,
        runtime_dir: str,
        on_change: Callable[[dict[str, Any]], None] | None = None,
        hooks: CoreHooks | CoreHookRegistry | None = None,
    ) -> None:
        self._runtime_dir = os.path.abspath(runtime_dir)
        os.makedirs(self._runtime_dir, exist_ok=True)
        self._path = os.path.join(self._runtime_dir, "acp_llm_runners.json")
        self._lock = threading.RLock()
        self._on_change = on_change
        self._hooks: CoreHooks = ensure_core_hooks(hooks)
        self._runners: dict[str, dict[str, Any]] = {}
        self._updated_ts: float = round(time.time(), 3)
        self._load_locked()

    def set_on_change(self, fn: Callable[[dict[str, Any]], None] | None) -> None:
        with self._lock:
            self._on_change = fn

    def _emit_change(self) -> None:
        cb = None
        snap: dict[str, Any] = {}
        with self._lock:
            cb = self._on_change
            snap = self.list_runners_masked(include_presets=False)
        if cb is not None:
            try:
                cb(snap)
            except Exception:
                pass

    def _load_locked(self) -> None:
        if not os.path.isfile(self._path):
            return
        try:
            with open(self._path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                return
            raw_items = data.get("runners")
            loaded: dict[str, dict[str, Any]] = {}
            if isinstance(raw_items, list):
                for item in raw_items:
                    if isinstance(item, dict) and str(item.get("id") or "").strip():
                        rid = str(item["id"]).strip()
                        loaded[rid] = dict(item)
            elif isinstance(raw_items, dict):
                for rid, item in raw_items.items():
                    if isinstance(item, dict) and str(rid).strip():
                        loaded[str(rid).strip()] = {**dict(item), "id": str(rid).strip()}
            self._runners = loaded
            self._updated_ts = float(data.get("updated_ts") or time.time())
        except Exception:
            pass

    def _save_locked(self) -> None:
        payload = {
            "runners": list(self._runners.values()),
            "updated_ts": round(self._updated_ts, 3),
        }
        try:
            _atomic_write_json(self._path, payload)
        except Exception:
            pass

    def reload_from_disk(self) -> dict[str, Any]:
        with self._lock:
            self._load_locked()
            return self.list_runners_masked(include_presets=True)

    def compute_revision(self) -> str:
        snap = self.list_runners_masked(include_presets=False)
        raw = json.dumps(snap.get("runners") or [], sort_keys=True, ensure_ascii=False).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()[:16]

    def _mask_runner(self, r: dict[str, Any]) -> dict[str, Any]:
        provider = normalize_provider_id(str(r.get("provider") or ""))
        raw_kind = str(r.get("kind") or "").strip().lower()
        kind = raw_kind or ("local" if provider in LOCAL_PROVIDER_IDS else "native")
        mode = str(r.get("mode") or ("cli_acp" if kind == "cli_acp" else ("local_llm" if kind == "local" else "native_api")))
        preset = ALL_LLM_PRESETS.get(provider) or {}
        raw_key = str(r.get("api_key") or "").strip()
        requires_key = bool(preset.get("requires_api_key", kind == "native"))
        rid = str(r.get("id") or "").strip()
        default_tid = rid if kind == "cli_acp" else (f"local:{rid}" if kind == "local" else f"native:{rid}")
        tool_id = str(r.get("tool_id") or default_tid)
        return {
            "id": rid,
            "tool_id": tool_id,
            "name": sanitize_text_zero_pii(str(r.get("name") or preset.get("name") or rid), max_len=96),
            "kind": kind,
            "mode": mode,
            "provider": provider,
            "protocol": str(r.get("protocol") or preset.get("protocol") or ("acp" if kind == "cli_acp" else "openai")),
            "base_url": str(r.get("base_url") or preset.get("base_url") or ""),
            "model": str(r.get("model") or preset.get("default_model") or ""),
            "models": list(r.get("models") or preset.get("models") or []),
            "enabled": bool(r.get("enabled", True)),
            "timeout_sec": float(r.get("timeout_sec") or DEFAULT_RUNNER_TIMEOUT_SEC),
            "requires_api_key": requires_key,
            "api_key_set": bool(raw_key),
            "api_key_masked": mask_secret_value(raw_key),
            "ready": bool(r.get("enabled", True)) and (bool(raw_key) or not requires_key),
            "updated_ts": float(r.get("updated_ts") or 0.0),
        }

    def list_runners_masked(self, include_presets: bool = True) -> dict[str, Any]:
        with self._lock:
            items = [self._mask_runner(r) for r in self._runners.values()]
            updated_ts = self._updated_ts
        out: dict[str, Any] = {
            "ok": True,
            "runners": items,
            "count": len(items),
            "updated_ts": round(updated_ts, 3),
        }
        if include_presets:
            out["presets"] = {
                "native": copy.deepcopy(list(NATIVE_LLM_PRESETS.values())),
                "local": copy.deepcopy(list(LOCAL_LLM_PRESETS.values())),
            }
        return out

    def get_runner_raw(self, runner_id_or_provider: str) -> dict[str, Any] | None:
        key = str(runner_id_or_provider or "").strip()
        if not key:
            return None
        bare = key.split(":", 1)[1].strip() if key.startswith(("native:", "local:")) else key
        norm_bare = normalize_provider_id(bare)
        with self._lock:
            for cand_k in (key, bare, norm_bare):
                if cand_k in self._runners:
                    return dict(self._runners[cand_k])
            for r in self._runners.values():
                if normalize_provider_id(str(r.get("provider") or "")) == norm_bare or str(r.get("tool_id") or "").lower() == key.lower():
                    return dict(r)
        if norm_bare in LOCAL_LLM_PRESETS:
            preset = LOCAL_LLM_PRESETS[norm_bare]
            return {
                "id": norm_bare,
                "tool_id": f"local:{norm_bare}",
                "name": preset["name"],
                "kind": "local",
                "mode": "local_llm",
                "provider": norm_bare,
                "protocol": preset["protocol"],
                "base_url": preset["base_url"],
                "model": preset["default_model"],
                "models": copy.deepcopy(preset["models"]),
                "api_key": "",
                "enabled": True,
                "timeout_sec": DEFAULT_RUNNER_TIMEOUT_SEC,
                "updated_ts": 0.0,
            }
        return None

    def build_ephemeral_runner(self, payload: dict[str, Any]) -> dict[str, Any] | None:
        """Build a validated in-memory runner from unsaved test/run payload without persisting to disk."""
        if not isinstance(payload, dict):
            return None
        raw = payload.get("runner") if isinstance(payload.get("runner"), dict) else payload
        provider = normalize_provider_id(str(raw.get("provider") or ""))
        base_url_in = str(raw.get("base_url") or "").strip()
        if not provider and not base_url_in:
            return None
        preset = ALL_LLM_PRESETS.get(provider) or {}
        raw_mode = str(raw.get("mode") or "").strip().lower()
        raw_kind = str(raw.get("kind") or "").strip().lower()
        if raw_mode == "cli_acp" or raw_kind == "cli_acp":
            return {
                "id": str(raw.get("id") or provider or "cli_acp"),
                "tool_id": str(raw.get("tool_id") or provider or "agy_acp"),
                "name": sanitize_text_zero_pii(str(raw.get("name") or provider or "CLI ACP"), max_len=96),
                "kind": "cli_acp",
                "mode": "cli_acp",
                "provider": provider or "agy_acp",
                "protocol": "acp",
                "base_url": "",
                "model": str(raw.get("model") or raw.get("model_id") or ""),
                "api_key": "",
                "enabled": True,
                "timeout_sec": validate_timeout_sec(
                    raw.get("timeout_sec"),
                    default=DEFAULT_RUNNER_TIMEOUT_SEC,
                    min_sec=0.5,
                    max_sec=MAX_RUNNER_TIMEOUT_SEC,
                ),
            }
        kind = raw_kind or ("local" if (raw_mode == "local_llm" or provider in LOCAL_PROVIDER_IDS) else "native")
        eff_url_raw = base_url_in or str(preset.get("base_url") or "")
        if not eff_url_raw:
            raise FallbackValidationError("Endpoint base_url is required.", code="INVALID_BASE_URL")
        eff_url = validate_endpoint_url(eff_url_raw, allow_empty=False)
        eff_protocol = str(raw.get("protocol") or preset.get("protocol") or "openai").strip().lower()
        if eff_protocol not in ("openai", "gemini", "anthropic", "ollama"):
            raise FallbackValidationError("'protocol' must be one of: openai, gemini, anthropic, ollama.", code="INVALID_PROTOCOL")
        existing = self.get_runner_raw(str(raw.get("id") or raw.get("runner_id") or provider))
        raw_key = str(raw.get("api_key") or "").strip()
        if raw_key == "***" or not raw_key:
            eff_key = str((existing or {}).get("api_key") or "")
        else:
            eff_key = raw_key
        eff_model = str(raw.get("model") or raw.get("model_id") or preset.get("default_model") or (existing or {}).get("model") or "").strip()
        if not eff_model:
            raise FallbackValidationError("'model' is required.", code="MISSING_MODEL")
        rid = str(raw.get("id") or raw.get("runner_id") or provider or "ephemeral").strip()
        return {
            "id": rid,
            "tool_id": f"local:{rid}" if kind == "local" else f"native:{rid}",
            "name": sanitize_text_zero_pii(str(raw.get("name") or preset.get("name") or rid), max_len=96),
            "kind": kind,
            "mode": "local_llm" if kind == "local" else "native_api",
            "provider": provider or "custom_openai",
            "protocol": eff_protocol,
            "base_url": eff_url,
            "model": eff_model,
            "api_key": eff_key,
            "headers": raw.get("headers") if isinstance(raw.get("headers"), dict) else {},
            "enabled": True,
            "timeout_sec": validate_timeout_sec(
                raw.get("timeout_sec"),
                default=DEFAULT_RUNNER_TIMEOUT_SEC,
                min_sec=0.5,
                max_sec=MAX_RUNNER_TIMEOUT_SEC,
            ),
        }

    def save_runner(self, payload: Any) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise FallbackValidationError("LLM runner payload must be a JSON object.", code="INVALID_PAYLOAD")
        raw = payload.get("runner") if isinstance(payload.get("runner"), dict) else payload
        if not isinstance(raw, dict):
            raise FallbackValidationError("Invalid runner object.", code="INVALID_PAYLOAD")

        provider = normalize_provider_id(str(raw.get("provider") or ""))
        if not provider:
            raise FallbackValidationError("'provider' is required.", code="MISSING_PROVIDER")
        if not re.fullmatch(r"[a-z0-9][a-z0-9_\-]{0,47}", provider):
            raise FallbackValidationError("Invalid provider identifier.", code="INVALID_PROVIDER")

        preset = ALL_LLM_PRESETS.get(provider)
        raw_mode = str(raw.get("mode") or "").strip().lower()
        raw_kind = str(raw.get("kind") or "").strip().lower()
        if raw_mode == "cli_acp" or raw_kind == "cli_acp":
            kind = "cli_acp"
            mode = "cli_acp"
        else:
            if raw_kind and raw_kind not in ("native", "local"):
                raise FallbackValidationError("'kind' must be 'native', 'local', or 'cli_acp'.", code="INVALID_KIND")
            kind = raw_kind or ("local" if raw_mode == "local_llm" else (str(preset["kind"]) if preset else ("local" if provider in LOCAL_PROVIDER_IDS else "native")))
            mode = "local_llm" if kind == "local" else "native_api"

        raw_id = str(raw.get("id") or "").strip()
        if raw_id:
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_\-:.]{0,63}", raw_id):
                raise FallbackValidationError("Invalid runner id.", code="INVALID_RUNNER_ID")
            rid = normalize_provider_id(raw_id) if raw_id.lower() in PROVIDER_ALIASES else raw_id
        else:
            rid = provider

        if kind == "cli_acp":
            base_url = validate_endpoint_url(str(raw.get("base_url") or ""), allow_empty=True)
            protocol = "acp"
        else:
            base_url_in = str(raw.get("base_url") or (preset.get("base_url") if preset else "") or "").strip()
            base_url = validate_endpoint_url(base_url_in, allow_empty=False)
            protocol = str(raw.get("protocol") or (preset.get("protocol") if preset else "") or "openai").strip().lower()
            if protocol not in ("openai", "gemini", "anthropic", "ollama"):
                raise FallbackValidationError(
                    "'protocol' must be one of: openai, gemini, anthropic, ollama.",
                    code="INVALID_PROTOCOL",
                )

        timeout_sec = validate_timeout_sec(
            raw.get("timeout_sec"),
            default=DEFAULT_RUNNER_TIMEOUT_SEC,
            min_sec=MIN_RUNNER_TIMEOUT_SEC,
            max_sec=MAX_RUNNER_TIMEOUT_SEC,
        )

        enabled_val = raw.get("enabled", True)
        if not isinstance(enabled_val, bool):
            raise FallbackValidationError("'enabled' must be a boolean.", code="INVALID_ENABLED")

        model = str(raw.get("model") or (preset.get("default_model") if preset else "") or "").strip()[:128]
        if not model:
            raise FallbackValidationError("'model' is required.", code="MISSING_MODEL")

        name = sanitize_text_zero_pii(
            str(raw.get("name") or (preset.get("name") if preset else "") or f"{provider} ({kind})"),
            max_len=96,
        )

        models_list: list[dict[str, str]] = []
        raw_models = raw.get("models")
        if isinstance(raw_models, list):
            for m in raw_models[:64]:
                if isinstance(m, str) and m.strip():
                    models_list.append({"id": m.strip()[:128], "name": m.strip()[:128]})
                elif isinstance(m, dict) and str(m.get("id") or "").strip():
                    mid = str(m["id"]).strip()[:128]
                    mname = str(m.get("name") or mid).strip()[:128]
                    models_list.append({"id": mid, "name": mname})
        if not models_list:
            if preset and preset.get("models"):
                models_list = copy.deepcopy(preset["models"])
                if not any(m.get("id") == model for m in models_list):
                    models_list.insert(0, {"id": model, "name": model})
            else:
                models_list = [{"id": model, "name": model}]

        extra_headers: dict[str, str] = {}
        raw_headers = raw.get("headers")
        if isinstance(raw_headers, dict):
            for hk, hv in list(raw_headers.items())[:16]:
                sk = str(hk or "").strip()
                sv = str(hv or "").strip()
                if sk and sv and sk.lower() not in ("host", "content-length"):
                    extra_headers[sk] = sv

        now = round(time.time(), 3)
        with self._lock:
            existing = self._runners.get(rid)
            if "api_key" in raw:
                in_key = str(raw.get("api_key") or "").strip()
                if in_key == "***":
                    eff_key = existing.get("api_key", "") if existing else ""
                else:
                    eff_key = in_key
            else:
                eff_key = existing.get("api_key", "") if existing else ""

            tool_id = rid if kind == "cli_acp" else (f"local:{rid}" if kind == "local" else f"native:{rid}")
            entry = {
                "id": rid,
                "tool_id": tool_id,
                "name": name,
                "kind": kind,
                "mode": mode,
                "provider": provider,
                "protocol": protocol,
                "base_url": base_url,
                "model": model,
                "models": models_list,
                "api_key": eff_key,
                "headers": extra_headers,
                "enabled": enabled_val,
                "timeout_sec": timeout_sec,
                "updated_ts": now,
            }
            self._runners[rid] = entry
            self._updated_ts = now
            self._save_locked()
            masked_entry = self._mask_runner(entry)
            all_snap = self.list_runners_masked(include_presets=True)

        self._emit_change()
        return {"ok": True, "runner": masked_entry, **all_snap}

    def delete_runner(self, runner_id: str) -> dict[str, Any]:
        rid = str(runner_id or "").strip()
        if not rid:
            raise FallbackValidationError("'runner_id' (or 'id') is required.", code="MISSING_RUNNER_ID")
        bare = rid.split(":", 1)[1].strip() if rid.startswith(("native:", "local:")) else rid
        norm_bare = normalize_provider_id(bare)
        with self._lock:
            target_key = next((k for k in (rid, bare, norm_bare) if k in self._runners), "")
            if not target_key:
                raise FallbackValidationError(f"LLM runner not found: {rid}", code="RUNNER_NOT_FOUND")
            self._runners.pop(target_key, None)
            self._updated_ts = round(time.time(), 3)
            self._save_locked()
            snap = self.list_runners_masked(include_presets=True)
        self._emit_change()
        return {"ok": True, "deleted_id": target_key, **snap}

    def build_acp_tools(self) -> list[dict[str, Any]]:
        """Expose configured Native API and Local LLM runners as selectable ACP tools."""
        tools: list[dict[str, Any]] = []
        with self._lock:
            items = [self._mask_runner(r) for r in self._runners.values()]
        for r in items:
            if not r.get("enabled", True) or r.get("kind") == "cli_acp":
                continue
            kind = str(r["kind"])
            tools.append(
                {
                    "id": str(r["tool_id"]),
                    "name": str(r["name"]),
                    "short_name": str(r["name"])[:24],
                    "kind": "local_llm" if kind == "local" else "native_api",
                    "api_kind": str(r["protocol"]),
                    "runner_id": str(r["id"]),
                    "provider": str(r["provider"]),
                    "installed": True,
                    "ready": bool(r["ready"]),
                    "auth_required": bool(r["requires_api_key"] and not r["api_key_set"]),
                    "status_label": "Ready" if r["ready"] else "API Key Required",
                    "exe": "",
                    "args": [],
                    "models": list(r.get("models") or [{"id": r["model"], "name": r["model"]}]),
                    "default_model_id": str(r["model"]),
                    "description": f"{'Local LLM' if kind == 'local' else 'Native API'} ({r['provider']})",
                }
            )
        return tools

    def probe_runner(
        self,
        runner_id: str = "",
        *,
        provider: str = "",
        base_url: str = "",
        protocol: str = "",
        api_key: str = "",
        timeout: float = 5.0,
    ) -> dict[str, Any]:
        eff_runner = self.get_runner_raw(runner_id or provider) if (runner_id or provider) else None
        eff_provider = normalize_provider_id(str(provider or (eff_runner or {}).get("provider") or ""))
        preset = ALL_LLM_PRESETS.get(eff_provider) or {}
        eff_protocol = str(protocol or (eff_runner or {}).get("protocol") or preset.get("protocol") or "openai").strip().lower()
        eff_url_raw = str(base_url or (eff_runner or {}).get("base_url") or preset.get("base_url") or "").strip()
        eff_url = validate_endpoint_url(eff_url_raw, allow_empty=False)
        eff_key = str(api_key or "").strip()
        if not eff_key or eff_key == "***":
            eff_key = str((eff_runner or {}).get("api_key") or "").strip()

        t0 = time.monotonic()
        discovered_models: list[dict[str, str]] = []
        hdrs: dict[str, str] = {}
        if eff_protocol == "ollama":
            probe_url = eff_url.rstrip("/")
            if probe_url.endswith("/v1"):
                probe_url = probe_url[:-3]
            probe_url = probe_url + "/api/tags"
        elif eff_protocol == "gemini":
            probe_url = eff_url.rstrip("/") + "/models"
            if eff_key:
                hdrs["x-goog-api-key"] = eff_key
        elif eff_protocol == "anthropic":
            probe_url = eff_url.rstrip("/") + "/models"
            if eff_key:
                hdrs["x-api-key"] = eff_key
            hdrs["anthropic-version"] = "2023-06-01"
        else:
            probe_url = eff_url.rstrip("/")
            if not probe_url.endswith("/models"):
                probe_url = probe_url + "/models"
            if eff_key:
                hdrs["Authorization"] = f"Bearer {eff_key}"

        eff_timeout = validate_timeout_sec(timeout, default=5.0, min_sec=0.2, max_sec=60.0)
        try:
            st, data = _http_request_json(
                "GET",
                probe_url,
                payload=None,
                headers=hdrs,
                timeout=eff_timeout,
                provider=eff_provider,
            )
            if isinstance(data, dict):
                if isinstance(data.get("models"), list):
                    for m in data["models"][:64]:
                        if isinstance(m, dict):
                            mid = str(m.get("name") or m.get("id") or "").strip()
                            if mid.startswith("models/"):
                                mid = mid.split("/", 1)[1]
                            if mid:
                                discovered_models.append({"id": mid, "name": str(m.get("displayName") or mid)})
                elif isinstance(data.get("data"), list):
                    for m in data["data"][:64]:
                        if isinstance(m, dict) and str(m.get("id") or "").strip():
                            mid = str(m["id"]).strip()
                            discovered_models.append({"id": mid, "name": mid})
            latency_ms = max(1, int(round((time.monotonic() - t0) * 1000.0)))
            return {
                "ok": True,
                "reachable": True,
                "http_status": st,
                "provider": eff_provider,
                "protocol": eff_protocol,
                "base_url": eff_url,
                "models": discovered_models,
                "latency_ms": latency_ms,
            }
        except FallbackValidationError:
            raise
        except Exception as exc:
            latency_ms = max(1, int(round((time.monotonic() - t0) * 1000.0)))
            return {
                "ok": False,
                "reachable": False,
                "http_status": extract_http_status(exc),
                "provider": eff_provider,
                "protocol": eff_protocol,
                "base_url": eff_url,
                "models": [],
                "latency_ms": latency_ms,
                "error": sanitize_text_zero_pii(str(exc), max_len=240),
            }

    def scan_local_models(
        self,
        *,
        provider: str = "",
        base_url: str = "",
        timeout_sec: float = 1.5,
    ) -> dict[str, Any]:
        """Scan local LLM servers (Ollama, LM Studio, llama.cpp, vLLM, and saved local runners) in parallel."""
        t0 = time.monotonic()
        eff_timeout = validate_timeout_sec(timeout_sec, default=1.5, min_sec=0.2, max_sec=30.0)
        targets: list[dict[str, str]] = []
        seen_urls: set[tuple[str, str]] = set()

        clean_prov = normalize_provider_id(provider) if provider else ""
        clean_url = validate_endpoint_url(base_url, allow_empty=True) if base_url else ""

        if clean_prov or clean_url:
            preset = LOCAL_LLM_PRESETS.get(clean_prov) or {}
            t_url = clean_url or str(preset.get("base_url") or "")
            if not t_url:
                raise FallbackValidationError("base_url or valid local provider is required.", code="INVALID_BASE_URL")
            t_proto = str(preset.get("protocol") or ("ollama" if clean_prov == "ollama" else "openai"))
            targets.append({"provider": clean_prov or "local_openai", "base_url": t_url, "protocol": t_proto})
        else:
            with self._lock:
                saved_locals = [dict(r) for r in self._runners.values() if str(r.get("kind") or "") == "local"]
            for sr in saved_locals:
                sp = normalize_provider_id(str(sr.get("provider") or "local_openai"))
                su = str(sr.get("base_url") or "").strip().rstrip("/")
                if su and (sp, su) not in seen_urls:
                    seen_urls.add((sp, su))
                    targets.append({"provider": sp, "base_url": su, "protocol": str(sr.get("protocol") or "openai")})
            for pid in ("ollama", "lmstudio", "llama_cpp", "vllm"):
                p = LOCAL_LLM_PRESETS[pid]
                su = str(p["base_url"]).rstrip("/")
                if (pid, su) not in seen_urls:
                    seen_urls.add((pid, su))
                    targets.append({"provider": pid, "base_url": su, "protocol": str(p["protocol"])})

        def _probe_one(tgt: dict[str, str]) -> dict[str, Any]:
            return self.probe_runner(
                provider=tgt["provider"],
                base_url=tgt["base_url"],
                protocol=tgt["protocol"],
                timeout=eff_timeout,
            )

        provider_results: list[dict[str, Any]] = []
        if len(targets) == 1:
            provider_results.append(_probe_one(targets[0]))
        elif targets:
            with concurrent.futures.ThreadPoolExecutor(max_workers=min(6, len(targets))) as ex:
                futs = [ex.submit(_probe_one, t) for t in targets]
                for fut in futs:
                    try:
                        provider_results.append(fut.result(timeout=eff_timeout + 2.0))
                    except Exception:
                        pass

        all_models: list[dict[str, Any]] = []
        reachable_count = 0
        for pr in provider_results:
            if pr.get("reachable"):
                reachable_count += 1
                for m in pr.get("models") or []:
                    all_models.append(
                        {
                            "id": str(m.get("id") or ""),
                            "name": str(m.get("name") or m.get("id") or ""),
                            "provider": str(pr.get("provider") or ""),
                            "base_url": str(pr.get("base_url") or ""),
                            "tool_id": f"local:{pr.get('provider') or 'local_openai'}",
                        }
                    )
        total_ms = max(1, int(round((time.monotonic() - t0) * 1000.0)))
        return {
            "ok": True,
            "providers": provider_results,
            "models": all_models,
            "reachable_count": reachable_count,
            "latency_ms": total_ms,
        }

    def execute_single_runner(
        self,
        runner: dict[str, Any],
        prompt: str,
        *,
        system_prompt: str = "",
        model_override: str = "",
        timeout: float | None = None,
        cwd: str = "",
        enable_tools: bool = False,
        max_tool_steps: int = DEFAULT_MAX_TOOL_STEPS,
        permission_broker: Callable[[str, dict[str, Any]], bool] | None = None,
        mcp_session: Any = None,
    ) -> dict[str, Any]:
        t0 = time.monotonic()
        provider = normalize_provider_id(str(runner.get("provider") or ""))
        kind = str(runner.get("kind") or ("local" if provider in LOCAL_PROVIDER_IDS else "native")).strip().lower()
        preset = ALL_LLM_PRESETS.get(provider) or {}
        protocol = str(runner.get("protocol") or preset.get("protocol") or "openai").strip().lower()
        base_url = validate_endpoint_url(str(runner.get("base_url") or preset.get("base_url") or ""), allow_empty=False)
        model = str(model_override or runner.get("model") or preset.get("default_model") or "").strip()
        if not model:
            raise FallbackValidationError("Model is required for LLM execution.", code="MISSING_MODEL")
        api_key = str(runner.get("api_key") or "").strip()
        requires_key = bool(preset.get("requires_api_key", kind != "local"))
        if requires_key and not api_key:
            raise RuntimeError(f"API key not configured for provider '{provider}'.")
        eff_timeout = float(timeout or runner.get("timeout_sec") or DEFAULT_RUNNER_TIMEOUT_SEC)
        extra_headers = dict(runner.get("headers") or {}) if isinstance(runner.get("headers"), dict) else {}

        eff_max_steps = max(0, min(MAX_TOOL_STEPS_CAP, int(max_tool_steps if max_tool_steps is not None else DEFAULT_MAX_TOOL_STEPS)))
        mcp_specs = list(getattr(mcp_session, "tool_specs", []) or []) if mcp_session is not None else []
        use_tools = bool(enable_tools and eff_max_steps > 0 and ((cwd and os.path.isdir(cwd)) or mcp_specs))
        executor = WorkspaceToolExecutor(cwd or os.getcwd(), permission_broker=permission_broker, hooks=self._hooks, mcp_session=mcp_session) if use_tools else None
        tool_calls_log: list[dict[str, Any]] = []
        tools_fallback_text_only = False

        # 1. Official Google Gemini REST API (key sent via x-goog-api-key header, never in URL query!)
        if protocol == "gemini" or provider == "gemini":
            ep = base_url if base_url.endswith(":generateContent") else f"{base_url}/models/{urllib.parse.quote(model, safe='')}:generateContent"
            hdrs = {**extra_headers, "x-goog-api-key": api_key}
            contents: list[dict[str, Any]] = [{"role": "user", "parts": [{"text": str(prompt or "")}]}]
            total_toks = 0
            step = 0
            tools_active = use_tools
            while True:
                body: dict[str, Any] = {"contents": contents}
                if system_prompt:
                    body["systemInstruction"] = {"parts": [{"text": str(system_prompt)}]}
                if tools_active:
                    body["tools"] = _gemini_tools_schema(mcp_specs)
                try:
                    _, data = _http_request_json("POST", ep, body, headers=hdrs, timeout=eff_timeout, provider=provider, model=model)
                except RunnerHttpError as he:
                    if tools_active and step == 0 and _is_tools_unsupported_http_error(he):
                        tools_active = False
                        tools_fallback_text_only = True
                        continue
                    raise
                if not isinstance(data, dict):
                    raise RuntimeError("Invalid JSON response from Gemini API.")
                usage = data.get("usageMetadata") if isinstance(data.get("usageMetadata"), dict) else {}
                total_toks += int(usage.get("totalTokenCount") or 0)
                cands = data.get("candidates") or []
                parts = ((cands[0].get("content") or {}).get("parts") or []) if (cands and isinstance(cands[0], dict)) else []
                fn_calls = [p["functionCall"] for p in parts if isinstance(p, dict) and isinstance(p.get("functionCall"), dict)]
                if tools_active and executor is not None and fn_calls and step < eff_max_steps:
                    step += 1
                    contents.append({"role": "model", "parts": parts})
                    resp_parts: list[dict[str, Any]] = []
                    for fc in fn_calls:
                        fn_name = str(fc.get("name") or "")
                        fn_args = fc.get("args") if isinstance(fc.get("args"), dict) else {}
                        t_res = executor.execute(fn_name, fn_args)
                        tool_calls_log.append({"step": step, "tool": fn_name, "ok": bool(t_res.get("ok"))})
                        resp_parts.append({"functionResponse": {"name": fn_name, "response": t_res}})
                    contents.append({"role": "user", "parts": resp_parts})
                    continue
                parts_txt = [str(p["text"]) for p in parts if isinstance(p, dict) and p.get("text")]
                return {
                    "text": "\n".join(parts_txt).strip(),
                    "tokens_used": total_toks,
                    "context_size": 1048576,
                    "media": [],
                    "provider": provider,
                    "model": model,
                    "runner_id": str(runner.get("id") or provider),
                    "latency_ms": max(1, int(round((time.monotonic() - t0) * 1000.0))),
                    "tool_steps": step,
                    "tool_calls_log": tool_calls_log,
                    "tools_fallback_text_only": tools_fallback_text_only,
                }

        # 2. Official Anthropic Messages API
        if protocol == "anthropic" or provider == "anthropic":
            ep = base_url if base_url.endswith("/messages") else f"{base_url}/messages"
            hdrs = {
                **extra_headers,
                "x-api-key": api_key,
                "anthropic-version": "2023-06-01",
            }
            messages: list[dict[str, Any]] = [{"role": "user", "content": str(prompt or "")}]
            total_toks = 0
            step = 0
            tools_active = use_tools
            while True:
                body = {
                    "model": model,
                    "max_tokens": int(runner.get("max_tokens") or 4096),
                    "messages": messages,
                }
                if system_prompt:
                    body["system"] = str(system_prompt)
                if tools_active:
                    body["tools"] = _anthropic_tools_schema(mcp_specs)
                try:
                    _, data = _http_request_json("POST", ep, body, headers=hdrs, timeout=eff_timeout, provider=provider, model=model)
                except RunnerHttpError as he:
                    if tools_active and step == 0 and _is_tools_unsupported_http_error(he):
                        tools_active = False
                        tools_fallback_text_only = True
                        continue
                    raise
                if not isinstance(data, dict):
                    raise RuntimeError("Invalid JSON response from Anthropic API.")
                usage = data.get("usage") if isinstance(data.get("usage"), dict) else {}
                total_toks += int(usage.get("input_tokens") or 0) + int(usage.get("output_tokens") or 0)
                blocks = data.get("content") or []
                tool_uses = [b for b in blocks if isinstance(b, dict) and b.get("type") == "tool_use"]
                if tools_active and executor is not None and tool_uses and step < eff_max_steps:
                    step += 1
                    messages.append({"role": "assistant", "content": blocks})
                    results_blocks: list[dict[str, Any]] = []
                    for tu in tool_uses:
                        fn_name = str(tu.get("name") or "")
                        fn_args = tu.get("input") if isinstance(tu.get("input"), dict) else {}
                        t_res = executor.execute(fn_name, fn_args)
                        tool_calls_log.append({"step": step, "tool": fn_name, "ok": bool(t_res.get("ok"))})
                        results_blocks.append(
                            {
                                "type": "tool_result",
                                "tool_use_id": str(tu.get("id") or f"tu_{step}"),
                                "content": json.dumps(t_res, ensure_ascii=False),
                            }
                        )
                    messages.append({"role": "user", "content": results_blocks})
                    continue
                parts_txt = [str(b.get("text") or "") for b in blocks if isinstance(b, dict) and b.get("type") == "text" and b.get("text")]
                return {
                    "text": "\n".join(parts_txt).strip(),
                    "tokens_used": total_toks,
                    "context_size": 200000,
                    "media": [],
                    "provider": provider,
                    "model": model,
                    "runner_id": str(runner.get("id") or provider),
                    "latency_ms": max(1, int(round((time.monotonic() - t0) * 1000.0))),
                    "tool_steps": step,
                    "tool_calls_log": tool_calls_log,
                    "tools_fallback_text_only": tools_fallback_text_only,
                }

        # 3. Official Ollama Native Local API (/api/chat)
        if protocol == "ollama" and not base_url.endswith("/v1") and not base_url.endswith("/chat/completions"):
            ep = base_url if base_url.endswith("/api/chat") else f"{base_url}/api/chat"
            msgs_ol: list[dict[str, Any]] = []
            if system_prompt:
                msgs_ol.append({"role": "system", "content": str(system_prompt)})
            msgs_ol.append({"role": "user", "content": str(prompt or "")})
            total_toks = 0
            step = 0
            tools_active = use_tools
            while True:
                body = {"model": model, "messages": msgs_ol, "stream": False}
                if tools_active:
                    body["tools"] = _openai_tools_schema(mcp_specs)
                try:
                    _, data = _http_request_json("POST", ep, body, headers=extra_headers, timeout=eff_timeout, provider=provider, model=model)
                except RunnerHttpError as he:
                    if tools_active and step == 0 and _is_tools_unsupported_http_error(he):
                        tools_active = False
                        tools_fallback_text_only = True
                        continue
                    raise
                if not isinstance(data, dict):
                    raise RuntimeError("Invalid JSON response from Ollama.")
                total_toks += int(data.get("prompt_eval_count") or 0) + int(data.get("eval_count") or 0)
                msg_obj = data.get("message") if isinstance(data.get("message"), dict) else {}
                tcalls = msg_obj.get("tool_calls") if isinstance(msg_obj.get("tool_calls"), list) else []
                if tools_active and executor is not None and tcalls and step < eff_max_steps:
                    step += 1
                    msgs_ol.append(msg_obj)
                    for tc in tcalls:
                        fn_obj = tc.get("function") if isinstance(tc, dict) and isinstance(tc.get("function"), dict) else {}
                        fn_name = str(fn_obj.get("name") or "")
                        raw_args = fn_obj.get("arguments")
                        if isinstance(raw_args, str):
                            try:
                                fn_args = json.loads(raw_args)
                            except Exception:
                                fn_args = {}
                        elif isinstance(raw_args, dict):
                            fn_args = raw_args
                        else:
                            fn_args = {}
                        t_res = executor.execute(fn_name, fn_args)
                        tool_calls_log.append({"step": step, "tool": fn_name, "ok": bool(t_res.get("ok"))})
                        msgs_ol.append({"role": "tool", "content": json.dumps(t_res, ensure_ascii=False)})
                    continue
                txt = str(msg_obj.get("content") or data.get("response") or "").strip()
                return {
                    "text": txt,
                    "tokens_used": total_toks,
                    "context_size": 32768,
                    "media": [],
                    "provider": provider,
                    "model": model,
                    "runner_id": str(runner.get("id") or provider),
                    "latency_ms": max(1, int(round((time.monotonic() - t0) * 1000.0))),
                    "tool_steps": step,
                    "tool_calls_log": tool_calls_log,
                    "tools_fallback_text_only": tools_fallback_text_only,
                }

        # 4. Official OpenAI-Compatible API (OpenAI, OpenRouter, DeepSeek, Groq, LM Studio, llama.cpp, vLLM, Local)
        ep = base_url if base_url.endswith("/chat/completions") else f"{base_url}/chat/completions"
        hdrs = dict(extra_headers)
        if api_key:
            hdrs["Authorization"] = f"Bearer {api_key}"
        msgs_oa: list[dict[str, Any]] = []
        if system_prompt:
            msgs_oa.append({"role": "system", "content": str(system_prompt)})
        msgs_oa.append({"role": "user", "content": str(prompt or "")})
        total_toks = 0
        step = 0
        tools_active = use_tools
        while True:
            body = {"model": model, "messages": msgs_oa}
            if tools_active:
                body["tools"] = _openai_tools_schema(mcp_specs)
                body["tool_choice"] = "auto"
            try:
                _, data = _http_request_json("POST", ep, body, headers=hdrs, timeout=eff_timeout, provider=provider, model=model)
            except RunnerHttpError as he:
                if tools_active and step == 0 and _is_tools_unsupported_http_error(he):
                    tools_active = False
                    tools_fallback_text_only = True
                    continue
                raise
            if not isinstance(data, dict):
                raise RuntimeError(f"Invalid JSON response from {provider or 'OpenAI-compatible'} endpoint.")
            usage = data.get("usage") if isinstance(data.get("usage"), dict) else {}
            total_toks += int(usage.get("total_tokens") or 0)
            choices = data.get("choices") or []
            msg_o = (choices[0].get("message") or {}) if (choices and isinstance(choices[0], dict)) else {}
            tcalls = msg_o.get("tool_calls") if isinstance(msg_o.get("tool_calls"), list) else []
            if tools_active and executor is not None and tcalls and step < eff_max_steps:
                step += 1
                msgs_oa.append(msg_o)
                for tc in tcalls:
                    tc_id = str(tc.get("id") or f"call_{step}") if isinstance(tc, dict) else f"call_{step}"
                    fn_obj = tc.get("function") if isinstance(tc, dict) and isinstance(tc.get("function"), dict) else {}
                    fn_name = str(fn_obj.get("name") or "")
                    raw_args = fn_obj.get("arguments")
                    if isinstance(raw_args, str):
                        try:
                            fn_args = json.loads(raw_args)
                        except Exception:
                            fn_args = {}
                    elif isinstance(raw_args, dict):
                        fn_args = raw_args
                    else:
                        fn_args = {}
                    t_res = executor.execute(fn_name, fn_args)
                    tool_calls_log.append({"step": step, "tool": fn_name, "ok": bool(t_res.get("ok"))})
                    msgs_oa.append(
                        {
                            "role": "tool",
                            "tool_call_id": tc_id,
                            "content": json.dumps(t_res, ensure_ascii=False),
                        }
                    )
                continue
            txt = str(msg_o.get("content") or "").strip()
            return {
                "text": txt,
                "tokens_used": total_toks,
                "context_size": 128000,
                "media": [],
                "provider": provider,
                "model": model,
                "runner_id": str(runner.get("id") or provider),
                "latency_ms": max(1, int(round((time.monotonic() - t0) * 1000.0))),
                "tool_steps": step,
                "tool_calls_log": tool_calls_log,
                "tools_fallback_text_only": tools_fallback_text_only,
            }

    def run_with_fallback(
        self,
        fallback_mgr: QuotaFallbackManager,
        *,
        runner_id: str = "",
        provider: str = "",
        model: str = "",
        prompt: str = "",
        system_prompt: str = "",
        use_fallback: bool = True,
        is_test: bool = False,
        timeout: float | None = None,
        inline_runner: dict[str, Any] | None = None,
        cwd: str = "",
        enable_tools: bool = False,
        max_tool_steps: int = DEFAULT_MAX_TOOL_STEPS,
        permission_broker: Callable[[str, dict[str, Any]], bool] | None = None,
        executor_override: Callable[[dict[str, Any], str, str, str], dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        clean_prompt = str(prompt or "").strip()
        if not clean_prompt:
            raise FallbackValidationError("'prompt' is required.", code="MISSING_PROMPT")

        allow_fb = bool(use_fallback) and not bool(is_test)
        primary_runner = inline_runner if isinstance(inline_runner, dict) else self.get_runner_raw(runner_id or provider)
        eff_provider = normalize_provider_id(str(provider or (primary_runner or {}).get("provider") or ""))
        eff_model = str(model or (primary_runner or {}).get("model") or "").strip()
        eff_tool_id = str((primary_runner or {}).get("tool_id") or "")
        if not eff_provider and primary_runner is None:
            raise FallbackValidationError("Target runner_id, provider, or base_url is required.", code="MISSING_RUNNER")
        if primary_runner is None and not allow_fb:
            raise FallbackValidationError(
                f"LLM runner '{runner_id or provider}' is not configured. Provide base_url/model or save it first.",
                code="RUNNER_NOT_CONFIGURED",
            )

        candidates = fallback_mgr.build_execution_candidates(
            primary_provider=eff_provider,
            primary_model=eff_model,
            primary_tool_id=eff_tool_id,
            allow_fallback=allow_fb,
        )

        attempts: list[dict[str, Any]] = []
        last_quota_err: str = ""
        any_quota_block = False
        last_runtime_exc: Exception | None = None

        for cand in candidates:
            c_prov = normalize_provider_id(str(cand.get("provider") or ""))
            c_mod = str(cand.get("model") or "").strip()
            c_tid = str(cand.get("tool_id") or "").strip()

            if allow_fb:
                cd_hit = fallback_mgr.is_in_cooldown(c_prov, c_mod, tool_id=c_tid)
                if cd_hit is not None:
                    any_quota_block = True
                    last_quota_err = str(cd_hit.get("reason") or "cooldown_active")
                    attempts.append(
                        {
                            "provider": c_prov,
                            "model": c_mod,
                            "status": "skipped_cooldown",
                            "remaining_sec": int(cd_hit.get("remaining_sec") or 0),
                            "reason": sanitize_text_zero_pii(last_quota_err, max_len=160),
                        }
                    )
                    continue

            cand_runner = (
                primary_runner
                if (not cand.get("is_fallback") and primary_runner is not None)
                else (self.get_runner_raw(c_tid or c_prov) or self.get_runner_raw(c_prov))
            )
            if cand_runner is None:
                attempts.append(
                    {
                        "provider": c_prov,
                        "model": c_mod,
                        "status": "skipped_unconfigured",
                        "reason": "Runner not configured.",
                    }
                )
                continue

            try:
                if executor_override is not None:
                    res = executor_override(cand_runner, clean_prompt, system_prompt, c_mod or str(cand_runner.get("model") or ""))
                else:
                    res = self.execute_single_runner(
                        cand_runner,
                        clean_prompt,
                        system_prompt=system_prompt,
                        model_override=c_mod,
                        timeout=timeout,
                        cwd=cwd,
                        enable_tools=enable_tools,
                        max_tool_steps=max_tool_steps,
                        permission_broker=permission_broker,
                    )
                if cand.get("is_fallback"):
                    fallback_mgr.record_history(
                        event="fallback_success",
                        from_provider=eff_provider,
                        from_model=eff_model,
                        to_provider=c_prov,
                        to_model=str(res.get("model") or c_mod),
                        category="quota" if any_quota_block else "unavailable",
                        reason=last_quota_err,
                    )
                attempts.append(
                    {
                        "provider": c_prov,
                        "model": str(res.get("model") or c_mod or cand_runner.get("model") or ""),
                        "status": "ok",
                        "is_fallback": bool(cand.get("is_fallback", False)),
                    }
                )
                return {
                    "ok": True,
                    **res,
                    "fallback_used": bool(cand.get("is_fallback", False)),
                    "attempts": attempts,
                    "active_cooldowns": fallback_mgr.list_active_cooldowns(),
                }
            except Exception as exc:
                if not allow_fb:
                    # Connectivity test or use_fallback=False: NEVER mark cooldown and NEVER mask as RUNNER_NOT_CONFIGURED
                    raise
                should_fb, cat, clean_reason = classify_fallback_error(exc)
                if should_fb:
                    any_quota_block = any_quota_block or (cat == "quota")
                    last_quota_err = clean_reason
                    last_runtime_exc = exc
                    st_code = extract_http_status(exc) or (429 if cat == "quota" else 503)
                    fallback_mgr.mark_cooldown(
                        c_prov,
                        c_mod or str(cand_runner.get("model") or ""),
                        reason=clean_reason,
                        tool_id=c_tid or str(cand_runner.get("tool_id") or ""),
                        http_status=st_code,
                        category=cat,
                    )
                    attempts.append(
                        {
                            "provider": c_prov,
                            "model": c_mod or str(cand_runner.get("model") or ""),
                            "status": "quota_cooldown" if cat == "quota" else "unavailable_cooldown",
                            "category": cat,
                            "http_status": st_code,
                            "reason": clean_reason,
                        }
                    )
                    continue
                if cand.get("is_fallback"):
                    last_runtime_exc = exc
                    attempts.append(
                        {
                            "provider": c_prov,
                            "model": c_mod,
                            "status": "error",
                            "reason": sanitize_text_zero_pii(str(exc), max_len=160),
                        }
                    )
                    continue
                raise

        if any_quota_block:
            cds = fallback_mgr.list_active_cooldowns()
            retry_after = min((int(c.get("remaining_sec") or 0) for c in cds), default=60)
            raise QuotaCooldownActiveError(
                sanitize_text_zero_pii(
                    last_quota_err or "All configured providers are currently in quota cooldown.",
                    max_len=240,
                ),
                provider=eff_provider,
                model=eff_model,
                retry_after_sec=retry_after,
                active_cooldowns=cds,
                attempts=attempts,
            )

        if last_runtime_exc is not None:
            raise last_runtime_exc

        raise FallbackValidationError(
            f"No configured LLM runner available for '{runner_id or provider}'.",
            code="RUNNER_NOT_CONFIGURED",
        )
