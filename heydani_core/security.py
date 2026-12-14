"""Security utilities for Hey Dani Agent Studio (`heydani_core.security`).

Provides generic, Zero-PII secret redaction (`SecretMaskingFilter`) and
qualified model-spec parsing (`parse_leader_model_spec`) so `heydani_core`
operates completely standalone without any closed-source team/relay dependency.
"""

from __future__ import annotations

import re
from typing import Any


class SecretMaskingFilter:
    """Generic secret & local-path redaction filter for logs, exports, and snapshots."""

    REDACTED = "[REDACTED_SECRET]"

    SENSITIVE_KEYS: frozenset[str] = frozenset(
        {
            "api_key",
            "apikey",
            "api_secret",
            "secret",
            "secret_key",
            "token",
            "access_token",
            "refresh_token",
            "session_token",
            "auth_token",
            "id_token",
            "bearer",
            "authorization",
            "password",
            "passwd",
            "pwd",
            "private_key",
            "priv_key",
            "shared_secret",
            "client_secret",
            "webhook_secret",
            "license_key",
            "cookie",
            "set_cookie",
            "credential",
            "credentials",
            "gemini_api_key",
            "openai_api_key",
            "anthropic_api_key",
        }
    )

    _SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
        (
            re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----"),
            REDACTED,
        ),
        (re.compile(r"(?i)\bBearer\s+[A-Za-z0-9\-._~+/]+=*"), f"Bearer {REDACTED}"),
        (re.compile(r"\bsk-(?:proj-|ant-|live-|test-)?[A-Za-z0-9_\-]{12,}\b"), REDACTED),
        (re.compile(r"\bAIza[0-9A-Za-z\-_]{20,}\b"), REDACTED),
        (re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}\b"), REDACTED),
        (re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"), REDACTED),
        (re.compile(r"\bxox[baprs]-[A-Za-z0-9\-]{10,}\b"), REDACTED),
        (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), REDACTED),
        (re.compile(r"\beyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\b"), REDACTED),
        (
            re.compile(
                r"(?i)\b(api[_-]?key|access[_-]?token|session[_-]?token|refresh[_-]?token|"
                r"auth[_-]?token|client[_-]?secret|secret[_-]?key|password|passwd|pwd)"
                r"(\s*[:=]\s*['\"]?)([^\s'\",;}{]{6,})(['\"]?)"
            ),
            r"\1\2" + REDACTED + r"\4",
        ),
    )

    _PATH_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
        (re.compile(r"(?i)\bfile://[^\s\"'<>|]+"), REDACTED),
        (re.compile(r"(?<![A-Za-z0-9_])[A-Za-z]:(?:\\|/)[^\s\"'<>|]*"), REDACTED),
        (re.compile(r"(?<![A-Za-z0-9_:])\\\\[A-Za-z0-9._-]+\\[^\s\"'<>|]+"), REDACTED),
        (
            re.compile(
                r"(?<![A-Za-z0-9_])(?:/Users/|/home/|/root/|/var/|/etc/|/tmp/|/opt/|/mnt/|/Volumes/|/private/)[^\s\"'<>|]+"
            ),
            REDACTED,
        ),
        (re.compile(r"(?:^|[\s\"'/\\])(\.env(?:\.[A-Za-z0-9_-]+)?|\.ssh[/\\][^\s\"']+)"), " " + REDACTED),
    )

    @classmethod
    def mask_text(cls, text: str, mask_paths: bool = True) -> str:
        out = str(text or "")
        if not out:
            return out
        for pat, repl in cls._SECRET_PATTERNS:
            out = pat.sub(repl, out)
        if mask_paths:
            for pat, repl in cls._PATH_PATTERNS:
                out = pat.sub(repl, out)
        return out

    @classmethod
    def mask_object(cls, obj: Any, mask_paths: bool = True) -> Any:
        if obj is None or isinstance(obj, (bool, int, float)):
            return obj
        if isinstance(obj, str):
            return cls.mask_text(obj, mask_paths=mask_paths)
        if isinstance(obj, list):
            return [cls.mask_object(item, mask_paths=mask_paths) for item in obj]
        if isinstance(obj, tuple):
            return [cls.mask_object(item, mask_paths=mask_paths) for item in obj]
        if isinstance(obj, dict):
            res: dict[str, Any] = {}
            for k, v in obj.items():
                kl = str(k).strip().lower()
                if kl in cls.SENSITIVE_KEYS or any(
                    tok in kl
                    for tok in (
                        "api_key",
                        "apikey",
                        "secret",
                        "password",
                        "passwd",
                        "private_key",
                        "session_token",
                        "access_token",
                        "refresh_token",
                    )
                ):
                    if isinstance(v, bool):
                        res[k] = v
                    else:
                        res[k] = cls.REDACTED if v not in (None, "") else ""
                elif mask_paths and kl in ("cwd", "exe", "path", "transcript_path", "key_path"):
                    res[k] = cls.REDACTED if v not in (None, "") else ""
                else:
                    res[k] = cls.mask_object(v, mask_paths=mask_paths)
            return res
        return cls.mask_text(str(obj), mask_paths=mask_paths)


def parse_leader_model_spec(
    model_spec: str,
    fallback_tool_id: str = "",
    known_tool_ids: set[str] | None = None,
) -> tuple[str, str]:
    """Parse optional qualified model spec (`leader:<tool>::<model>` or `leader:api:<id>:<model>`)."""
    raw = str(model_spec or "").strip()
    fb_tool = str(fallback_tool_id or "").strip()
    while raw.lower().startswith("leader:"):
        raw = raw[7:].strip()
    if not raw:
        return fb_tool, ""
    known_lower = {k.lower(): k for k in (known_tool_ids or set()) if k}
    if "::" in raw:
        t_part, m_part = raw.split("::", 1)
        t_clean = t_part.strip()
        m_clean = m_part.strip()
        if t_clean:
            return known_lower.get(t_clean.lower(), t_clean), m_clean
        return fb_tool, m_clean
    if raw.lower().startswith("api:"):
        parts = raw.split(":", 2)
        if len(parts) == 3 and parts[2].strip():
            t_cand = f"{parts[0]}:{parts[1]}".strip()
            return known_lower.get(t_cand.lower(), t_cand), parts[2].strip()
        return known_lower.get(raw.lower(), raw), ""
    if ":" in raw:
        cand_t, cand_m = raw.split(":", 1)
        ct = cand_t.strip()
        cm = cand_m.strip()
        if ct and (
            (known_tool_ids is None and ct.lower() != "api")
            or (known_tool_ids is not None and ct.lower() in known_lower)
        ):
            return known_lower.get(ct.lower(), ct), cm
    if known_tool_ids is not None and raw.lower() in known_lower:
        return known_lower[raw.lower()], ""
    return fb_tool, raw


__all__ = ["SecretMaskingFilter", "parse_leader_model_spec"]
