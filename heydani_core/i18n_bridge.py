"""Shared 7-language i18n bridge for `heydani_core`.

Delegates to the shared top-level `i18n.py` (en, vi, fr, de, ja, ko, zh) when available,
and falls back safely to pure-Python 7-language normalization so `heydani_core` remains
importable standalone across Windows, macOS, and Linux with zero PII.
"""

from __future__ import annotations

from typing import Any

from .hooks import DEFAULT_HOOKS

CORE_SUPPORTED_LANGS: tuple[str, ...] = ("en", "vi", "fr", "de", "ja", "ko", "zh")
CORE_DEFAULT_LANG: str = "en"

try:
    import i18n as _shared_i18n  # type: ignore
except Exception:
    _shared_i18n = None


def normalize_core_lang(lang: str | None) -> str:
    """Normalize a locale string to one of the 7 supported languages (default: `en`)."""
    if _shared_i18n is not None:
        fn = getattr(_shared_i18n, "normalize_lang", None)
        if callable(fn):
            try:
                norm = str(fn(lang) or CORE_DEFAULT_LANG).strip().lower()
                if norm in CORE_SUPPORTED_LANGS:
                    return norm
            except Exception:
                pass
    raw = str(lang or "").strip().lower()
    if not raw:
        return CORE_DEFAULT_LANG
    base = raw.split("-")[0].split("_")[0]
    return base if base in CORE_SUPPORTED_LANGS else CORE_DEFAULT_LANG


def core_t(
    key: str,
    lang: str | None = None,
    *,
    hooks: Any = None,
    **kwargs: Any,
) -> str:
    """Translate a key via optional `translate` hook, then shared `i18n.t`, then key fallback."""
    code = normalize_core_lang(lang)
    eff_hooks = hooks if hooks is not None else DEFAULT_HOOKS
    override = eff_hooks.resolve_first("translate", code, key, dict(kwargs))
    if isinstance(override, str) and override:
        try:
            return override.format(**kwargs) if kwargs else override
        except Exception:
            return override
    if _shared_i18n is not None:
        fn = getattr(_shared_i18n, "t", None)
        if callable(fn):
            try:
                return str(fn(key, code, **kwargs))
            except Exception:
                pass
    if kwargs:
        try:
            return str(key).format(**kwargs)
        except Exception:
            return str(key)
    return str(key)


__all__ = [
    "CORE_SUPPORTED_LANGS",
    "CORE_DEFAULT_LANG",
    "normalize_core_lang",
    "core_t",
]
