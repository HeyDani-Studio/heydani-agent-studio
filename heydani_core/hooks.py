"""Extension hook interfaces and registry for the shared Hey Dani PC core (`heydani_core`).

Design principles:
- 100% Zero-PII & Public-safe: contains zero product-private logic, zero personal paths,
  and zero colored emojis.
- Multi-OS (Windows / macOS / Linux) and thread-safe (`threading.RLock`).
- Strict per-instance isolation: passing `CoreHooks()` or `hooks=None` creates an isolated
  hook bundle that never leaks to or reads from the global `DEFAULT_HOOKS` registry.
- Provides 6 No-op dataclass/interface hooks (`CoreHooks`, `TeamRelayHook`,
  `MobileBridgeHook`, `GhostDriverHook`, `LicenseHook`, `PersonalProfileHook`) alongside
  priority-ordered dynamic callbacks via `CoreHookRegistry`.
- Fault-isolated: an exception raised by any extension hook is logged and never crashes
  the core orchestrator, team engine, or fallback runner.
"""

from __future__ import annotations

import logging
import threading
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable

logger = logging.getLogger("heydani_core.hooks")

# Canonical extension points supported across `heydani_core`.
CORE_HOOK_NAMES: frozenset[str] = frozenset(
    {
        "before_prompt_dispatch",   # pipeline: (prompt: str, ctx: dict) -> str
        "after_node_output",        # observer: (event: dict) -> None
        "on_workflow_event",        # observer: (event_name: str, payload: dict) -> None
        "on_supervisor_event",      # observer: (event_type: str, wf: dict, payload: dict) -> None
        "on_fallback_event",        # observer: (event_name: str, payload: dict) -> None
        "on_team_event",            # observer: (event_name: str, payload: dict) -> None
        "resolve_extra_tools",      # collector: (ctx: dict) -> list[dict]
        "on_permission_check",      # veto/allow: (ctx: dict) -> bool | None
        "translate",                # resolver: (lang: str, key: str, kwargs: dict) -> str | None
        "on_speak",                 # observer: (text: str, interrupt: bool) -> None
    }
)

# Canonical 6 supervisor notification event types emitted by `heydani_core.engine`.
SUPERVISOR_EVENT_TYPES: frozenset[str] = frozenset(
    {
        "on_qa_pass",
        "on_qa_stuck",
        "on_gate",
        "on_output",
        "on_error",
        "on_complete",
    }
)


@dataclass(frozen=True)
class _HookEntry:
    hook_id: str
    name: str
    fn: Callable[..., Any]
    priority: int
    tag: str


class CoreHookRegistry:
    """Thread-safe priority-ordered extension hook registry."""

    def __init__(self, *, name: str = "default") -> None:
        self._registry_name = str(name or "default")
        self._lock = threading.RLock()
        self._hooks: dict[str, list[_HookEntry]] = {}

    @property
    def name(self) -> str:
        return self._registry_name

    def register(
        self,
        hook_name: str,
        fn: Callable[..., Any],
        *,
        priority: int = 100,
        tag: str = "",
    ) -> str:
        """Register a callable under `hook_name`. Lower `priority` executes earlier."""
        clean_name = str(hook_name or "").strip()
        if not clean_name:
            raise ValueError("hook_name must be a non-empty string.")
        if not callable(fn):
            raise TypeError("Hook handler must be callable.")
        prio = int(priority)
        clean_tag = str(tag or "").strip()[:80]
        hid = f"hk_{uuid.uuid4().hex[:12]}"
        entry = _HookEntry(
            hook_id=hid,
            name=clean_name,
            fn=fn,
            priority=prio,
            tag=clean_tag,
        )
        with self._lock:
            bucket = self._hooks.setdefault(clean_name, [])
            bucket.append(entry)
            bucket.sort(key=lambda item: item.priority)
        return hid

    def unregister(self, hook_name: str, fn_or_id: Any) -> bool:
        """Remove a hook by handle ID, callable identity, or tag."""
        clean_name = str(hook_name or "").strip()
        if not clean_name:
            return False
        with self._lock:
            bucket = self._hooks.get(clean_name)
            if not bucket:
                return False
            before = len(bucket)
            kept = [
                e
                for e in bucket
                if e.hook_id != fn_or_id and e.fn is not fn_or_id and (not isinstance(fn_or_id, str) or e.tag != fn_or_id)
            ]
            if len(kept) == before:
                return False
            if kept:
                self._hooks[clean_name] = kept
            else:
                self._hooks.pop(clean_name, None)
            return True

    def get_hooks(self, hook_name: str) -> list[Callable[..., Any]]:
        clean_name = str(hook_name or "").strip()
        with self._lock:
            return [e.fn for e in self._hooks.get(clean_name, ())]

    def list_hooks(self) -> dict[str, int]:
        with self._lock:
            return {k: len(v) for k, v in self._hooks.items() if v}

    def clear(self, hook_name: str | None = None) -> int:
        with self._lock:
            if hook_name is None:
                total = sum(len(v) for v in self._hooks.values())
                self._hooks.clear()
                return total
            clean_name = str(hook_name or "").strip()
            removed = len(self._hooks.pop(clean_name, ()))
            return removed

    def emit(self, hook_name: str, *args: Any, **kwargs: Any) -> list[Any]:
        """Invoke all registered observers for `hook_name`, isolating any exceptions."""
        handlers = self.get_hooks(hook_name)
        if not handlers:
            return []
        results: list[Any] = []
        for fn in handlers:
            try:
                results.append(fn(*args, **kwargs))
            except Exception as exc:
                logger.warning("Core hook %r failed (%s): %s", hook_name, type(exc).__name__, exc)
        return results

    def apply_pipeline(self, hook_name: str, value: Any, **ctx: Any) -> Any:
        """Pass `value` sequentially through each hook `(current_value, ctx_dict) -> next_value`."""
        handlers = self.get_hooks(hook_name)
        if not handlers:
            return value
        current = value
        for fn in handlers:
            try:
                res = fn(current, dict(ctx))
                if res is not None:
                    current = res
            except Exception as exc:
                logger.warning("Core pipeline hook %r failed (%s): %s", hook_name, type(exc).__name__, exc)
        return current

    def resolve_first(self, hook_name: str, *args: Any, **kwargs: Any) -> Any:
        """Return the first non-None result from registered handlers, or None."""
        handlers = self.get_hooks(hook_name)
        for fn in handlers:
            try:
                res = fn(*args, **kwargs)
                if res is not None:
                    return res
            except Exception as exc:
                logger.warning("Core resolver hook %r failed (%s): %s", hook_name, type(exc).__name__, exc)
        return None


# ---------------------------------------------------------------------------
# Six Mandatory No-op Extension Hook Interfaces (Zero-PII, Multi-OS)
# ---------------------------------------------------------------------------
@dataclass
class TeamRelayHook:
    """No-op interface for Team relay / room event forwarding."""

    enabled: bool = False

    def on_team_event(self, event_name: str, payload: dict[str, Any]) -> None:
        return None

    def on_workflow_event(self, event_name: str, payload: dict[str, Any]) -> None:
        return None

    def broadcast_frame(self, room_id: str, frame: dict[str, Any], exclude_uid: str = "") -> None:
        return None


@dataclass
class MobileBridgeHook:
    """No-op interface for Mobile companion voice/media/notification sync."""

    enabled: bool = False

    def on_speak(self, text: str, interrupt: bool = True) -> None:
        return None

    def on_workflow_event(self, event_name: str, payload: dict[str, Any]) -> None:
        return None

    def send_media(self, file_path: str, caption: str = "", kind: str = "image") -> dict[str, Any]:
        return {"ok": False, "noop": True}

    def push_notification(
        self,
        title: str,
        body: str,
        data: dict[str, Any] | None = None,
    ) -> None:
        return None


@dataclass
class GhostDriverHook:
    """No-op interface for OS Ghost UIA/OCR/screen automation adapters."""

    enabled: bool = False

    def resolve_extra_tools(self, ctx: dict[str, Any]) -> list[dict[str, Any]]:
        return []

    def execute_action(self, action: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        return {"ok": False, "noop": True}

    def capture_screen(self, target: str = "active") -> dict[str, Any]:
        return {"ok": False, "noop": True}


@dataclass
class LicenseHook:
    """No-op interface for tier/entitlement and permission policy checks."""

    tier: str = "free"
    is_pro: bool = False

    def get_tier(self) -> str:
        return str(self.tier or "free")

    def check_feature(self, feature_name: str, ctx: dict[str, Any] | None = None) -> bool:
        return True

    def on_permission_check(self, ctx: dict[str, Any]) -> bool | None:
        return None


@dataclass
class PersonalProfileHook:
    """No-op interface for host-injected profile/persona customizations (strictly Zero-PII in core)."""

    enabled: bool = False

    def before_prompt_dispatch(self, prompt: str, ctx: dict[str, Any]) -> str:
        return prompt

    def after_node_output(self, event: dict[str, Any]) -> None:
        return None

    def resolve_extra_tools(self, ctx: dict[str, Any]) -> list[dict[str, Any]]:
        return []

    def translate(self, lang: str, key: str, kwargs: dict[str, Any]) -> str | None:
        return None


@dataclass
class CoreHooks:
    """Isolated per-instance hook bundle combining all 5 typed interfaces + local `CoreHookRegistry`.

    Constructing `CoreHooks()` produces a 100% No-op, completely isolated hook container
    that never reads from or mutates the global `DEFAULT_HOOKS` registry.
    """

    team_relay: TeamRelayHook = field(default_factory=TeamRelayHook)
    mobile_bridge: MobileBridgeHook = field(default_factory=MobileBridgeHook)
    ghost_driver: GhostDriverHook = field(default_factory=GhostDriverHook)
    license: LicenseHook = field(default_factory=LicenseHook)
    personal_profile: PersonalProfileHook = field(default_factory=PersonalProfileHook)
    registry: CoreHookRegistry = field(default_factory=lambda: CoreHookRegistry(name="core_hooks"))

    def register(
        self,
        hook_name: str,
        fn: Callable[..., Any],
        *,
        priority: int = 100,
        tag: str = "",
    ) -> str:
        return self.registry.register(hook_name, fn, priority=priority, tag=tag)

    def unregister(self, hook_name: str, fn_or_id: Any) -> bool:
        return self.registry.unregister(hook_name, fn_or_id)

    def get_hooks(self, hook_name: str) -> list[Callable[..., Any]]:
        return self.registry.get_hooks(hook_name)

    def list_hooks(self) -> dict[str, int]:
        return self.registry.list_hooks()

    def clear(self, hook_name: str | None = None) -> int:
        return self.registry.clear(hook_name)

    def on_supervisor_event(
        self,
        event_type: str,
        wf: dict[str, Any],
        payload: dict[str, Any],
    ) -> None:
        """Default no-op supervisor notification hook (100% Zero-PII).

        Subclasses may override this method directly, or host applications may
        attach observers via `register("on_supervisor_event", fn)`.
        """
        self.registry.emit("on_supervisor_event", str(event_type or ""), wf, payload)
        return None

    def emit(self, hook_name: str, *args: Any, **kwargs: Any) -> list[Any]:
        """Dispatch to matching typed hook interface(s) and local registry, isolating exceptions."""
        results: list[Any] = []
        clean_name = str(hook_name or "").strip()

        def _safe_call(fn: Callable[..., Any], *c_args: Any, **c_kwargs: Any) -> Any:
            try:
                return fn(*c_args, **c_kwargs)
            except Exception as exc:
                logger.warning("CoreHooks.%s typed interface failed (%s): %s", clean_name, type(exc).__name__, exc)
                return None

        if clean_name == "on_team_event" and len(args) >= 2:
            _safe_call(self.team_relay.on_team_event, args[0], args[1])
        elif clean_name == "on_workflow_event" and len(args) >= 2:
            _safe_call(self.team_relay.on_workflow_event, args[0], args[1])
            _safe_call(self.mobile_bridge.on_workflow_event, args[0], args[1])
        elif clean_name == "on_speak" and len(args) >= 1:
            interrupt = bool(args[1]) if len(args) >= 2 else bool(kwargs.get("interrupt", True))
            _safe_call(self.mobile_bridge.on_speak, str(args[0]), interrupt)
        elif clean_name == "after_node_output" and len(args) >= 1:
            _safe_call(self.personal_profile.after_node_output, args[0])
        elif clean_name == "resolve_extra_tools":
            ctx = args[0] if args else dict(kwargs)
            ghost_tools = _safe_call(self.ghost_driver.resolve_extra_tools, dict(ctx))
            if isinstance(ghost_tools, list) and ghost_tools:
                results.append(ghost_tools)
            prof_tools = _safe_call(self.personal_profile.resolve_extra_tools, dict(ctx))
            if isinstance(prof_tools, list) and prof_tools:
                results.append(prof_tools)

        results.extend(self.registry.emit(clean_name, *args, **kwargs))
        return results

    def apply_pipeline(self, hook_name: str, value: Any, **ctx: Any) -> Any:
        """Pass `value` through matching typed interface and then local registry pipeline."""
        clean_name = str(hook_name or "").strip()
        current = value
        if clean_name == "before_prompt_dispatch":
            try:
                res = self.personal_profile.before_prompt_dispatch(current, dict(ctx))
                if res is not None:
                    current = res
            except Exception as exc:
                logger.warning("CoreHooks.before_prompt_dispatch interface failed (%s): %s", type(exc).__name__, exc)
        return self.registry.apply_pipeline(clean_name, current, **ctx)

    def resolve_first(self, hook_name: str, *args: Any, **kwargs: Any) -> Any:
        """Resolve first non-None value from local registry, falling back to typed interface."""
        clean_name = str(hook_name or "").strip()
        res = self.registry.resolve_first(clean_name, *args, **kwargs)
        if res is not None:
            return res
        try:
            if clean_name == "on_permission_check" and args:
                return self.license.on_permission_check(args[0])
            if clean_name == "translate" and len(args) >= 3:
                return self.personal_profile.translate(args[0], args[1], args[2])
        except Exception as exc:
            logger.warning("CoreHooks.%s resolver failed (%s): %s", clean_name, type(exc).__name__, exc)
        return None


def ensure_core_hooks(hooks: CoreHooks | CoreHookRegistry | None = None) -> CoreHooks:
    """Normalize `hooks` to an isolated `CoreHooks` instance.

    - `None` -> fresh isolated `CoreHooks()` (never shares global `DEFAULT_HOOKS`).
    - `CoreHooks` -> returned as-is.
    - `CoreHookRegistry` -> wrapped as `CoreHooks(registry=hooks)`.
    """
    if hooks is None:
        return CoreHooks()
    if isinstance(hooks, CoreHooks):
        return hooks
    if isinstance(hooks, CoreHookRegistry):
        return CoreHooks(registry=hooks)
    raise TypeError(f"Expected CoreHooks, CoreHookRegistry, or None; got {type(hooks).__name__}")


DEFAULT_HOOKS = CoreHookRegistry(name="heydani_core_default")


def register_hook(
    hook_name: str,
    fn: Callable[..., Any],
    *,
    priority: int = 100,
    tag: str = "",
) -> str:
    return DEFAULT_HOOKS.register(hook_name, fn, priority=priority, tag=tag)


def unregister_hook(hook_name: str, fn_or_id: Any) -> bool:
    return DEFAULT_HOOKS.unregister(hook_name, fn_or_id)


def get_hooks(hook_name: str) -> list[Callable[..., Any]]:
    return DEFAULT_HOOKS.get_hooks(hook_name)


def list_hooks() -> dict[str, int]:
    return DEFAULT_HOOKS.list_hooks()


def clear_hooks(hook_name: str | None = None) -> int:
    return DEFAULT_HOOKS.clear(hook_name)


def emit_hook(hook_name: str, *args: Any, **kwargs: Any) -> list[Any]:
    return DEFAULT_HOOKS.emit(hook_name, *args, **kwargs)


def apply_hook_pipeline(hook_name: str, value: Any, **ctx: Any) -> Any:
    return DEFAULT_HOOKS.apply_pipeline(hook_name, value, **ctx)


def resolve_first_hook(hook_name: str, *args: Any, **kwargs: Any) -> Any:
    return DEFAULT_HOOKS.resolve_first(hook_name, *args, **kwargs)


__all__ = [
    "CORE_HOOK_NAMES",
    "SUPERVISOR_EVENT_TYPES",
    "CoreHookRegistry",
    "TeamRelayHook",
    "MobileBridgeHook",
    "GhostDriverHook",
    "LicenseHook",
    "PersonalProfileHook",
    "CoreHooks",
    "ensure_core_hooks",
    "DEFAULT_HOOKS",
    "register_hook",
    "unregister_hook",
    "get_hooks",
    "list_hooks",
    "clear_hooks",
    "emit_hook",
    "apply_hook_pipeline",
    "resolve_first_hook",
]
