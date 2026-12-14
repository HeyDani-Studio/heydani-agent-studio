"""Hey Dani Core — Unified ACP Node Graph Orchestrator Engine (`HeyDaniACPManager`, v1.1.44-nodegraph).

Composes the modular `heydani_core` mixins:
- `AcpStorageMixin` (`heydani_core.storage`): atomic persistence, hot-reload, normalization, notebooks.
- `AcpTimersMixin` (`heydani_core.timers`): delay/at timers, sleep-slot isolation, `unless-stopped`, watchdog.
- `AcpRunnersMixin` (`heydani_core.runners`): ACP CLI stdio clients, 3rd-party APIs, Quota Auto-Fallback.

Constructor accepts `runtime_dir`, `default_cwd`, `is_private=False`, and `hooks: CoreHooks | None`
with strict per-instance hook isolation (no leaks to global `DEFAULT_HOOKS`).
Preserves 100% backward-compatible aliases `AcpOrchestrator` and `HeyDaniAcpOrchestrator`.
"""

from __future__ import annotations

import collections
import concurrent.futures
import copy
import json
import logging
import os
import re
import shutil
import threading
import time
import uuid
from typing import Any, Callable

from .constants import (
    ACP_CI_POLLING_GUIDANCE,
    ACP_COMPACT_TOKEN_THRESHOLD,
    ACP_HANDOFF_MULTI_CAP,
    ACP_HANDOFF_SINGLE_CAP,
    ACP_MAX_FINAL_MEDIA,
    ACP_MAX_FORWARD_MEDIA,
    ACP_REQ_CANCEL_EVT,
    ACP_REQ_CLIENT_ID,
    ACP_REQ_RUN_ID,
    ACP_REQ_WORKFLOW_ID,
    CASUAL_GREETING_RE,
    CORE_ENGINE_VERSION,
    CORE_VERSION,
    NODE_TYPE_CATALOG,
    NODE_TYPE_MAP,
    TOKEN_SAVER_FLASH_MODEL_BY_TOOL,
    TOKEN_SAVER_MAX_LOOPS,
    VALID_GATE_MODES,
    _ALL_DEFAULT_NODE_DESCS,
    _ALL_DEFAULT_NODE_TITLES,
    _acp_t,
    _extract_cooldown_sec_from_payload,
    _find_non_overlapping_slot,
    _localized_node_type_catalog,
    _localized_node_type_map,
    _norm_acp_lang,
    _parse_bool,
    _safe_finite_coord,
    _safe_finite_cursor_coord,
    _short_preview,
    is_acp_worker_cid,
    normalize_gate_mode,
    register_acp_worker_cid,
)
from .hooks import CoreHookRegistry, CoreHooks, SUPERVISOR_EVENT_TYPES, ensure_core_hooks
from .i18n_bridge import normalize_core_lang
from .llm_fallback import (
    DEFAULT_COOLDOWN_SEC,
    DEFAULT_MAX_TOOL_STEPS,
    FallbackValidationError,
    NativeLocalLlmManager,
    QuotaFallbackManager,
    normalize_fallback_entry,
)
from .mcp_client import McpServerStore, NativeMcpToolSession
from .protocol import (
    DEFAULT_IDLE_REAP_SEC,
    DEFAULT_INTERNAL_PROTOCOL,
    DEFAULT_ROLLING_CONTEXT_MAX_TOKENS,
    DEFAULT_SCRIPT_TIMEOUT_SEC,
    SCRIPT_TOOL_ID,
    build_delta_diff_handoff,
    compact_rolling_context,
    encode_internal_handoff,
    extract_changed_files_from_text,
    extract_compact_json_object,
    normalize_escalation_chain,
    normalize_idle_reap_sec,
    normalize_internal_protocol,
    normalize_preflight_checks,
    resolve_escalated_model,
    run_preflight_checks,
)
from .security import parse_leader_model_spec
from .runners import (
    AcpRunnersMixin,
    AcpStdioClient,
    collect_git_diff_bundle,
    create_git_checkpoint,
    rollback_git_checkpoint,
)
from .storage import (
    AcpStorageMixin,
    LaneCacheManager,
    _compact_qa_feedback_fail_only,
    _compact_qa_remaining_issues,
    _extract_compact_handoff,
    _extract_lane_contract,
    _extract_qa_issue_checklist,
    _extract_qa_learn_rules,
    _parse_reject_targets,
    _relativize_paths_in_text,
)
from .timers import (
    AcpTimersMixin,
    _format_timer_remaining,
    _parse_timer_spec,
    _safe_timer_ts,
)


_logger = logging.getLogger("heydani_core.engine")


class HeyDaniACPManager(AcpStorageMixin, AcpTimersMixin, AcpRunnersMixin):
    """Unified Multi-Workflow ACP Node Graph Manager shared by Desktop Public & Desktop Private."""

    def __init__(
        self,
        runtime_dir: str,
        ag_bridge: Any = None,
        get_cfg_fn: Callable[[], dict[str, Any]] | None = None,
        on_speak_fn: Callable[[str, bool], None] | None = None,
        on_state_bump_fn: Callable[[], None] | None = None,
        reflex_llm: Any = None,
        speaker: Any = None,
        on_workflows_reloaded_fn: Callable[[dict[str, Any]], None] | None = None,
        on_fallback_updated_fn: Callable[[dict[str, Any]], None] | None = None,
        on_llm_updated_fn: Callable[[dict[str, Any]], None] | None = None,
        watch_workflows: bool = True,
        watch_interval_sec: float = 1.0,
        max_concurrent_runs: int = 4,
        resume_timers: bool = True,
        hooks: CoreHooks | CoreHookRegistry | None = None,
        is_private: bool = False,
        default_cwd: str = "",
    ) -> None:
        self._runtime_dir = runtime_dir
        self._media_dir = os.path.join(self._runtime_dir, "acp_media")
        self._notebooks_dir = os.path.join(self._runtime_dir, "acp_notebooks")
        os.makedirs(self._runtime_dir, exist_ok=True)
        os.makedirs(self._media_dir, exist_ok=True)
        os.makedirs(self._notebooks_dir, exist_ok=True)
        self._workflows_path = os.path.join(self._runtime_dir, "acp_workflows.json")
        self._lane_cache = LaneCacheManager(os.path.join(self._runtime_dir, "acp_lane_cache.json"))
        self._connectors_path = os.path.join(self._runtime_dir, "acp_connectors.json")

        self._ag_bridge = ag_bridge
        self._get_cfg = get_cfg_fn or (lambda: {})
        self._on_speak = on_speak_fn
        self._on_state_bump = on_state_bump_fn
        self._on_workflows_reloaded = on_workflows_reloaded_fn
        self._on_fallback_updated = on_fallback_updated_fn
        self._on_llm_updated = on_llm_updated_fn
        self._reflex_llm = reflex_llm
        self._speaker = speaker
        self._is_private: bool = bool(is_private)
        self._hooks: CoreHooks = ensure_core_hooks(hooks)

        self._workflows_file_sig: tuple[int, int, str] | None = None
        self._workflows_reloaded_ts: float = 0.0
        self._watch_interval_sec: float = max(0.1, float(watch_interval_sec or 1.0))
        self._watch_stop_evt = threading.Event()
        self._watch_thread: threading.Thread | None = None

        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._seq: int = 1
        self._full_seq: int = 1
        self._msg_seq: int = 1
        self._on_qa_media: Callable[[str, str, list[dict[str, Any]]], None] | None = None

        # Discovered tools & live model caches
        self._tools_cache: list[dict[str, Any]] = []
        self._tools_cache_ts: float = 0.0
        self._live_models_by_tool: dict[str, list[dict[str, str]]] = {}

        # Connectors & API Keys (stored privately in acp_connectors.json)
        self._gemini_api_key: str = os.environ.get("GEMINI_API_KEY", "").strip()
        self._connectors: list[dict[str, Any]] = []

        # Workflows
        explicit_cwd = str(default_cwd or "").strip()
        if explicit_cwd:
            resolved_cwd = os.path.abspath(os.path.expanduser(explicit_cwd))
        else:
            docs_dir = os.path.join(os.path.expanduser("~"), "Documents")
            resolved_cwd = docs_dir if os.path.isdir(docs_dir) else os.path.expanduser("~")
            if not os.path.isdir(resolved_cwd):
                resolved_cwd = os.getcwd()
        self._default_cwd = resolved_cwd
        self._workflows: dict[str, dict[str, Any]] = {}
        self._active_workflow_id: str = ""
        self._client_workflows: dict[str, str] = {}  # client_id/device_id -> independently opened workflow_id
        self._running_workflow_id: str = ""
        self._recent_projects: list[dict[str, Any]] = []
        self._direct_tool_id: str = "antigravity_ide"
        self._direct_model_id: str = "pro"
        self._direct_messages: list[dict[str, Any]] = []
        self._direct_sessions: dict[str, list[dict[str, Any]]] = {}  # tool_id -> [{id, title, model_id, updated_ts, messages}]
        self._active_direct_session_id: str = ""

        # Live runtime state for active workflow
        self._clients: dict[str, AcpStdioClient] = {}
        self._client_keys: dict[str, tuple[Any, ...]] = {}  # node_id -> (tool_id, cwd, key_sig, mcp_sig)
        self._idle_reap_sec: int = DEFAULT_IDLE_REAP_SEC
        self._idle_reaper_thread: threading.Thread | None = None
        self._mcp_store = McpServerStore(self._runtime_dir)
        self._ide_waiters: dict[str, tuple[threading.Event, dict[str, Any]]] = {}
        self._ide_node_cids: dict[str, str] = {}
        self._worker_cids: set[str] = set()
        self._tools_cache_lang: str = ""

        self._status: str = "idle"  # idle | running | awaiting_gate | awaiting_permission | completed | stopped | error
        self._active_nodes: set[str] = set()
        self._active_edges: set[str] = set()
        self._run_id: str = ""
        self._task_text: str = ""
        self._current_loop: int = 0
        self._checkpoint: dict[str, Any] = {}
        self._graph_undo_stack: dict[str, list[dict[str, Any]]] = {}
        self._master_timeline: list[dict[str, Any]] = []
        self._last_summary: str = ""
        self._last_error: str = ""
        self._cancel_evt = threading.Event()
        self._run_thread: threading.Thread | None = None
        self._max_concurrent_runs: int = max(1, int(max_concurrent_runs or 4))
        self._active_runs_by_id: dict[str, dict[str, Any]] = {}  # run_id -> {run_id, workflow_id, status, cancel_evt, thread, active_nodes, active_edges, current_loop, timer_sleeping, timer_node_id, ...}
        self._active_runs: dict[str, dict[str, Any]] = {}  # wf_id -> primary run_rec view synced from _active_runs_by_id
        self._timer_resume_jitter_range: tuple[float, float] = (15.0, 60.0)
        self._timer_error_jitter_range: tuple[float, float] = (15.0, 60.0)
        self._timer_sleep_tick_sec: float = 0.5

        # Human Gate & Permission brokers
        self._pending_gates: dict[str, dict[str, Any]] = {}
        self._gate_events: dict[str, tuple[threading.Event, dict[str, Any]]] = {}
        self._pending_perms: dict[str, dict[str, Any]] = {}
        self._perm_events: dict[str, tuple[threading.Event, dict[str, Any]]] = {}
        self._team_engine: Any = None
        self._live_move_log: list[dict[str, Any]] = []
        self._live_cursors_map: dict[str, dict[str, Any]] = {}

        # Quota Auto-Fallback & Official Native API / Local LLM Runner (v1.1.37)
        self._fallback_mgr = QuotaFallbackManager(
            runtime_dir=self._runtime_dir,
            on_change=self._handle_fallback_changed,
            hooks=self._hooks,
        )
        self._llm_mgr = NativeLocalLlmManager(
            runtime_dir=self._runtime_dir,
            on_change=self._handle_llm_runners_changed,
            hooks=self._hooks,
        )

        self._load_connectors()
        self._load_workflows()
        self.discover_tools(force=True)
        threading.Thread(target=self._warm_agy_models_async, daemon=True, name="acp-warm-models").start()
        if resume_timers:
            threading.Thread(target=self._resume_persisted_timers_async, daemon=True, name="acp-resume-timers").start()
        if watch_workflows and self._watch_interval_sec > 0:
            self._watch_thread = threading.Thread(
                target=self._workflows_watch_loop,
                daemon=True,
                name="acp-workflows-watcher",
            )
            self._watch_thread.start()
        self._idle_reaper_thread = threading.Thread(
            target=self._idle_reaper_loop,
            daemon=True,
            name="acp-idle-reaper",
        )
        self._idle_reaper_thread.start()

    # --- Native MCP Server Registry & Scoped MCP Resolution ---
    def list_mcp_servers(self, *, mask_secrets: bool = True) -> list[dict[str, Any]]:
        return self._mcp_store.list_servers(mask_secrets=mask_secrets)

    def save_mcp_server(self, payload: dict[str, Any]) -> dict[str, Any]:
        res = self._mcp_store.save_server(payload)
        self._bump()
        return res

    def delete_mcp_server(self, server_id: str) -> dict[str, Any]:
        res = self._mcp_store.delete_server(server_id)
        if res.get("deleted"):
            self._bump()
        return res

    def test_mcp_server(self, server_id_or_payload: str | dict[str, Any], *, timeout: float = 12.0) -> dict[str, Any]:
        return self._mcp_store.test_server(server_id_or_payload, timeout=timeout)

    def _resolve_node_mcp_server_ids(self, node_id: str, wf: dict[str, Any] | None = None) -> list[str]:
        eff_wf = wf or self._active_wf()
        node = self._find_node(node_id, eff_wf)
        if not isinstance(node, dict):
            return []
        real_nid = str(node.get("id") or node_id)
        ids: list[str] = []
        seen: set[str] = set()
        for raw_s in (node.get("mcp_servers") or []):
            s = str(raw_s or "").strip()
            if s and s not in seen:
                seen.add(s)
                ids.append(s)
        # Also include any attached `tool` nodes explicitly mapped to a registered MCP server ID
        known_ids = {str(s.get("id") or "") for s in self._mcp_store.list_servers(mask_secrets=True)}
        if known_ids and isinstance(eff_wf, dict):
            for e in (eff_wf.get("edges") or []):
                if not isinstance(e, dict):
                    continue
                if e.get("from_node") != real_nid:
                    continue
                tn = self._find_node(str(e.get("to_node") or ""), eff_wf)
                if not isinstance(tn, dict) or not tn.get("enabled", True):
                    continue
                if e.get("from_port") == "tool" or tn.get("type") == "tool":
                    for cand in [tn.get("id"), *(tn.get("mcp_servers") or [])]:
                        cs = str(cand or "").strip()
                        if cs and cs in known_ids and cs not in seen:
                            seen.add(cs)
                            ids.append(cs)
        return ids

    def _resolve_node_mcp_servers_for_acp(self, node_id: str, wf: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        sids = self._resolve_node_mcp_server_ids(node_id, wf=wf)
        return self._mcp_store.build_acp_session_mcp_servers(sids)

    def _open_node_native_mcp_session(self, node_id: str, wf: dict[str, Any] | None = None) -> NativeMcpToolSession | None:
        sids = self._resolve_node_mcp_server_ids(node_id, wf=wf)
        if not sids:
            return None
        return self._mcp_store.open_native_tool_session(sids)

    def set_on_workflows_reloaded_fn(self, fn: Callable[[dict[str, Any]], None] | None) -> None:
        with self._lock:
            self._on_workflows_reloaded = fn

    def set_on_fallback_updated_fn(self, fn: Callable[[dict[str, Any]], None] | None) -> None:
        with self._lock:
            self._on_fallback_updated = fn

    def set_on_llm_updated_fn(self, fn: Callable[[dict[str, Any]], None] | None) -> None:
        with self._lock:
            self._on_llm_updated = fn

    def set_team_engine(self, team_engine: Any) -> None:
        with self._lock:
            self._team_engine = team_engine

    def set_on_qa_media_fn(self, fn: Callable[[str, str, list[dict[str, Any]]], None] | None) -> None:
        with self._lock:
            self._on_qa_media = fn
            self._tools_cache_ts = 0.0

    @property
    def media_dir(self) -> str:
        return self._media_dir

    def _get_lang(self) -> str:
        try:
            cfg = self._get_cfg() or {}
            return _norm_acp_lang(cfg.get("lang"))
        except Exception:
            return "en"

    def on_lang_changed(self) -> None:
        with self._lock:
            self._tools_cache_ts = 0.0
            self._tools_cache_lang = ""
        self._bump()

    def _make_node(
        self,
        node_type: str,
        title: str,
        x: float,
        y: float,
        tool_id: str = "",
        model_id: str = "",
        connector_id: str = "",
        system_prompt: str = "",
        acp_mode: str = "default",
        node_id: str = "",
        cwd: str = "",
        branch_tag: str = "",
        group_id: str | None = None,
        enabled: bool = True,
        tool_match: list[str] | None = None,
        auto_restart: bool = False,
        timer_armed: bool = False,
        timer_target_ts: float = 0.0,
        auto_fallback: bool | None = None,
        cooldown_sec: int = 0,
        fallback_chain: list[Any] | None = None,
        max_tool_steps: int = DEFAULT_MAX_TOOL_STEPS,
        preflight_checks: list[Any] | None = None,
        script_command: str = "",
        script_timeout_sec: int = DEFAULT_SCRIPT_TIMEOUT_SEC,
        mcp_servers: list[str] | None = None,
        auto_escalate: bool | None = None,
        escalation_chain: list[Any] | None = None,
        gate_mode: str = "inherit",
    ) -> dict[str, Any]:
        ntype = node_type if node_type in NODE_TYPE_MAP else "agent"
        lang_code = self._get_lang()
        is_vi = lang_code == "vi"
        meta = _localized_node_type_map(lang_code).get(ntype, NODE_TYPE_MAP[ntype])
        if not tool_id:
            if ntype == "trigger":
                tool_id = "agy_acp"
                model_id = model_id or "gemini-4-neon-low"
            elif ntype == "lead":
                tool_id = "agy_acp"
                model_id = model_id or "gemini-4-neon-low"
                if acp_mode == "default":
                    acp_mode = "plan"
            elif ntype == "build":
                # Pure deterministic 0-token script node by default (users can switch to an AI CLI if needed)
                tool_id = SCRIPT_TOOL_ID
                model_id = "deterministic"
                if not script_command:
                    script_command = 'echo "Build step ready — configure your build/package command"'
                if not system_prompt:
                    system_prompt = (
                        "Deterministic Build & Packaging Script Node (0 AI tokens). "
                        "Runs your build/package/verification shell command directly after QA passes."
                        if not is_vi
                        else "Node Đóng gói & Build dạng Script thuần (0 token AI). Chạy trực tiếp lệnh build/đóng gói và kiểm chứng đầu ra sau khi QA đạt."
                    )
            elif ntype in ("agent", "review"):
                tool_id = "agy_acp"
                model_id = model_id or ("gemini-4-neon-high" if ntype == "review" else "gemini-4-neon-medium")
                if ntype == "review" and not system_prompt:
                    system_prompt = (
                        "You are the QA Verification & Review Node (Logic + Visual Audit). "
                        "Run tests, inspect build outputs/screenshots, and verify requirements objectively without modifying source code. "
                        "End with VERDICT: APPROVED or VERDICT: NEEDS_FIX."
                        if not is_vi
                        else (
                            "Bạn là Node Kiểm thử & Kiểm duyệt (Logic + Visual Verification). "
                            "Chạy kiểm thử, kiểm tra đầu ra/ảnh thực tế và đánh giá khách quan, KHÔNG tự sửa mã nguồn sản phẩm; "
                            "kết thúc bằng VERDICT: APPROVED hoặc VERDICT: NEEDS_FIX."
                        )
                    )
            elif ntype == "image":
                tool_id = "agy_acp"
                model_id = model_id or "gemini-4-neon-medium"
                if not system_prompt:
                    system_prompt = (
                        "Image & Storyboard Generation Node. Use your configured image generator tool or Image API "
                        "to produce crisp assets matching the specification and return saved file paths."
                        if not is_vi
                        else (
                            "Bạn là Node chuyên sinh ảnh & storyboard. Luôn gọi công cụ tạo ảnh "
                            "hoặc Image API đã cấu hình để xuất tệp ảnh sắc nét đúng tỷ lệ và mô tả, "
                            "sau đó trả về đường dẫn tệp ảnh đã lưu."
                        )
                    )
            elif ntype == "api":
                tool_id = f"api:{connector_id}" if connector_id else "api:gemini_direct"
                model_id = model_id or "gemini-2.5-flash"
            elif ntype == "timer":
                tool_id = ""
                model_id = ""
                if not system_prompt:
                    system_prompt = "delay=30m"
            elif ntype in ("gate", "tool", "output", "group"):
                tool_id = ""
                model_id = ""
        eff_enabled = _parse_bool(enabled, True)
        return {
            "id": node_id or f"n_{uuid.uuid4().hex[:8]}",
            "type": ntype,
            "title": title or meta["title"],
            "x": round(float(x), 1),
            "y": round(float(y), 1),
            "cwd": str(cwd or "").strip(),
            "branch_tag": str(branch_tag or "").strip()[:24],
            "group_id": str(group_id or "").strip()[:48] or None,
            "tool_match": [str(x).strip() for x in (tool_match or []) if str(x).strip()][:24],
            "tool_id": tool_id,
            "model_id": model_id,
            "connector_id": connector_id,
            "system_prompt": system_prompt,
            "acp_mode": acp_mode if acp_mode in ("default", "plan", "accept-edits") else "default",
            "gate_mode": normalize_gate_mode(gate_mode),
            "enabled": eff_enabled,
            "auto_restart": _parse_bool(auto_restart, False),
            "timer_armed": _parse_bool(timer_armed, False) if eff_enabled else False,
            "timer_target_ts": _safe_timer_ts(timer_target_ts) if eff_enabled else 0.0,
            "auto_fallback": None if auto_fallback is None else _parse_bool(auto_fallback, True),
            "cooldown_sec": max(0, int(cooldown_sec or 0)),
            "fallback_cooldown_sec": max(0, int(cooldown_sec or 0)),
            "fallback_chain": [normalize_fallback_entry(it, idx) for idx, it in enumerate(fallback_chain or [])] if isinstance(fallback_chain, list) else [],
            "max_tool_steps": max(0, min(24, int(max_tool_steps if max_tool_steps is not None else DEFAULT_MAX_TOOL_STEPS))),
            "preflight_checks": normalize_preflight_checks(preflight_checks or []),
            "script_command": str(script_command or "").strip(),
            "script_timeout_sec": max(1, min(3600, int(script_timeout_sec or DEFAULT_SCRIPT_TIMEOUT_SEC))),
            "mcp_servers": [str(s).strip() for s in (mcp_servers or []) if str(s).strip()][:32],
            "auto_escalate": None if auto_escalate is None else _parse_bool(auto_escalate, False),
            "escalation_chain": normalize_escalation_chain(escalation_chain or []),
            "rolling_context": "",
            "last_model_label": "",
            "last_fallback_used": False,
            "fallback_history": [],
            "status": "idle",
            "status_text": meta["description"],
            "tokens_used": 0,
            "tokens_compacted": 0,
            "tokens_total": 0,
            "context_size": 0,
            "last_preview": "",
            "learned_rules": [],
            "updated_ts": 0.0,
            "messages": [],
        }

    def _create_default_starter_workflow(self, name: str = "", blank: bool = False) -> dict[str, Any]:
        is_vi = self._get_lang() == "vi"
        wf_id = "wf_" + uuid.uuid4().hex[:8]
        n_root = self._make_node(
            "trigger",
            "Đầu vào · Agent Studio" if is_vi else "00 · Entry Trigger",
            x=60,
            y=220,
            tool_id="agy_acp",
            model_id="gemini-4-neon-low",
            system_prompt=(
                "Phân biệt lời chào/trò chuyện bình thường với lệnh giao việc thực sự."
                if is_vi
                else "Distinguish casual greetings from real workflow tasks and dispatch tasks cleanly downstream."
            ),
            node_id="node_root",
        )
        if blank:
            nodes = [n_root]
            edges: list[dict[str, str]] = []
            git_cp = False
        else:
            n_plan = self._make_node(
                "agent",
                "1. Phân tích & Thiết kế" if is_vi else "1. Plan & Architecture",
                x=390,
                y=140,
                tool_id="agy_acp",
                model_id="gemini-4-neon-medium",
                system_prompt=(
                    "Phân tích yêu cầu và lập kế hoạch thực thi ngắn gọn, rõ ràng (không tự ý sửa tệp nếu chưa cần)."
                    if is_vi
                    else "Analyze requirements and create a concise, clear execution plan without modifying files prematurely."
                ),
                acp_mode="plan",
                node_id="node_planner",
            )
            n_build = self._make_node(
                "agent",
                "2. Thực thi" if is_vi else "2. Implement",
                x=730,
                y=140,
                tool_id="agy_acp",
                model_id="gemini-4-neon-medium",
                system_prompt=(
                    "Triển khai đầy đủ theo đầu vào bàn giao và tóm tắt kết quả rõ ràng."
                    if is_vi
                    else "Implement the requested changes cleanly with unit tests and summarize results concisely."
                ),
                acp_mode="default",
                node_id="node_builder",
            )
            n_rev = self._make_node(
                "review",
                "3. Kiểm duyệt" if is_vi else "3. QA Review",
                x=1070,
                y=140,
                tool_id="agy_acp",
                model_id="gemini-4-neon-high",
                system_prompt=(
                    "Kiểm tra khách quan kết quả đối chiếu yêu cầu gốc, chạy kiểm thử và kết thúc bằng VERDICT: APPROVED hoặc VERDICT: NEEDS_FIX."
                    if is_vi
                    else "Audit changes against requirements, run tests/visual checks objectively, and end with VERDICT: APPROVED or VERDICT: NEEDS_FIX."
                ),
                acp_mode="default",
                node_id="node_reviewer",
            )
            n_out = self._make_node(
                "output",
                "Đầu ra · Báo cáo" if is_vi else "4. Final Output",
                x=1400,
                y=140,
                node_id="node_output",
            )
            nodes = [n_root, n_plan, n_build, n_rev, n_out]
            edges = [
                {"id": "e_" + uuid.uuid4().hex[:8], "from_node": "node_root", "from_port": "out", "to_node": "node_planner", "to_port": "in"},
                {"id": "e_" + uuid.uuid4().hex[:8], "from_node": "node_planner", "from_port": "out", "to_node": "node_builder", "to_port": "in"},
                {"id": "e_" + uuid.uuid4().hex[:8], "from_node": "node_builder", "from_port": "out", "to_node": "node_reviewer", "to_port": "in"},
                {"id": "e_" + uuid.uuid4().hex[:8], "from_node": "node_reviewer", "from_port": "approved", "to_node": "node_output", "to_port": "in"},
                {"id": "e_" + uuid.uuid4().hex[:8], "from_node": "node_reviewer", "from_port": "reject", "to_node": "node_builder", "to_port": "in"},
            ]
            git_cp = True

        default_wf_name = "Workflow mới" if is_vi else "New Workflow"
        return {
            "id": wf_id,
            "name": name.strip() or default_wf_name,
            "cwd": self._default_cwd,
            "git_checkpoint": git_cp,
            "max_loops": 3,  # 0 = unlimited ("∞")
            "max_loops_user_override": False,
            "token_saver_mode": False,
            "auto_approve": False,
            "pure_orchestrator": False,
            "auto_fallback": True,
            "cooldown_sec": DEFAULT_COOLDOWN_SEC,
            "fallback_cooldown_sec": DEFAULT_COOLDOWN_SEC,
            "fallback_chain": [],
            "internal_protocol": DEFAULT_INTERNAL_PROTOCOL,
            "idle_reap_sec": DEFAULT_IDLE_REAP_SEC,
            "auto_escalate": False,
            "escalation_chain": [],
            "preflight_checks": [],
            "nodes": nodes,
            "edges": edges,
            "updated_ts": round(time.time(), 3),
        }

    def _active_wf(self, workflow_id: str = "", client_id: str = "") -> dict[str, Any]:
        req_wid = str(workflow_id or "").strip()
        if req_wid and req_wid in self._workflows:
            return self._workflows[req_wid]
        ctx_wid = ACP_REQ_WORKFLOW_ID.get("")
        if ctx_wid and ctx_wid in self._workflows:
            return self._workflows[ctx_wid]
        eff_cid = str(client_id or ACP_REQ_CLIENT_ID.get("") or "").strip()
        if eff_cid:
            c_wid = self._client_workflows.get(eff_cid, "")
            if c_wid and c_wid in self._workflows:
                return self._workflows[c_wid]
        wf = self._workflows.get(self._active_workflow_id)
        if wf is None:
            wf = next(iter(self._workflows.values()))
            self._active_workflow_id = wf["id"]
        return wf

    def _find_node(self, node_id: str, wf: dict[str, Any] | None = None) -> dict[str, Any] | None:
        w = wf or self._active_wf()
        nid = str(node_id or "").strip()
        if not nid:
            return None
        # Legacy aliases for backwards compat
        legacy_map = {"planner": "node_planner", "builder": "node_builder", "reviewer": "node_reviewer", "root": "node_root"}
        if nid in legacy_map:
            for n in w["nodes"]:
                if n["id"] == legacy_map[nid]:
                    return n
            if nid == "root":
                for n in w["nodes"]:
                    if n.get("type") == "trigger":
                        return n
        for n in w["nodes"]:
            if n["id"] == nid:
                return n
        # Safe multi-workflow unique fallback when `wf` was not explicitly pinned (excluding shared aliases like node_root/root)
        _shared_aliases = frozenset({"node_root", "root", "planner", "builder", "reviewer", "node_planner", "node_builder", "node_reviewer"})
        if wf is None and nid not in _shared_aliases:
            matches: list[dict[str, Any]] = []
            for cand_wf in self._workflows.values():
                if cand_wf is w or not isinstance(cand_wf, dict):
                    continue
                for n in (cand_wf.get("nodes") or []):
                    if isinstance(n, dict) and n.get("id") == nid:
                        matches.append(n)
                        if len(matches) > 1:
                            return None
            if len(matches) == 1:
                return matches[0]
        return None

    def _sync_active_runs_view_locked(self) -> None:
        """Keep `self._active_runs` (wf_id -> primary run_rec) synced from `self._active_runs_by_id`."""
        by_wf: dict[str, list[dict[str, Any]]] = {}
        for r in self._active_runs_by_id.values():
            wid = str(r.get("workflow_id") or "").strip()
            if wid:
                by_wf.setdefault(wid, []).append(r)
        for wid in list(self._active_runs.keys()):
            if wid not in by_wf:
                self._active_runs.pop(wid, None)
        for wid, recs in by_wf.items():
            chosen = next((r for r in recs if not bool(r.get("timer_sleeping", False))), recs[0])
            self._active_runs[wid] = chosen

    def _current_cancel_evt(self, wf_id: str = "") -> threading.Event:
        """Return the isolated per-run cancel event for the current worker thread/context."""
        ctx_evt = ACP_REQ_CANCEL_EVT.get(None)
        if isinstance(ctx_evt, threading.Event):
            return ctx_evt
        ctx_rid = str(ACP_REQ_RUN_ID.get("") or "").strip()
        with self._lock:
            if ctx_rid and ctx_rid in self._active_runs_by_id:
                ce = self._active_runs_by_id[ctx_rid].get("cancel_evt")
                if isinstance(ce, threading.Event):
                    return ce
            wid = str(wf_id or ACP_REQ_WORKFLOW_ID.get("") or "").strip()
            if wid and wid in self._active_runs:
                ce = self._active_runs[wid].get("cancel_evt")
                if isinstance(ce, threading.Event):
                    return ce
            return self._cancel_evt

    def _mark_active_locked(
        self,
        node_id: str,
        edge_ids: list[str] | None = None,
        wf: dict[str, Any] | None = None,
        run_id: str = "",
    ) -> None:
        nid = str(node_id or "").strip()
        if nid:
            self._active_nodes.add(nid)
        for eid in (edge_ids or []):
            es = str(eid or "").strip()
            if es:
                self._active_edges.add(es)
        rid = str(run_id or ACP_REQ_RUN_ID.get("") or "").strip()
        wid = str((wf or {}).get("id") or "").strip()
        r = self._active_runs_by_id.get(rid) if rid else (self._active_runs.get(wid) if wid else None)
        if r is not None:
            if nid:
                r.setdefault("active_nodes", set()).add(nid)
                r.setdefault("visited_nodes", set()).add(nid)
            for eid in (edge_ids or []):
                es = str(eid or "").strip()
                if es:
                    r.setdefault("active_edges", set()).add(es)

    def _unmark_active_locked(
        self,
        node_id: str,
        edge_ids: list[str] | None = None,
        wf: dict[str, Any] | None = None,
        run_id: str = "",
    ) -> None:
        nid = str(node_id or "").strip()
        rid = str(run_id or ACP_REQ_RUN_ID.get("") or "").strip()
        wid = str((wf or {}).get("id") or "").strip()
        r = self._active_runs_by_id.get(rid) if rid else (self._active_runs.get(wid) if wid else None)
        if r is not None:
            if nid:
                r.setdefault("active_nodes", set()).discard(nid)
            for eid in (edge_ids or []):
                es = str(eid or "").strip()
                if es:
                    r.setdefault("active_edges", set()).discard(es)
        if nid and not any(nid in (ar.get("active_nodes") or ()) for ar in self._active_runs_by_id.values()):
            self._active_nodes.discard(nid)
        for eid in (edge_ids or []):
            es = str(eid or "").strip()
            if es and not any(es in (ar.get("active_edges") or ()) for ar in self._active_runs_by_id.values()):
                self._active_edges.discard(es)

    def _sync_global_status_locked(self, fallback_status: str = "idle") -> None:
        self._sync_active_runs_view_locked()
        if self._active_runs_by_id:
            vals = list(self._active_runs_by_id.values())
            any_perm = any(r.get("status") == "awaiting_permission" for r in vals)
            any_gate = any(r.get("status") == "awaiting_gate" for r in vals)
            any_non_sleep = any(
                r.get("status") == "running" and not r.get("timer_sleeping", False)
                for r in vals
            )
            if any_perm:
                self._status = "awaiting_permission"
            elif any_gate:
                self._status = "awaiting_gate"
            elif any_non_sleep or any(r.get("status") == "running" for r in vals):
                self._status = "running"
            else:
                self._status = fallback_status
            # Keep _running_workflow_id pointed at a currently active run
            if self._running_workflow_id not in self._active_runs:
                self._running_workflow_id = next(iter(self._active_runs.keys()), "")
        else:
            self._status = fallback_status
            self._running_workflow_id = ""

    def _bump(self) -> None:
        with self._cond:
            self._seq += 1
            self._full_seq = self._seq
            self._cond.notify_all()
        if self._on_state_bump:
            try:
                self._on_state_bump()
            except Exception:
                pass

    def _bump_live_move(self, move_rec: dict[str, Any]) -> None:
        """Lightweight coordinate-only bump (0 disk I/O, wakes wait_for_seq immediately)."""
        with self._cond:
            self._seq += 1
            rec = dict(move_rec)
            rec["seq"] = self._seq
            self._live_move_log.append(rec)
            if len(self._live_move_log) > 64:
                del self._live_move_log[:-64]
            self._cond.notify_all()

    def record_remote_cursor(self, cursor_rec: dict[str, Any]) -> dict[str, Any]:
        """Lightweight multiplayer cursor sync (coalesced per user_id, 0 disk I/O)."""
        if not isinstance(cursor_rec, dict):
            return {}
        uid = str(cursor_rec.get("user_id") or "").strip()
        if not uid:
            return {}
        raw_gx = cursor_rec.get("gx")
        raw_gy = cursor_rec.get("gy")
        if raw_gx is None:
            gx_val: float | None = 0.0
        else:
            gx_val = _safe_finite_cursor_coord(raw_gx)
            if gx_val is None:
                return {}
        if raw_gy is None:
            gy_val: float | None = 0.0
        else:
            gy_val = _safe_finite_cursor_coord(raw_gy)
            if gy_val is None:
                return {}
        now_ms = int(time.time() * 1000)
        with self._cond:
            self._seq += 1
            rec = {
                "user_id": uid[:64],
                "name": str(cursor_rec.get("name") or "Member")[:40],
                "role": str(cursor_rec.get("role") or "member")[:16],
                "source": str(cursor_rec.get("source") or "remote")[:16],
                "gx": gx_val,
                "gy": gy_val,
                "group_id": str(cursor_rec.get("group_id") or "")[:48],
                "input_mode": str(cursor_rec.get("input_mode") or "mouse")[:12],
                "dragging": bool(cursor_rec.get("dragging")),
                "hidden": bool(cursor_rec.get("hidden")),
                "ts": now_ms,
                "seq": self._seq,
            }
            self._live_cursors_map[uid[:64]] = rec
            if len(self._live_cursors_map) > 32:
                oldest_k = min(
                    self._live_cursors_map.keys(),
                    key=lambda k: int(self._live_cursors_map[k].get("ts") or 0),
                )
                self._live_cursors_map.pop(oldest_k, None)
            self._cond.notify_all()
            return dict(rec)

    def get_live_cursors(
        self,
        ttl_ms: int = 12000,
        *,
        include_hidden: bool = False,
        since_seq: int = 0,
    ) -> list[dict[str, Any]]:
        now_ms = int(time.time() * 1000)
        cutoff = now_ms - max(1000, int(ttl_ms or 12000))
        min_seq = int(since_seq or 0)
        with self._lock:
            stale = [
                k for k, v in self._live_cursors_map.items()
                if int((v or {}).get("ts") or 0) < cutoff
            ]
            for k in stale:
                self._live_cursors_map.pop(k, None)
            return [
                dict(v)
                for v in self._live_cursors_map.values()
                if (include_hidden or not bool(v.get("hidden")))
                and (min_seq <= 0 or int(v.get("seq") or 0) > min_seq)
            ]

    def get_active_run_count(self) -> int:
        with self._lock:
            if self._status in ("running", "awaiting_permission", "awaiting_gate"):
                return 1
            if self._active_nodes:
                return 1
            rt = self._run_thread
            if rt is not None and rt.is_alive():
                return 1
            return 0

    def _compute_group_progress_locked(self, wf: dict[str, Any]) -> dict[str, dict[str, Any]]:
        """Compute consistent Node Group/Lead progress and breadcrumbs (1:1 parity with Frontend buildAcpGroupModel)."""
        nodes = [
            n for n in (wf.get("nodes") or [])
            if isinstance(n, dict) and not n.get("archived")
        ]
        by_id: dict[str, dict[str, Any]] = {str(n.get("id") or ""): n for n in nodes if n.get("id")}
        if not by_id:
            return {}

        container_ids: set[str] = {
            nid for nid, n in by_id.items()
            if str(n.get("type") or "").strip().lower() in ("group", "lead")
        }
        if not container_ids:
            return {}

        fwd_out: dict[str, list[str]] = {}
        direct_from_trigger: set[str] = set()
        for e in (wf.get("edges") or []):
            if not isinstance(e, dict) or e.get("archived"):
                continue
            fp = str(e.get("from_port") or "out").strip().lower()
            if fp in ("reject", "fail", "retry", "loop"):
                continue
            fn = str(e.get("from_node") or e.get("from") or "").strip()
            tn = str(e.get("to_node") or e.get("to") or "").strip()
            if fn in by_id and tn in by_id and fn != tn:
                if str(by_id[fn].get("type") or "").strip().lower() == "trigger":
                    direct_from_trigger.add(tn)
                arr = fwd_out.setdefault(fn, [])
                if tn not in arr:
                    arr.append(tn)

        # Forward BFS from each Lead/Group container (stopping expansion at other container boundaries,
        # while recording boundary container candidates so level-2 Lead/Group nodes can auto-fold)
        owners: dict[str, set[str]] = {nid: set() for nid in by_id}
        for cid in container_ids:
            vis: set[str] = {cid}
            q = collections.deque([cid])
            while q:
                cur = q.popleft()
                for nxt in fwd_out.get(cur, []):
                    if nxt in vis:
                        continue
                    vis.add(nxt)
                    owners[nxt].add(cid)
                    if nxt not in container_ids:
                        q.append(nxt)

        parent_of: dict[str, str] = {}
        # Pass 1: Explicit group_id + single-owner auto-fold for level-2 Lead/Group
        for nid, n in by_id.items():
            raw_gid = str(n.get("group_id") or "").strip()
            if raw_gid == "__root__":
                parent_of[nid] = ""
            elif raw_gid and raw_gid != nid and raw_gid in container_ids:
                parent_of[nid] = raw_gid
            elif nid in container_ids:
                if nid not in direct_from_trigger:
                    ow = owners.get(nid) or set()
                    parent_of[nid] = next(iter(ow)) if len(ow) == 1 else ""
                else:
                    parent_of[nid] = ""
            else:
                parent_of[nid] = ""

        def _break_parent_cycles() -> None:
            for nid in by_id:
                cur_p = parent_of.get(nid, "")
                seen_p: set[str] = {nid}
                while cur_p:
                    if cur_p in seen_p:
                        parent_of[nid] = ""
                        break
                    seen_p.add(cur_p)
                    cur_p = parent_of.get(cur_p, "")

        _break_parent_cycles()

        def _reduce_owner_chain(owner_set: set[str] | None) -> list[str]:
            if not owner_set:
                return []
            if len(owner_set) <= 1:
                return list(owner_set)
            arr = list(owner_set)
            ancestors: set[str] = set()
            for oid in arr:
                cur_a = parent_of.get(oid, "")
                guard_a: set[str] = {oid}
                while cur_a and cur_a not in guard_a:
                    guard_a.add(cur_a)
                    ancestors.add(cur_a)
                    cur_a = parent_of.get(cur_a, "")
            reduced = [oid for oid in arr if oid not in ancestors]
            return reduced if reduced else arr

        def _would_create_parent_cycle(nid: str, cand: str) -> bool:
            if not cand or cand == nid:
                return True
            cur_c = cand
            seen_c: set[str] = {nid}
            while cur_c:
                if cur_c in seen_c:
                    return True
                seen_c.add(cur_c)
                cur_c = parent_of.get(cur_c, "")
            return False

        # Pass 1b: Fixed-point refine for level-2+ Lead/Group nodes with multi-owner ancestor chains
        changed = True
        pass_count = 0
        max_passes = len(container_ids) + 1
        while changed and pass_count < max_passes:
            changed = False
            pass_count += 1
            for nid, n in by_id.items():
                if nid not in container_ids or parent_of.get(nid):
                    continue
                raw_gid = str(n.get("group_id") or "").strip()
                if raw_gid == "__root__" or (raw_gid and raw_gid != nid and raw_gid in container_ids):
                    continue
                if nid in direct_from_trigger:
                    continue
                reduced = _reduce_owner_chain(owners.get(nid))
                if len(reduced) == 1 and not _would_create_parent_cycle(nid, reduced[0]):
                    parent_of[nid] = reduced[0]
                    changed = True
            if changed:
                _break_parent_cycles()

        # Pass 2: Assign non-container nodes using ancestor-chain reduction
        for nid, n in by_id.items():
            if nid in container_ids:
                continue
            raw_gid = str(n.get("group_id") or "").strip()
            if raw_gid == "__root__" or (raw_gid and raw_gid != nid and raw_gid in container_ids):
                continue
            reduced = _reduce_owner_chain(owners.get(nid))
            parent_of[nid] = reduced[0] if len(reduced) == 1 else ""
        _break_parent_cycles()

        direct_children: dict[str, list[dict[str, Any]]] = {cid: [] for cid in container_ids}
        for nid, n in by_id.items():
            p = parent_of.get(nid, "")
            if p and p in direct_children:
                direct_children[p].append(n)

        def _collect_descendants(root_gid: str) -> list[dict[str, Any]]:
            out: list[dict[str, Any]] = []
            visited: set[str] = {root_gid}
            queue = collections.deque(direct_children.get(root_gid) or [])
            while queue:
                cur = queue.popleft()
                cid = str(cur.get("id") or "")
                if not cid or cid in visited:
                    continue
                visited.add(cid)
                out.append(cur)
                if cid in container_ids:
                    for ch in direct_children.get(cid) or []:
                        queue.append(ch)
            return out

        def _build_breadcrumb(node_id: str) -> list[dict[str, str]]:
            chain: list[dict[str, str]] = []
            seen: set[str] = set()
            cur_id = node_id
            while cur_id and cur_id != "__root__" and cur_id not in seen and cur_id in by_id:
                seen.add(cur_id)
                nd = by_id[cur_id]
                chain.append({"id": cur_id, "title": str(nd.get("title") or cur_id)})
                cur_id = parent_of.get(cur_id, "")
            chain.reverse()
            return chain

        progress: dict[str, dict[str, Any]] = {}
        for gid, d_children in direct_children.items():
            desc = _collect_descendants(gid)
            total = len(desc)
            done = 0
            running = 0
            awaiting = 0
            err_cnt = 0
            stopped = 0
            idle = 0
            for wn in desc:
                st = str(wn.get("status") or "idle").strip().lower()
                is_act = bool(wn.get("is_active")) or (
                    str(wn.get("id") or "") in self._active_nodes
                    and self._status in ("running", "awaiting_permission", "awaiting_gate")
                )
                if st in ("awaiting_gate", "awaiting_permission", "waiting_gate", "waiting_permission"):
                    awaiting += 1
                elif st == "running" or is_act:
                    running += 1
                elif st == "error":
                    err_cnt += 1
                elif st == "done":
                    done += 1
                elif st == "stopped":
                    stopped += 1
                else:
                    idle += 1
            if running > 0:
                grp_status = "running"
            elif awaiting > 0:
                grp_status = "awaiting_gate"
            elif err_cnt > 0:
                grp_status = "error"
            elif stopped > 0:
                grp_status = "stopped"
            elif total > 0 and done == total:
                grp_status = "done"
            else:
                grp_status = "idle"
            pct = int(round((done * 100.0) / total)) if total > 0 else 0
            gnode = by_id.get(gid) or {}
            progress[gid] = {
                "group_id": gid,
                "title": str(gnode.get("title") or gid),
                "total": total,
                "direct_children": len(d_children),
                "done": done,
                "running": running,
                "awaiting": awaiting,
                "error": err_cnt,
                "stopped": stopped,
                "idle": idle,
                "pct": pct,
                "status": grp_status,
                "breadcrumb": _build_breadcrumb(gid),
            }
        return progress

    @property
    def is_private(self) -> bool:
        return self._is_private

    @property
    def hooks(self) -> CoreHooks:
        return self._hooks

    def _t(self, key: str, lang: str | None = None, **kwargs: Any) -> str:
        eff_lang = self._get_lang() if lang is None else lang
        return _acp_t(eff_lang, key, hooks=self._hooks, **kwargs)

    def _emit_after_node_output(
        self,
        *,
        node_id: str,
        node_type: str = "",
        text: str = "",
        media: list[dict[str, Any]] | None = None,
        wf: dict[str, Any] | None = None,
        extra: dict[str, Any] | None = None,
    ) -> None:
        event: dict[str, Any] = {
            "workflow_id": str((wf or {}).get("id") or ""),
            "node_id": str(node_id or ""),
            "node_type": str(node_type or ""),
            "text": str(text or ""),
            "media": list(media or []),
            "ts": round(time.time(), 3),
        }
        if isinstance(extra, dict):
            event.update(extra)
        self._hooks.emit("after_node_output", event)

    @staticmethod
    def _is_supervisor_event_enabled(wf: dict[str, Any] | None, event_type: str) -> bool:
        """Return True iff `event_type` is a canonical supervisor event enabled for `wf`."""
        if not isinstance(wf, dict):
            return False
        ev = str(event_type or "").strip()
        if ev not in SUPERVISOR_EVENT_TYPES:
            return False
        sup = wf.get("supervisor")
        if sup is False:
            return False
        if isinstance(sup, dict):
            if "enabled" in sup and not _parse_bool(sup.get("enabled"), True):
                return False
            notify_events = sup.get("notify_events")
            if isinstance(notify_events, dict) and ev in notify_events:
                if not _parse_bool(notify_events.get(ev), True):
                    return False
        return True

    def _is_timer_sleeping_run(
        self,
        run_id: str = "",
        payload: dict[str, Any] | None = None,
    ) -> bool:
        """Return True if the run or event payload belongs to a sleeping timer lifecycle."""
        if isinstance(payload, dict) and bool(payload.get("timer_sleeping", False)):
            return True
        rid = str(run_id or ACP_REQ_RUN_ID.get() or "").strip()
        if not rid:
            return False
        with self._lock:
            rec = self._active_runs_by_id.get(rid)
            if isinstance(rec, dict) and bool(rec.get("timer_sleeping", False)):
                return True
        return False

    def _emit_supervisor_event(
        self,
        event_type: str,
        wf: dict[str, Any] | None,
        payload: dict[str, Any] | None = None,
        *,
        run_id: str = "",
    ) -> bool:
        """Dispatch one of the 6 canonical supervisor events via `CoreHooks.on_supervisor_event`.

        Respects `wf["supervisor"]["enabled"]` and `notify_events[event_type]`,
        suppresses emission on `timer_sleeping` runs, and isolates hook exceptions.
        """
        ev = str(event_type or "").strip()
        if not isinstance(wf, dict):
            return False
        if not self._is_supervisor_event_enabled(wf, ev):
            return False
        data = dict(payload or {})
        eff_rid = str(run_id or data.get("run_id") or ACP_REQ_RUN_ID.get() or "").strip()
        if eff_rid and "run_id" not in data:
            data["run_id"] = eff_rid
        if self._is_timer_sleeping_run(run_id=eff_rid, payload=data):
            return False
        data.setdefault("workflow_id", str(wf.get("id") or ""))
        data.setdefault("workflow_name", str(wf.get("name") or wf.get("id") or ""))
        data.setdefault("event_type", ev)
        try:
            self._hooks.on_supervisor_event(ev, wf, data)
        except Exception as exc:
            _logger.warning("CoreHooks.on_supervisor_event(%r) failed (%s): %s", ev, type(exc).__name__, exc)
        return True

    def _speak(self, text: str, announce_mobile: bool = True) -> None:
        clean = str(text or "").strip()
        if not clean:
            return
        if self._on_speak:
            try:
                self._on_speak(clean, announce_mobile)
            except Exception:
                pass
        self._hooks.emit("on_speak", clean, bool(announce_mobile))

    def _normalize_wf_team_scope_locked(self, wf: dict[str, Any]) -> tuple[str, list[str]]:
        raw_scope = str(wf.get("team_scope") or "").strip().lower()
        raw_mids = wf.get("team_member_ids")
        mids: list[str] = []
        if isinstance(raw_mids, list):
            seen: set[str] = set()
            for x in raw_mids:
                sx = str(x or "").strip()
                if sx and sx not in seen:
                    seen.add(sx)
                    mids.append(sx)
        if raw_scope in ("private", "selected", "team"):
            wf["team_scope"] = raw_scope
            wf["team_member_ids"] = mids
            return raw_scope, mids
        scope = "team" if len(self._workflows) <= 1 else "private"
        wf["team_scope"] = scope
        wf["team_member_ids"] = mids
        return scope, mids

    def _workflow_allows_member_locked(self, wf: dict[str, Any], member_id: str, is_leader: bool = False) -> bool:
        if is_leader:
            return True
        scope, mids = self._normalize_wf_team_scope_locked(wf)
        if scope == "team":
            return True
        if scope == "selected":
            sid = str(member_id or "").strip()
            return bool(sid and sid in set(mids))
        return False

    def _workflow_valid_branch_tokens_locked(self, wf: dict[str, Any]) -> set[str]:
        tokens: set[str] = set()
        for n in wf.get("nodes") or []:
            if not isinstance(n, dict):
                continue
            nid = str(n.get("id") or "").strip()
            if nid:
                tokens.add(nid.upper())
            btag = str(n.get("branch_tag") or "").strip()
            if btag:
                tokens.add(btag.upper())
            gid = str(n.get("group_id") or "").strip()
            if gid:
                tokens.add(gid.upper())
        return tokens

    def _resolve_wf_member_branches_locked(
        self,
        wf: dict[str, Any],
        member_id: str,
        global_branches: list[str] | None = None,
    ) -> list[str]:
        mid = str(member_id or "").strip()
        grants = wf.get("team_branch_grants")
        if isinstance(grants, dict) and mid and mid in grants and isinstance(grants[mid], list):
            return [str(x).strip() for x in grants[mid] if str(x).strip()]
        raw = [str(x).strip() for x in (global_branches or []) if str(x).strip()]
        if not raw:
            return []
        valid_tokens = self._workflow_valid_branch_tokens_locked(wf)
        out: list[str] = []
        seen: set[str] = set()
        for b in raw:
            bu = b.upper()
            if bu in ("*", "ALL") or bu in valid_tokens:
                if bu not in seen:
                    seen.add(bu)
                    out.append(b)
        return out

    def set_member_workflow_branches(
        self,
        member_id: str,
        allowed_branches: list[str],
        workflow_id: str = "",
    ) -> dict[str, Any]:
        mid = str(member_id or "").strip()
        if not mid:
            return {"ok": False, "error": "Missing member_id."}
        clean_b: list[str] = []
        seen: set[str] = set()
        for b in (allowed_branches or []):
            sb = str(b or "").strip()
            if sb and sb.upper() not in seen:
                seen.add(sb.upper())
                clean_b.append(sb)
        with self._lock:
            wid = str(workflow_id or "").strip()
            wf = self._workflows.get(wid) if wid else self._active_wf()
            if not wf:
                return {"ok": False, "error": self._t("wf_not_found")}
            grants = wf.get("team_branch_grants")
            if not isinstance(grants, dict):
                grants = {}
                wf["team_branch_grants"] = grants
            grants[mid] = clean_b
            wf["updated_ts"] = time.time()
            self._save_workflows()
            out_wid = wf["id"]
        self._bump()
        return {"ok": True, "workflow_id": out_wid, "member_id": mid, "allowed_branches": clean_b}

    def get_workflow_team_scope_info(self, members: list[dict[str, Any]] | None = None, workflow_id: str = "") -> dict[str, Any]:
        with self._lock:
            wf = self._active_wf(workflow_id)
            scope, mids = self._normalize_wf_team_scope_locked(wf)
            mids_set = set(mids)
            all_m = [dict(m) for m in (members or []) if isinstance(m, dict)]
            branch_grants_map: dict[str, list[str]] = {}
            for m in all_m:
                mid_k = str(m.get("member_id") or m.get("uid") or m.get("id") or "").strip()
                if not mid_k:
                    continue
                if str(m.get("role") or "").lower() == "leader":
                    branch_grants_map[mid_k] = ["*"]
                else:
                    raw_b = m.get("allowed_branches") if isinstance(m.get("allowed_branches"), list) else (m.get("assigned_branches") or [])
                    branch_grants_map[mid_k] = self._resolve_wf_member_branches_locked(wf, mid_k, raw_b)
                m["workspace_allowed_branches"] = list(branch_grants_map[mid_k])
            if scope == "private":
                ws_m = [m for m in all_m if str(m.get("role") or "").lower() == "leader"]
            elif scope == "selected":
                ws_m = [
                    m for m in all_m
                    if str(m.get("role") or "").lower() == "leader"
                    or str(m.get("member_id") or m.get("uid") or m.get("id") or "") in mids_set
                ]
            else:
                ws_m = list(all_m)
            return {
                "workflow_id": wf["id"],
                "project_name": wf["name"],
                "workspace_team_scope": scope,
                "workspace_team_member_ids": list(mids),
                "workspace_branch_grants": branch_grants_map,
                "workspace_members": ws_m,
                "workspace_member_count": len(ws_m),
            }

    def set_workflow_team_access(
        self,
        workflow_id: str = "",
        team_scope: str = "private",
        team_member_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        scope = str(team_scope or "private").strip().lower()
        if scope not in ("private", "selected", "team"):
            return {"ok": False, "error": "team_scope must be 'private', 'selected', or 'team'."}
        clean_mids: list[str] | None = None
        if isinstance(team_member_ids, list):
            seen: set[str] = set()
            clean_mids = []
            for x in team_member_ids:
                sx = str(x or "").strip()
                if sx and sx not in seen:
                    seen.add(sx)
                    clean_mids.append(sx)
        with self._lock:
            wid = str(workflow_id or "").strip()
            wf = self._workflows.get(wid) if wid else self._active_wf()
            if not wf:
                return {"ok": False, "error": self._t("wf_not_found")}
            wf["team_scope"] = scope
            if clean_mids is not None:
                wf["team_member_ids"] = clean_mids
            elif "team_member_ids" not in wf:
                wf["team_member_ids"] = []
            wf["updated_ts"] = time.time()
            self._save_workflows()
            out_wid = wf["id"]
            out_mids = list(wf.get("team_member_ids") or [])
        self._bump()
        return {
            "ok": True,
            "workflow_id": out_wid,
            "team_scope": scope,
            "team_member_ids": out_mids,
            "state": self.snapshot(workflow_id=out_wid),
        }

    def set_member_workflow_access(
        self,
        member_id: str,
        allow: bool,
        all_non_leader_ids: list[str] | None = None,
        workflow_id: str = "",
    ) -> dict[str, Any]:
        mid = str(member_id or "").strip()
        if not mid:
            return {"ok": False, "error": "Missing member_id."}
        with self._lock:
            wid = str(workflow_id or "").strip()
            wf = self._workflows.get(wid) if wid else self._active_wf()
            if not wf:
                return {"ok": False, "error": self._t("wf_not_found")}
            scope, mids = self._normalize_wf_team_scope_locked(wf)
            roster = [str(x or "").strip() for x in (all_non_leader_ids or []) if str(x or "").strip()]
            if allow:
                if scope == "private":
                    wf["team_scope"] = "selected"
                    wf["team_member_ids"] = [mid]
                elif scope == "selected":
                    if mid not in mids:
                        mids.append(mid)
                    wf["team_member_ids"] = mids
            else:
                if scope == "team":
                    remaining = [x for x in roster if x != mid]
                    wf["team_scope"] = "selected" if remaining else "private"
                    wf["team_member_ids"] = remaining
                elif scope == "selected":
                    remaining = [x for x in mids if x != mid]
                    wf["team_scope"] = "selected" if remaining else "private"
                    wf["team_member_ids"] = remaining
            wf["updated_ts"] = time.time()
            self._save_workflows()
            out_wid = wf["id"]
            out_scope = wf["team_scope"]
            out_mids = list(wf.get("team_member_ids") or [])
        self._bump()
        return {"ok": True, "workflow_id": out_wid, "team_scope": out_scope, "team_member_ids": out_mids}

    def create_workflow(self, name: str = "", blank: bool = True, client_id: str = "") -> dict[str, Any]:
        eff_cid = str(client_id or ACP_REQ_CLIENT_ID.get("") or "").strip()[:128]
        with self._lock:
            wf_name = str(name or "").strip() or f"Workflow {len(self._workflows) + 1}"
            wf = self._create_default_starter_workflow(wf_name, blank=bool(blank))
            wf["team_scope"] = "private"
            wf["team_member_ids"] = []
            self._workflows[wf["id"]] = wf
            if eff_cid:
                self._client_workflows[eff_cid] = wf["id"]
            else:
                self._active_workflow_id = wf["id"]
            self._save_workflows()
        self._bump()
        return {"ok": True, "workflow_id": wf["id"], "client_id": eff_cid, "state": self.snapshot(workflow_id=wf["id"])}

    def select_workflow(self, workflow_id: str, client_id: str = "", viewer_id: str = "", is_leader: bool = True) -> dict[str, Any]:
        wid = str(workflow_id or "").strip()
        eff_cid = str(client_id or ACP_REQ_CLIENT_ID.get("") or "").strip()[:128]
        with self._lock:
            if wid not in self._workflows:
                return {"ok": False, "error": self._t("wf_not_found")}
            if not is_leader and not self._workflow_allows_member_locked(self._workflows[wid], viewer_id, is_leader=False):
                return {"ok": False, "error_code": "WORKSPACE_FORBIDDEN", "error": "Workspace access denied by Leader."}
            if eff_cid:
                # Per-device/per-tab workspace selection: NEVER interrupts running workflows or other devices
                self._client_workflows[eff_cid] = wid
            self._active_workflow_id = wid
            self._save_workflows()
        return {"ok": True, "workflow_id": wid, "client_id": eff_cid, "state": self.snapshot(workflow_id=wid)}

    def update_workflow(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            return self.snapshot()
        pending_perm_ids: list[str] = []
        pending_gate_ids: list[str] = []
        with self._lock:
            wf = self._active_wf(str(payload.get("workflow_id") or ""))
            if "name" in payload and str(payload["name"]).strip():
                wf["name"] = str(payload["name"]).strip()[:60]
            if "cwd" in payload:
                c = str(payload.get("cwd") or "").strip()
                if c and os.path.isdir(c):
                    wf["cwd"] = os.path.abspath(c)
                    self._record_recent_project(wf["cwd"])
                    if "git_checkpoint" not in payload:
                        wf["git_checkpoint"] = os.path.isdir(os.path.join(wf["cwd"], ".git"))
            if "git_checkpoint" in payload:
                wf["git_checkpoint"] = bool(payload["git_checkpoint"])
            if "auto_approve" in payload:
                wf["auto_approve"] = bool(payload["auto_approve"])
                if wf["auto_approve"]:
                    wf_node_ids = {str(n.get("id") or "") for n in (wf.get("nodes") or []) if isinstance(n, dict)}
                    pending_perm_ids = [
                        pid for pid, pcard in self._pending_perms.items()
                        if not pcard.get("node_id") or str(pcard.get("node_id")) in wf_node_ids
                    ]
                    pending_gate_ids = []
                    for gid_k in list(self._gate_events.keys()):
                        gcard = self._pending_gates.get(gid_k) or {}
                        g_nid = str(gcard.get("node_id") or "")
                        if g_nid and g_nid not in wf_node_ids:
                            continue
                        g_node = self._find_node(g_nid, wf) if g_nid else None
                        g_mode = normalize_gate_mode(
                            gcard.get("gate_mode") or (g_node.get("gate_mode") if isinstance(g_node, dict) else "inherit")
                        )
                        if g_mode in ("inherit", "auto"):
                            pending_gate_ids.append(gid_k)
            if "pure_orchestrator" in payload:
                # Keep backward compatibility for legacy API callers while always leaving Root Node open
                wf["pure_orchestrator"] = False
            if "token_saver_mode" in payload:
                want_saver = bool(payload["token_saver_mode"])
                prev_saver = bool(wf.get("token_saver_mode", False))
                wf["token_saver_mode"] = want_saver
                if want_saver and not prev_saver:
                    wf["max_loops_user_override"] = "max_loops" in payload
                    if "max_loops" not in payload:
                        cur_ml = int(wf.get("max_loops", 3))
                        if cur_ml == 0 or cur_ml > TOKEN_SAVER_MAX_LOOPS:
                            wf["_pre_saver_max_loops"] = cur_ml
                            wf["max_loops"] = TOKEN_SAVER_MAX_LOOPS
                elif not want_saver and prev_saver:
                    wf["max_loops_user_override"] = False
                    if "max_loops" not in payload and "_pre_saver_max_loops" in wf:
                        prev_ml = int(wf.pop("_pre_saver_max_loops", 3))
                        if int(wf.get("max_loops", 3)) == TOKEN_SAVER_MAX_LOOPS:
                            wf["max_loops"] = prev_ml
            if "max_loops" in payload:
                raw_ml = payload.get("max_loops")
                if raw_ml in (None, "", "unlimited", "inf", "∞", 0, "0"):
                    wf["max_loops"] = 0
                else:
                    try:
                        ml = int(raw_ml)
                        wf["max_loops"] = 0 if ml <= 0 else min(999, ml)
                    except Exception:
                        pass
                if wf.get("token_saver_mode"):
                    wf["max_loops_user_override"] = True
            if "auto_fallback" in payload:
                wf["auto_fallback"] = _parse_bool(payload.get("auto_fallback"), True)
            has_wf_cd, wf_cd_val = _extract_cooldown_sec_from_payload(payload, allow_zero=False)
            if has_wf_cd:
                wf["cooldown_sec"] = wf_cd_val
                wf["fallback_cooldown_sec"] = wf_cd_val
            if "fallback_chain" in payload:
                raw_wfb = payload.get("fallback_chain")
                if not isinstance(raw_wfb, list):
                    raise FallbackValidationError("'fallback_chain' must be a list.", code="INVALID_FALLBACK_CHAIN")
                wf["fallback_chain"] = [normalize_fallback_entry(it, idx) for idx, it in enumerate(raw_wfb[:32])]
            if "internal_protocol" in payload:
                wf["internal_protocol"] = normalize_internal_protocol(payload.get("internal_protocol"), DEFAULT_INTERNAL_PROTOCOL)
            if "idle_reap_sec" in payload:
                wf["idle_reap_sec"] = normalize_idle_reap_sec(payload.get("idle_reap_sec"), DEFAULT_IDLE_REAP_SEC)
                self._idle_reap_sec = int(wf["idle_reap_sec"])
            if "auto_escalate" in payload:
                wf["auto_escalate"] = _parse_bool(payload.get("auto_escalate"), False)
            if "escalation_chain" in payload:
                wf["escalation_chain"] = normalize_escalation_chain(payload.get("escalation_chain"))
            if "preflight_checks" in payload:
                wf["preflight_checks"] = normalize_preflight_checks(payload.get("preflight_checks"))
            wf["updated_ts"] = round(time.time(), 3)
            self._save_workflows()
        for pid in pending_perm_ids:
            self.resolve_permission(pid, allow=True)
        for gid in pending_gate_ids:
            self.resolve_gate(gid, approved=True, note=("Auto duyệt" if self._get_lang() == "vi" else "Auto-approved"))
        self._bump()
        return {"ok": True, "state": self.snapshot()}

    def delete_workflow(self, workflow_id: str) -> dict[str, Any]:
        wid = str(workflow_id or "").strip()
        with self._lock:
            is_this_running = (
                self._status in ("running", "awaiting_gate", "awaiting_permission")
                and (self._running_workflow_id == wid or (not self._running_workflow_id and self._active_workflow_id == wid))
            )
            if is_this_running:
                return {"ok": False, "error": self._t("wf_running_before_delete")}
            if wid not in self._workflows:
                return {"ok": False, "error": self._t("wf_not_found")}
            if len(self._workflows) <= 1:
                return {"ok": False, "error": self._t("wf_keep_at_least_one")}
            self._workflows.pop(wid, None)
            fallback_wid = next(iter(self._workflows.keys()))
            if self._active_workflow_id == wid:
                self._active_workflow_id = fallback_wid
            for _ck, _cw in list(self._client_workflows.items()):
                if _cw == wid:
                    self._client_workflows[_ck] = fallback_wid
            self._save_workflows()
        self._bump()
        return {"ok": True, "state": self.snapshot(workflow_id=fallback_wid)}

    def _ensure_image_output_wire_locked(self, wf: dict[str, Any], src_node: dict[str, Any]) -> dict[str, Any] | None:
        """Ensure an image-producing node is wired directly to an Output node so generated images can be viewed directly."""
        if not src_node or src_node.get("type") == "output":
            return None
        nodes_by_id = {n["id"]: n for n in wf.get("nodes") or []}
        for e in wf.get("edges") or []:
            if e.get("from_node") == src_node["id"]:
                tgt = nodes_by_id.get(e.get("to_node", ""))
                if tgt and tgt.get("type") == "output":
                    return None

        out_node = next((n for n in (wf.get("nodes") or []) if n.get("type") == "output"), None)
        if out_node is None:
            out_node = self._make_node(
                node_type="output",
                title=("Đầu ra · Xem ảnh" if self._get_lang() == "vi" else "Image Output"),
                x=round(float(src_node.get("x", 390.0)) + 340.0, 1),
                y=round(float(src_node.get("y", 140.0)), 1),
            )
            wf["nodes"].append(out_node)

        edge = {
            "id": "e_" + uuid.uuid4().hex[:8],
            "from_node": src_node["id"],
            "from_port": "out",
            "to_node": out_node["id"],
            "to_port": "in",
        }
        wf["edges"].append(edge)
        return edge

    def _is_upstream_node_locked(self, wf: dict[str, Any], candidate_id: str, target_id: str) -> bool:
        """
        Return True iff candidate_id strictly precedes target_id:
        1. candidate_id is reachable from the workflow trigger node WITHOUT passing through target_id, AND
        2. candidate_id has a forward (non-reject) path leading to target_id.
        Using both conditions prevents downstream cycle edges from falsely classifying a downstream node as upstream.
        """
        if not candidate_id or not target_id or candidate_id == target_id:
            return False
        edges = wf.get("edges") or []
        fwd_adj: dict[str, list[str]] = collections.defaultdict(list)
        rev_adj: dict[str, list[str]] = collections.defaultdict(list)
        for e in edges:
            if e.get("from_port") == "reject":
                continue
            fn = str(e.get("from_node") or "")
            tn = str(e.get("to_node") or "")
            if fn and tn:
                fwd_adj[fn].append(tn)
                rev_adj[tn].append(fn)

        # Condition 1: reachable from trigger(s) without traversing outgoing edges of target_id
        triggers = [n["id"] for n in (wf.get("nodes") or []) if n.get("type") == "trigger"]
        if triggers:
            before_target: set[str] = set()
            q_fwd = collections.deque(triggers)
            while q_fwd:
                cur = q_fwd.popleft()
                if cur in before_target or cur == target_id:
                    continue
                before_target.add(cur)
                for nxt in fwd_adj.get(cur, ()):
                    if nxt != target_id and nxt not in before_target:
                        q_fwd.append(nxt)
            if candidate_id not in before_target:
                return False

        # Condition 2: reaches target_id via forward edges
        visited: set[str] = {target_id}
        q = collections.deque([target_id])
        while q:
            cur = q.popleft()
            for prev_id in rev_adj.get(cur, ()):
                if prev_id == candidate_id:
                    return True
                if prev_id and prev_id not in visited:
                    visited.add(prev_id)
                    q.append(prev_id)
        return False

    def _downstream_from_approved_locked(self, wf: dict[str, Any], rev_id: str) -> set[str]:
        """Return all node IDs reachable strictly downstream from rev_id's approved port."""
        adj: dict[str, list[tuple[str, str]]] = collections.defaultdict(list)
        for e in wf.get("edges") or []:
            if e.get("from_port") == "reject":
                continue
            adj[str(e.get("from_node") or "")].append((str(e.get("to_node") or ""), str(e.get("from_port") or "out")))
        downstream: set[str] = set()
        q: collections.deque[str] = collections.deque()
        for nxt, fp in adj.get(rev_id, ()):
            if fp == "approved" and nxt and nxt != rev_id and nxt not in downstream:
                downstream.add(nxt)
                q.append(nxt)
        while q:
            cur = q.popleft()
            for nxt, _ in adj.get(cur, ()):
                if nxt and nxt != rev_id and nxt not in downstream:
                    downstream.add(nxt)
                    q.append(nxt)
        return downstream

    def _ensure_review_reject_wire_locked(self, wf: dict[str, Any], rev_node: dict[str, Any]) -> list[dict[str, Any]]:
        """
        Ensure a `review` node has a clean loopback edge on port `reject`:
        1. Auto-heal any accidental backward `approved` edge pointing to an upstream node -> flip to `reject`.
        2. If no `reject` edge exists yet, auto-wire `reject` back to the immediate upstream builder/producer node(s).
        3. Also auto-wire `approved` to an existing `output` node if `approved` has no outgoing edge yet.
        Returns list of newly created or healed edges.
        """
        if not rev_node or rev_node.get("type") != "review":
            return []
        rid = rev_node["id"]
        nodes_by_id = {n["id"]: n for n in (wf.get("nodes") or [])}
        edges = wf.get("edges") or []
        changed_edges: list[dict[str, Any]] = []

        # 1. Heal miswired backward `approved` edges pointing to upstream nodes
        dedup_remove: set[str] = set()
        existing_reject_targets = {e["to_node"] for e in edges if e.get("from_node") == rid and e.get("from_port") == "reject"}
        for e in edges:
            if e.get("from_node") == rid and e.get("from_port") == "approved":
                tgt_id = str(e.get("to_node") or "")
                if self._is_upstream_node_locked(wf, tgt_id, rid):
                    if tgt_id in existing_reject_targets:
                        dedup_remove.add(e["id"])
                    else:
                        e["from_port"] = "reject"
                        existing_reject_targets.add(tgt_id)
                        changed_edges.append(e)
        if dedup_remove:
            wf["edges"] = [e for e in edges if e["id"] not in dedup_remove]
            edges = wf["edges"]

        # 2. If still no `reject` edge, pick best immediate upstream producer node(s)
        has_reject = any(e.get("from_node") == rid and e.get("from_port") == "reject" for e in edges)
        if not has_reject:
            downstream_ids = self._downstream_from_approved_locked(wf, rid)
            direct_in = [
                str(e.get("from_node") or "")
                for e in edges
                if e.get("to_node") == rid and e.get("from_port") != "reject"
            ]
            # Filter out trigger / review / output / downstream-cycle nodes
            valid_direct: list[dict[str, Any]] = []
            seen_cand: set[str] = set()
            for cid in direct_in:
                if cid in seen_cand or cid == rid or cid in downstream_ids or not self._is_upstream_node_locked(wf, cid, rid):
                    continue
                cn = nodes_by_id.get(cid)
                if cn and cn.get("type") in ("agent", "build", "image", "api"):
                    seen_cand.add(cid)
                    valid_direct.append(cn)

            # Prefer `agent` nodes directly feeding review; if none directly, walk 1 hop further upstream
            targets = [n for n in valid_direct if n.get("type") == "agent"] or valid_direct
            if not targets:
                visited = {rid}
                q = collections.deque(direct_in)
                while q and not targets:
                    cur = q.popleft()
                    if cur in visited or cur in downstream_ids:
                        continue
                    visited.add(cur)
                    cn = nodes_by_id.get(cur)
                    if cn and cn.get("type") in ("agent", "build", "image", "api"):
                        targets.append(cn)
                        break
                    for e in edges:
                        if e.get("to_node") == cur and e.get("from_port") != "reject":
                            q.append(str(e.get("from_node") or ""))

            for tgt in targets[:2]:
                edge = {
                    "id": "e_" + uuid.uuid4().hex[:8],
                    "from_node": rid,
                    "from_port": "reject",
                    "to_node": tgt["id"],
                    "to_port": "in",
                }
                edges.append(edge)
                changed_edges.append(edge)

        # 3. Ensure `approved` leads somewhere (connect to Output node if available and disconnected)
        has_approved = any(e.get("from_node") == rid and e.get("from_port") == "approved" for e in edges)
        if not has_approved:
            out_node = next((n for n in (wf.get("nodes") or []) if n.get("type") == "output"), None)
            if out_node is not None:
                edge = {
                    "id": "e_" + uuid.uuid4().hex[:8],
                    "from_node": rid,
                    "from_port": "approved",
                    "to_node": out_node["id"],
                    "to_port": "in",
                }
                edges.append(edge)
                changed_edges.append(edge)

        return changed_edges

    def _validate_group_assignment_locked(
        self,
        wf: dict[str, Any],
        node_id: str,
        raw_group_id: Any,
    ) -> tuple[bool, str | None, str, str]:
        """Validate Node Group (`group_id`) assignment with multi-level cycle detection."""
        clean_nid = str(node_id or "").strip()
        raw_gid = str(raw_group_id or "").strip()[:48]
        lang = self._get_lang()
        if not raw_gid:
            return True, None, "", ""
        if raw_gid == "__root__":
            return True, "__root__", "", ""
        if clean_nid and raw_gid == clean_nid:
            return (
                False,
                None,
                "group_cycle_detected",
                _acp_t(lang, "group_cycle_detected", node_id=clean_nid, target_id=raw_gid, hooks=self._hooks),
            )
        target_node = self._find_node(raw_gid, wf)
        if not target_node:
            return (
                False,
                None,
                "invalid_group_id",
                _acp_t(lang, "invalid_group_id", target_id=raw_gid, hooks=self._hooks),
            )
        target_id = str(target_node["id"])
        if clean_nid and target_id == clean_nid:
            return (
                False,
                None,
                "group_cycle_detected",
                _acp_t(lang, "group_cycle_detected", node_id=clean_nid, target_id=target_id, hooks=self._hooks),
            )
        if target_node.get("type") == "trigger":
            return (
                False,
                None,
                "invalid_group_target",
                _acp_t(lang, "invalid_group_target", hooks=self._hooks),
            )
        # Multi-level cycle detection across nested Node Group ancestors
        cur_anc = str(target_node.get("group_id") or "").strip()
        seen_anc: set[str] = {target_id}
        if clean_nid:
            seen_anc.add(clean_nid)
        while cur_anc and cur_anc != "__root__":
            anc_node = self._find_node(cur_anc, wf)
            anc_id = str(anc_node["id"]) if anc_node else cur_anc
            if anc_id in seen_anc:
                return (
                    False,
                    None,
                    "group_cycle_detected",
                    _acp_t(lang, "group_cycle_detected", node_id=clean_nid or target_id, target_id=target_id, hooks=self._hooks),
                )
            seen_anc.add(anc_id)
            cur_anc = str(anc_node.get("group_id") or "").strip() if anc_node else ""
        return True, target_id, "", ""

    def add_node(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            return {"ok": False, "error": "Missing node configuration."}
        ntype = str(payload.get("type") or "agent").strip().lower()
        if ntype not in NODE_TYPE_MAP:
            return {"ok": False, "error": f"Invalid node type: {ntype}"}
        eff_lang = _norm_acp_lang(payload.get("lang")) if payload.get("lang") else self._get_lang()
        loc_meta = _localized_node_type_map(eff_lang).get(ntype, NODE_TYPE_MAP[ntype])
        with self._lock:
            wf = self._active_wf(str(payload.get("workflow_id") or ""))
            if ntype == "trigger" and any(n["type"] == "trigger" for n in wf["nodes"]):
                return {"ok": False, "error": "Workflow already has a Root Trigger node."}
            # Auto-position cleanly without overlapping any existing or previously added node
            cand_x = _safe_finite_coord(payload.get("x")) if "x" in payload else None
            cand_y = _safe_finite_coord(payload.get("y")) if "y" in payload else None
            if cand_x is not None and cand_y is not None:
                raw_x = cand_x
                raw_y = cand_y
            else:
                max_x = max((float(n.get("x", 60)) for n in wf["nodes"]), default=60.0)
                idx = len(wf["nodes"])
                raw_x = max_x + 340.0
                raw_y = 140.0 + (idx % 3) * 235.0
            nx, ny = _find_non_overlapping_slot(wf["nodes"], raw_x, raw_y)
            raw_tm = payload.get("tool_match")
            tm_list = (
                [str(x).strip() for x in raw_tm if str(x).strip()][:24]
                if isinstance(raw_tm, list)
                else (
                    [x.strip() for x in str(raw_tm).split(",") if x.strip()][:24]
                    if isinstance(raw_tm, str) and raw_tm.strip()
                    else None
                )
            )
            norm_gid: str | None = None
            if "group_id" in payload:
                ok_grp, cand_gid, err_code, err_msg = self._validate_group_assignment_locked(
                    wf,
                    str(payload.get("node_id") or payload.get("id") or "").strip(),
                    payload.get("group_id"),
                )
                if not ok_grp:
                    if err_code == "group_cycle_detected":
                        return {
                            "ok": False,
                            "error": "group_cycle_detected",
                            "code": "group_cycle_detected",
                            "status_code": 400,
                            "message": err_msg,
                        }
                    norm_gid = None
                else:
                    norm_gid = cand_gid
            _has_node_cd, _node_cd_val = _extract_cooldown_sec_from_payload(payload, allow_zero=True)
            _node_auto_fb = (
                None
                if ("auto_fallback" not in payload or payload.get("auto_fallback") is None)
                else _parse_bool(payload.get("auto_fallback"), True)
            )
            node = self._make_node(
                node_type=ntype,
                title=str(payload.get("title") or "").strip() or loc_meta["title"],
                x=nx,
                y=ny,
                tool_id=str(payload.get("tool_id") or "").strip(),
                model_id=str(payload.get("model_id") or "").strip(),
                connector_id=str(payload.get("connector_id") or "").strip(),
                system_prompt=str(payload.get("system_prompt") or "").strip(),
                acp_mode=str(payload.get("acp_mode") or "default").strip(),
                cwd=str(payload.get("cwd") or "").strip(),
                branch_tag=str(payload.get("branch_tag") or "").strip(),
                group_id=norm_gid,
                enabled=_parse_bool(payload.get("enabled"), True),
                tool_match=tm_list,
                auto_restart=_parse_bool(payload.get("auto_restart"), False),
                timer_armed=_parse_bool(payload.get("timer_armed"), False),
                timer_target_ts=_safe_timer_ts(payload.get("timer_target_ts")),
                auto_fallback=_node_auto_fb,
                cooldown_sec=_node_cd_val if _has_node_cd else 0,
                fallback_chain=payload.get("fallback_chain") if isinstance(payload.get("fallback_chain"), list) else [],
                max_tool_steps=int(payload.get("max_tool_steps") if payload.get("max_tool_steps") is not None else DEFAULT_MAX_TOOL_STEPS),
                preflight_checks=payload.get("preflight_checks") if isinstance(payload.get("preflight_checks"), list) else [],
                script_command=str(payload.get("script_command") or "").strip(),
                script_timeout_sec=int(payload.get("script_timeout_sec") or DEFAULT_SCRIPT_TIMEOUT_SEC),
                mcp_servers=payload.get("mcp_servers") if isinstance(payload.get("mcp_servers"), list) else [],
                auto_escalate=(
                    None
                    if ("auto_escalate" not in payload or payload.get("auto_escalate") is None)
                    else _parse_bool(payload.get("auto_escalate"), False)
                ),
                escalation_chain=payload.get("escalation_chain") if isinstance(payload.get("escalation_chain"), list) else [],
                gate_mode=normalize_gate_mode(payload.get("gate_mode")),
            )
            wf["nodes"].append(node)
            # When adding a node inside a Node Group (Nhóm Điều phối), optionally auto-wire from the group Lead node
            if norm_gid and norm_gid != "__root__" and payload.get("auto_wire_group", True):
                grp_lead = self._find_node(norm_gid, wf)
                if grp_lead and grp_lead.get("type") == "lead" and ntype not in ("trigger",):
                    edge_exists = any(
                        e.get("from_node") == norm_gid and e.get("to_node") == node["id"]
                        for e in wf["edges"]
                    )
                    if not edge_exists:
                        wf["edges"].append({
                            "id": f"e_{uuid.uuid4().hex[:8]}",
                            "from_node": norm_gid,
                            "from_port": "out",
                            "to_node": node["id"],
                            "to_port": "in",
                        })
            if ntype == "image":
                self._ensure_image_output_wire_locked(wf, node)
            wf["updated_ts"] = round(time.time(), 3)
            self._save_workflows()
        self._bump()
        return {"ok": True, "node": self._serialize_node(node, {t["id"]: t for t in self.discover_tools()}), "state": self.snapshot()}

    def update_node(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            return {"ok": False, "error": self._t("missing_payload")}
        nid = str(payload.get("node_id") or payload.get("id") or "").strip()
        with self._lock:
            wf = self._active_wf(str(payload.get("workflow_id") or ""))
            node = self._find_node(nid, wf)
            if not node:
                return {"ok": False, "error": self._t("node_not_found", node_id=nid)}
            has_group_update = "group_id" in payload
            validated_group_id: str | None = None
            if has_group_update:
                ok_grp, cand_gid, err_code, err_msg = self._validate_group_assignment_locked(
                    wf,
                    str(node["id"]),
                    payload.get("group_id"),
                )
                if not ok_grp:
                    return {
                        "ok": False,
                        "error": err_code,
                        "code": err_code,
                        "status_code": 400,
                        "message": err_msg,
                    }
                validated_group_id = cand_gid
            if "title" in payload and str(payload["title"]).strip():
                node["title"] = str(payload["title"]).strip()[:60]
            _cspace = str(payload.get("coord_space") or "").strip().lower()
            if _cspace == "root_desktop" and any(k in payload for k in ("root_x", "root_y", "x", "y")):
                rx_d = _safe_finite_coord(payload.get("root_x"))
                if rx_d is None and "x" in payload:
                    rx_d = _safe_finite_coord(payload.get("x"))
                ry_d = _safe_finite_coord(payload.get("root_y"))
                if ry_d is None and "y" in payload:
                    ry_d = _safe_finite_coord(payload.get("y"))
                if rx_d is not None:
                    gx_u = (rx_d - 72.0) / 390.0
                    node["root_gx"] = round(gx_u, 4)
                    node["root_x"] = rx_d
                    node["team_root_x"] = round(72.0 + gx_u * 320.0, 1)
                    node["custom_root_pos"] = True
                if ry_d is not None:
                    gy_u = (ry_d - 72.0) / 445.0
                    node["root_gy"] = round(gy_u, 4)
                    node["root_y"] = ry_d
                    node["team_root_y"] = round(72.0 + gy_u * 122.0, 1)
                    node["custom_root_pos"] = True
            elif _cspace == "root_team" and any(k in payload for k in ("team_root_x", "team_root_y", "x", "y")):
                rx_t = _safe_finite_coord(payload.get("team_root_x"))
                if rx_t is None and "x" in payload:
                    rx_t = _safe_finite_coord(payload.get("x"))
                ry_t = _safe_finite_coord(payload.get("team_root_y"))
                if ry_t is None and "y" in payload:
                    ry_t = _safe_finite_coord(payload.get("y"))
                if rx_t is not None:
                    gx_u = (rx_t - 72.0) / 320.0
                    node["root_gx"] = round(gx_u, 4)
                    node["team_root_x"] = rx_t
                    node["root_x"] = round(72.0 + gx_u * 390.0, 1)
                    node["custom_root_pos"] = True
                if ry_t is not None:
                    gy_u = (ry_t - 72.0) / 122.0
                    node["root_gy"] = round(gy_u, 4)
                    node["team_root_y"] = ry_t
                    node["root_y"] = round(72.0 + gy_u * 445.0, 1)
                    node["custom_root_pos"] = True
            elif _cspace == "ingroup_team" and ("x" in payload or "y" in payload):
                if "x" in payload:
                    ix_d = _safe_finite_coord(payload["x"])
                    if ix_d is not None:
                        node["x"] = round(ix_d * (390.0 / 320.0), 1)
                if "y" in payload:
                    iy_d = _safe_finite_coord(payload["y"])
                    if iy_d is not None:
                        node["y"] = round(iy_d * (380.0 / 116.0), 1)
            else:
                if "x" in payload:
                    fx = _safe_finite_coord(payload["x"])
                    if fx is not None:
                        node["x"] = fx
                if "y" in payload:
                    fy = _safe_finite_coord(payload["y"])
                    if fy is not None:
                        node["y"] = fy
                frx = _safe_finite_coord(payload.get("root_x"))
                fry = _safe_finite_coord(payload.get("root_y"))
                ftrx = _safe_finite_coord(payload.get("team_root_x"))
                ftry = _safe_finite_coord(payload.get("team_root_y"))
                if frx is not None:
                    node["root_x"] = frx
                    node["custom_root_pos"] = True
                    if ftrx is None:
                        gx_u = (frx - 72.0) / 390.0
                        node["root_gx"] = round(gx_u, 4)
                        node["team_root_x"] = round(72.0 + gx_u * 320.0, 1)
                if fry is not None:
                    node["root_y"] = fry
                    node["custom_root_pos"] = True
                    if ftry is None:
                        gy_u = (fry - 72.0) / 445.0
                        node["root_gy"] = round(gy_u, 4)
                        node["team_root_y"] = round(72.0 + gy_u * 122.0, 1)
                if ftrx is not None:
                    node["team_root_x"] = ftrx
                    node["custom_root_pos"] = True
                    if frx is None:
                        gx_u = (ftrx - 72.0) / 320.0
                        node["root_gx"] = round(gx_u, 4)
                        node["root_x"] = round(72.0 + gx_u * 390.0, 1)
                if ftry is not None:
                    node["team_root_y"] = ftry
                    node["custom_root_pos"] = True
                    if fry is None:
                        gy_u = (ftry - 72.0) / 122.0
                        node["root_gy"] = round(gy_u, 4)
                        node["root_y"] = round(72.0 + gy_u * 445.0, 1)
            if "system_prompt" in payload:
                node["system_prompt"] = str(payload.get("system_prompt") or "")
            if "acp_mode" in payload and str(payload["acp_mode"]) in ("default", "plan", "accept-edits"):
                node["acp_mode"] = str(payload["acp_mode"])
            if "gate_mode" in payload:
                node["gate_mode"] = normalize_gate_mode(payload.get("gate_mode"))
            if "enabled" in payload:
                node["enabled"] = _parse_bool(payload.get("enabled"), True)
                if not node["enabled"] and node.get("type") == "timer":
                    node["timer_armed"] = False
                    node["timer_target_ts"] = 0.0
                    if node.get("status") == "waiting_timer":
                        node["status"] = "stopped"
                        node["status_text"] = self._t("timer_status_disabled")
                    self._cancel_sleeping_timer_runs_locked(wf["id"], str(node["id"]))
            if "auto_restart" in payload:
                node["auto_restart"] = _parse_bool(payload.get("auto_restart"), False)
                if not node["auto_restart"] and "timer_armed" not in payload and node.get("type") == "timer":
                    if node.get("status") != "waiting_timer":
                        node["timer_armed"] = False
            if "timer_armed" in payload:
                want_armed = _parse_bool(payload.get("timer_armed"), False)
                node["timer_armed"] = want_armed if bool(node.get("enabled", True)) else False
                if not node["timer_armed"]:
                    node["timer_target_ts"] = 0.0
                    if node.get("type") == "timer":
                        if node.get("status") == "waiting_timer":
                            node["status"] = "stopped"
                            node["status_text"] = self._t("timer_status_stopped")
                        self._cancel_sleeping_timer_runs_locked(wf["id"], str(node["id"]))
            if "timer_target_ts" in payload:
                node["timer_target_ts"] = _safe_timer_ts(payload.get("timer_target_ts")) if bool(node.get("enabled", True)) else 0.0
            if "cwd" in payload:
                raw_cwd = str(payload.get("cwd") or "").strip()
                node["cwd"] = os.path.abspath(raw_cwd) if (raw_cwd and os.path.isdir(raw_cwd)) else raw_cwd
                if node["cwd"] and os.path.isdir(node["cwd"]):
                    self._record_recent_project(node["cwd"])
            if "branch_tag" in payload:
                node["branch_tag"] = str(payload.get("branch_tag") or "").strip()[:24]
            if has_group_update:
                node["group_id"] = validated_group_id
            if "tool_match" in payload:
                raw_tm = payload.get("tool_match")
                if isinstance(raw_tm, list):
                    node["tool_match"] = [str(x).strip() for x in raw_tm if str(x).strip()][:24]
                elif isinstance(raw_tm, str):
                    node["tool_match"] = [x.strip() for x in raw_tm.split(",") if x.strip()][:24]
                else:
                    node["tool_match"] = []
            if "connector_id" in payload:
                node["connector_id"] = str(payload.get("connector_id") or "").strip()
            old_tool = node.get("tool_id", "")
            if "tool_id" in payload:
                new_tid = str(payload.get("tool_id") or "").strip()
                node["tool_id"] = new_tid
                if new_tid.startswith("api:"):
                    node["connector_id"] = new_tid.split(":", 1)[1]
                if new_tid and new_tid != old_tool and "model_id" not in payload:
                    tinfo = self._get_tool(new_tid)
                    if tinfo:
                        node["model_id"] = tinfo.get("default_model_id") or "default"
                elif not new_tid and "model_id" not in payload:
                    node["model_id"] = ""
            if "model_id" in payload:
                new_mid = str(payload.get("model_id") or "").strip()
                if new_mid or not node.get("tool_id"):
                    node["model_id"] = new_mid
            if "auto_fallback" in payload:
                node["auto_fallback"] = (
                    None
                    if payload.get("auto_fallback") is None
                    else _parse_bool(payload.get("auto_fallback"), True)
                )
            has_n_cd, n_cd_val = _extract_cooldown_sec_from_payload(payload, allow_zero=True)
            if has_n_cd:
                node["cooldown_sec"] = n_cd_val
                node["fallback_cooldown_sec"] = n_cd_val
            if "fallback_chain" in payload:
                raw_nfb = payload.get("fallback_chain")
                if not isinstance(raw_nfb, list):
                    raise FallbackValidationError("'fallback_chain' must be a list.", code="INVALID_FALLBACK_CHAIN")
                node["fallback_chain"] = [normalize_fallback_entry(it, idx) for idx, it in enumerate(raw_nfb[:32])]
            if "max_tool_steps" in payload and payload.get("max_tool_steps") is not None and not isinstance(payload.get("max_tool_steps"), bool):
                node["max_tool_steps"] = max(0, min(24, int(payload["max_tool_steps"])))
            if "preflight_checks" in payload:
                node["preflight_checks"] = normalize_preflight_checks(payload.get("preflight_checks"))
            if "script_command" in payload:
                node["script_command"] = str(payload.get("script_command") or "").strip()
            if "script_timeout_sec" in payload and payload.get("script_timeout_sec") is not None and not isinstance(payload.get("script_timeout_sec"), bool):
                try:
                    node["script_timeout_sec"] = max(1, min(3600, int(payload["script_timeout_sec"])))
                except (TypeError, ValueError):
                    pass
            if "mcp_servers" in payload:
                raw_mcps = payload.get("mcp_servers")
                if isinstance(raw_mcps, list):
                    node["mcp_servers"] = [str(s).strip() for s in raw_mcps if str(s).strip()][:32]
                elif isinstance(raw_mcps, str):
                    node["mcp_servers"] = [s.strip() for s in raw_mcps.split(",") if s.strip()][:32]
                else:
                    node["mcp_servers"] = []
            if "auto_escalate" in payload:
                node["auto_escalate"] = (
                    None
                    if payload.get("auto_escalate") is None
                    else _parse_bool(payload.get("auto_escalate"), False)
                )
            if "escalation_chain" in payload:
                node["escalation_chain"] = normalize_escalation_chain(payload.get("escalation_chain"))
            wf["updated_ts"] = round(time.time(), 3)
            is_live_preview = bool(payload.get("live_preview"))
            has_coord_key = any(k in payload for k in ("x", "y", "root_x", "root_y", "team_root_x", "team_root_y"))
            move_only = has_coord_key and set(payload.keys()).issubset({
                "node_id", "id", "x", "y", "root_x", "root_y", "team_root_x", "team_root_y",
                "coord_space", "is_root", "is_group", "live_preview",
                "room_id", "team_room_id", "actor_uid", "member_uid",
            })
            if not is_live_preview:
                self._save_workflows()
        if is_live_preview or move_only:
            move_rec: dict[str, Any] = {
                "node_id": node["id"],
                "x": node.get("x", 0.0),
                "y": node.get("y", 0.0),
                "is_root": bool(
                    payload.get("is_root")
                    or _cspace in ("root_desktop", "root_team")
                    or (_safe_finite_coord(payload.get("root_x")) is not None)
                    or (_safe_finite_coord(payload.get("root_y")) is not None)
                    or (_safe_finite_coord(payload.get("team_root_x")) is not None)
                    or (_safe_finite_coord(payload.get("team_root_y")) is not None)
                ),
                "is_group": bool(payload.get("is_group") or node.get("type") == "lead"),
                "live_preview": is_live_preview,
            }
            if _cspace:
                move_rec["coord_space"] = _cspace
            for rk in ("root_x", "root_y", "root_gx", "root_gy", "team_root_x", "team_root_y"):
                if rk in node:
                    move_rec[rk] = node[rk]
            self._bump_live_move(move_rec)
            if is_live_preview:
                node_brief: dict[str, Any] = {
                    "id": node["id"],
                    "type": node.get("type", "agent"),
                    "x": node.get("x", 0.0),
                    "y": node.get("y", 0.0),
                }
                for rk in ("root_x", "root_y", "root_gx", "root_gy", "team_root_x", "team_root_y"):
                    if rk in node:
                        node_brief[rk] = node[rk]
                if "custom_root_pos" in node:
                    node_brief["custom_root_pos"] = bool(node["custom_root_pos"])
                return {
                    "ok": True,
                    "live_preview": True,
                    "seq": self._seq,
                    "node": node_brief,
                }
        else:
            self._bump()
        snap = self.snapshot()
        updated_node_ser = next(
            (sn for sn in ((snap.get("workflow") or {}).get("nodes") or []) if isinstance(sn, dict) and sn.get("id") == node["id"]),
            None,
        )
        out_res: dict[str, Any] = {"ok": True, "state": snap}
        if updated_node_ser is not None:
            out_res["node"] = updated_node_ser
        return out_res

    def delete_node(self, node_id: str) -> dict[str, Any]:
        nid = str(node_id or "").strip()
        with self._lock:
            wf = self._active_wf()
            node = self._find_node(nid, wf)
            if not node:
                return {"ok": False, "error": self._t("node_not_found_short")}
            if node.get("type") == "trigger":
                return {"ok": False, "error": self._t("cannot_delete_trigger")}
            nid = str(node["id"])
            parent_gid = str(node.get("group_id") or "").strip()[:48] or None
            for other in wf["nodes"]:
                if other["id"] != nid and str(other.get("group_id") or "").strip() == nid:
                    other["group_id"] = parent_gid
            wf["nodes"] = [n for n in wf["nodes"] if n["id"] != nid]
            wf["edges"] = [e for e in wf["edges"] if e["from_node"] != nid and e["to_node"] != nid]
            cli = self._clients.pop(nid, None)
            self._client_keys.pop(nid, None)
            if cli is not None:
                cli.close()
            wf["updated_ts"] = round(time.time(), 3)
            self._save_workflows()
        self._bump()
        return {"ok": True, "state": self.snapshot()}

    def connect_edge(self, from_node: str, from_port: str, to_node: str, to_port: str = "in") -> dict[str, Any]:
        fn = str(from_node or "").strip()
        tn = str(to_node or "").strip()
        fp = str(from_port or "out").strip()
        tp = str(to_port or "in").strip()
        if not fn or not tn or fn == tn:
            return {"ok": False, "error": self._t("cannot_self_connect")}
        with self._lock:
            wf = self._active_wf()
            src = self._find_node(fn, wf)
            dst = self._find_node(tn, wf)
            if not src or not dst:
                return {"ok": False, "error": self._t("edge_nodes_missing")}
            fn = str(src["id"])
            tn = str(dst["id"])
            if fn == tn:
                return {"ok": False, "error": self._t("cannot_self_connect")}
            if dst.get("type") == "trigger":
                return {"ok": False, "error": self._t("cannot_connect_to_trigger")}
            if src.get("type") in ("output", "tool"):
                return {"ok": False, "error": self._t("node_no_output_port")}
            valid_out_ports = [p["id"] for p in NODE_TYPE_MAP[src["type"]]["outputs"]]
            if src.get("type") == "review":
                is_back = self._is_upstream_node_locked(wf, tn, fn)
                if fp not in valid_out_ports:
                    fp = "reject" if is_back else "approved"
                elif fp == "approved" and is_back:
                    fp = "reject"
            elif fp not in valid_out_ports:
                fp = valid_out_ports[0] if valid_out_ports else "out"
            # Deduplicate
            for e in wf["edges"]:
                if e["from_node"] == fn and e["from_port"] == fp and e["to_node"] == tn and e["to_port"] == tp:
                    return {"ok": True, "edge": dict(e), "state": self.snapshot()}
            edge = {"id": "e_" + uuid.uuid4().hex[:8], "from_node": fn, "from_port": fp, "to_node": tn, "to_port": tp}
            wf["edges"].append(edge)
            if dst.get("type") == "review" and fp != "reject":
                self._ensure_review_reject_wire_locked(wf, dst)
            wf["updated_ts"] = round(time.time(), 3)
            self._save_workflows()
        self._bump()
        return {"ok": True, "edge": edge, "state": self.snapshot()}

    def disconnect_edge(self, edge_id: str = "", from_node: str = "", from_port: str = "", to_node: str = "") -> dict[str, Any]:
        eid = str(edge_id or "").strip()
        with self._lock:
            wf = self._active_wf()
            before = len(wf["edges"])
            if eid:
                wf["edges"] = [e for e in wf["edges"] if e["id"] != eid]
            else:
                raw_fn = str(from_node or "").strip()
                raw_tn = str(to_node or "").strip()
                src = self._find_node(raw_fn, wf) if raw_fn else None
                dst = self._find_node(raw_tn, wf) if raw_tn else None
                eff_fn = str(src["id"]) if isinstance(src, dict) and src.get("id") else raw_fn
                eff_tn = str(dst["id"]) if isinstance(dst, dict) and dst.get("id") else raw_tn
                wf["edges"] = [
                    e
                    for e in wf["edges"]
                    if not (
                        (e["from_node"] == raw_fn or e["from_node"] == eff_fn)
                        and (e["to_node"] == raw_tn or e["to_node"] == eff_tn)
                        and (not from_port or e["from_port"] == from_port)
                    )
                ]
            if len(wf["edges"]) != before:
                wf["updated_ts"] = round(time.time(), 3)
                self._save_workflows()
        self._bump()
        return {"ok": True, "state": self.snapshot()}

    def update_config(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            return self.snapshot()
        with self._lock:
            wf = self._active_wf()
            if "cwd" in payload and str(payload["cwd"]).strip() and os.path.isdir(str(payload["cwd"]).strip()):
                wf["cwd"] = os.path.abspath(str(payload["cwd"]).strip())
                self._record_recent_project(wf["cwd"])
                if "git_checkpoint" not in payload:
                    wf["git_checkpoint"] = os.path.isdir(os.path.join(wf["cwd"], ".git"))
            if "token_saver_mode" in payload:
                want_saver = bool(payload["token_saver_mode"])
                prev_saver = bool(wf.get("token_saver_mode", False))
                wf["token_saver_mode"] = want_saver
                if want_saver and not prev_saver and "max_loops" not in payload:
                    cur_ml = int(wf.get("max_loops", 3))
                    if cur_ml == 0 or cur_ml > TOKEN_SAVER_MAX_LOOPS:
                        wf["_pre_saver_max_loops"] = cur_ml
                        wf["max_loops"] = TOKEN_SAVER_MAX_LOOPS
                    wf["max_loops_user_override"] = False
                elif not want_saver and prev_saver:
                    wf["max_loops_user_override"] = False
                    if "max_loops" not in payload and "_pre_saver_max_loops" in wf:
                        prev_ml = int(wf.pop("_pre_saver_max_loops", 3))
                        if int(wf.get("max_loops", 3)) == TOKEN_SAVER_MAX_LOOPS:
                            wf["max_loops"] = prev_ml
            if "max_loops" in payload:
                raw_ml = payload.get("max_loops")
                wf["max_loops"] = 0 if raw_ml in (None, "", "unlimited", "inf", "∞", 0, "0") else max(0, min(999, int(raw_ml)))
                if wf.get("token_saver_mode"):
                    wf["max_loops_user_override"] = True
            if "git_checkpoint" in payload:
                wf["git_checkpoint"] = bool(payload["git_checkpoint"])
            if "direct_tool_id" in payload and str(payload["direct_tool_id"]).strip():
                self._direct_tool_id = str(payload["direct_tool_id"]).strip()
            if "direct_model_id" in payload and str(payload["direct_model_id"]).strip():
                self._direct_model_id = str(payload["direct_model_id"]).strip()
            if "node_id" in payload or "role" in payload:
                nid = str(payload.get("node_id") or payload.get("role") or "").strip()
                node = self._find_node(nid, wf)
                if node:
                    self.update_node({**payload, "node_id": node["id"]})
                    return self.snapshot()
            self._save_workflows()
        self._bump()
        return self.snapshot()

    def register_worker_cid(self, cid: str | None) -> None:
        c = str(cid or "").strip()
        if not c or c in ("default", "new", "ui_active"):
            return
        register_acp_worker_cid(c)
        with self._lock:
            if len(self._worker_cids) > 2048:
                self._worker_cids.clear()
            self._worker_cids.add(c)

    def is_acp_worker_cid(self, cid: str | None) -> bool:
        c = str(cid or "").strip()
        if not c:
            return False
        if is_acp_worker_cid(c):
            return True
        with self._lock:
            if c in self._worker_cids or c in self._ide_waiters:
                return True
            if c in self._ide_node_cids.values():
                return True
            for cli in self._clients.values():
                if str(getattr(cli, "session_id", "") or "").strip() == c:
                    return True
        return False

    def has_ide_waiter(self, cid: str | None) -> bool:
        c = str(cid or "").strip()
        if not c:
            return False
        with self._lock:
            return c in self._ide_waiters

    def notify_ide_reply(self, cid: str, text: str) -> None:
        c = str(cid or "").strip()
        if not c or not text:
            return
        with self._lock:
            waiter = self._ide_waiters.get(c)
        if waiter:
            evt, box = waiter
            box["text"] = str(text)
            evt.set()

    def wait_for_seq(self, since_seq: int, wait_sec: float = 0.0, workflow_id: str = "") -> dict[str, Any]:
        self.maybe_reload_workflows()
        w = max(0.0, min(25.0, float(wait_sec or 0.0)))
        if w > 0.0 and since_seq > 0:
            deadline = time.monotonic() + w
            with self._cond:
                while self._seq <= since_seq:
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        break
                    self._cond.wait(timeout=rem)
        self.maybe_reload_workflows()
        if since_seq > 0:
            with self._lock:
                cur_seq = self._seq
                cur_full_seq = self._full_seq
                if cur_seq > since_seq and cur_full_seq <= since_seq:
                    scoped_wf = self._active_wf(workflow_id)
                    scoped_nids = {n["id"] for n in (scoped_wf.get("nodes") or []) if isinstance(n, dict) and n.get("id")}
                    delta_moves = [
                        dict(m)
                        for m in self._live_move_log
                        if int(m.get("seq") or 0) > since_seq and (not scoped_nids or str(m.get("node_id") or "") in scoped_nids)
                    ]
                    return {
                        "ok": True,
                        "seq": cur_seq,
                        "full_seq": cur_full_seq,
                        "live_moves_only": True,
                        "live_moves": delta_moves,
                        "live_cursors": self.get_live_cursors(include_hidden=True, since_seq=since_seq),
                    }
        return self.snapshot(workflow_id=workflow_id)

    def _ensure_direct_session(self, tool_id: str, session_id: str = "", create_new: bool = False, title: str = "") -> dict[str, Any]:
        tid = str(tool_id or self._direct_tool_id or "agy_acp").strip()
        with self._lock:
            lst = self._direct_sessions.setdefault(tid, [])
            if not create_new and session_id:
                for s in lst:
                    if s["id"] == session_id:
                        self._direct_tool_id = tid
                        self._active_direct_session_id = s["id"]
                        self._direct_messages = s["messages"]
                        return s
            if not create_new and lst:
                s = lst[0]
                self._direct_tool_id = tid
                self._active_direct_session_id = s["id"]
                self._direct_messages = s["messages"]
                return s
            tinfo = self._get_tool(tid)
            def_m = (tinfo or {}).get("default_model_id") or "default"
            sid = "ds_" + uuid.uuid4().hex[:8]
            s = {
                "id": sid,
                "tool_id": tid,
                "title": (title or "").strip() or f"Phiên mới ({(tinfo or {}).get('short_name') or tid})",
                "model_id": def_m,
                "updated_ts": round(time.time(), 3),
                "messages": [],
            }
            lst.insert(0, s)
            if len(lst) > 30:
                del lst[30:]
            self._direct_tool_id = tid
            self._direct_model_id = def_m
            self._active_direct_session_id = sid
            self._direct_messages = s["messages"]
            # Reset cached direct client so a fresh session starts clean
            old_cli = self._clients.pop("direct", None)
            self._client_keys.pop("direct", None)
            if old_cli is not None:
                old_cli.close()
            return s

    def create_direct_session(self, tool_id: str, title: str = "") -> dict[str, Any]:
        s = self._ensure_direct_session(tool_id, create_new=True, title=title)
        self._bump()
        return {"ok": True, "session": {k: v for k, v in s.items() if k != "messages"}, "state": self.snapshot()}

    def select_direct_session(self, tool_id: str, session_id: str = "") -> dict[str, Any]:
        s = self._ensure_direct_session(tool_id, session_id=session_id, create_new=False)
        self._bump()
        return {"ok": True, "session": {k: v for k, v in s.items() if k != "messages"}, "detail": self.get_node_detail("direct"), "state": self.snapshot()}

    def list_direct_sessions_summary(self) -> dict[str, list[dict[str, Any]]]:
        with self._lock:
            out: dict[str, list[dict[str, Any]]] = {}
            for tid, lst in self._direct_sessions.items():
                out[tid] = [
                    {
                        "id": s["id"],
                        "tool_id": tid,
                        "title": s["title"],
                        "model_id": s.get("model_id", ""),
                        "message_count": len(s.get("messages") or []),
                        "last_preview": _short_preview((s["messages"][-1].get("text") if s.get("messages") else ""), 70),
                        "updated_ts": s.get("updated_ts", 0.0),
                        "is_active": s["id"] == self._active_direct_session_id and tid == self._direct_tool_id,
                    }
                    for s in lst
                ]
            return out

    @staticmethod
    def _resolve_effective_max_loops(wf: dict[str, Any]) -> int:
        """Resolve effective QA loop cap, capping to TOKEN_SAVER_MAX_LOOPS when Token Saver is active unless user explicitly overrode."""
        raw_ml = int(wf.get("max_loops", 3))
        if bool(wf.get("token_saver_mode", False)) and not bool(wf.get("max_loops_user_override", False)):
            if raw_ml == 0 or raw_ml > TOKEN_SAVER_MAX_LOOPS:
                return TOKEN_SAVER_MAX_LOOPS
        return raw_ml

    @staticmethod
    def _resolve_effective_model(node: dict[str, Any], wf: dict[str, Any]) -> tuple[str, bool]:
        """
        Resolve effective model for a node.
        When `wf['token_saver_mode']` is enabled:
        - Preserves strong models on QA / review nodes (`type == 'review'` or QA branch tags).
        - Routes lightweight nodes (`trigger`, `lead`, `build`, planning/simple agents) to a lighter Flash model alias.
        Returns `(effective_model_id, routed_by_token_saver)`.
        """
        orig_mid = str(node.get("model_id") or "").strip()
        tid = str(node.get("tool_id") or "").strip()
        if not bool(wf.get("token_saver_mode", False)):
            return orig_mid, False
        if not tid or tid.startswith("api:"):
            return orig_mid, False
        ntype = str(node.get("type") or "agent").strip().lower()
        btag = str(node.get("branch_tag") or "").strip().upper()
        title_l = str(node.get("title") or "").strip().lower()
        # NEVER downgrade QA / review nodes
        if ntype == "review" or "QA" in btag or "REVIEW" in btag:
            return orig_mid, False
        if ntype in ("image", "tool", "gate", "output"):
            return orig_mid, False
        is_lightweight = (
            ntype in ("trigger", "lead", "build")
            or str(node.get("acp_mode") or "").strip().lower() == "plan"
            or any(k in btag for k in ("LEAD", "BUILD", "PUBLISH", "RELEASE", "OPS", "DOC", "SIMPLE", "PLAN"))
            or any(k in title_l for k in ("planner", "phân tích", "lập kế hoạch", "build", "đóng gói", "publish"))
        )
        if not is_lightweight:
            return orig_mid, False
        if re.search(r"(?:^|[-_/:])(?:flash|mini|haiku)(?:$|[-_/:])", orig_mid.lower()):
            return orig_mid, False
        flash_alias = TOKEN_SAVER_FLASH_MODEL_BY_TOOL.get(tid, "")
        if not flash_alias:
            return orig_mid, False
        return flash_alias, True

    def _serialize_node(self, n: dict[str, Any], tool_map: dict[str, dict[str, Any]]) -> dict[str, Any]:
        tid = str(n.get("tool_id") or "")
        mid = str(n.get("model_id") or "")
        wf_cur = self._active_wf()
        eff_mid, ts_routed = self._resolve_effective_model(n, wf_cur)
        tinfo = tool_map.get(tid, {})
        model_name = mid
        for m in tinfo.get("models") or []:
            if m.get("id") == mid:
                model_name = m.get("name") or mid
                break
        lang = self._get_lang()
        ntype = n.get("type", "agent")
        loc_map = _localized_node_type_map(lang)
        meta = loc_map.get(ntype, loc_map["agent"])
        raw_title = str(n.get("title") or "").strip()
        ser_title = meta["title"] if (not raw_title or raw_title in _ALL_DEFAULT_NODE_TITLES.get(ntype, set())) else raw_title
        raw_status = str(n.get("status") or "idle")
        raw_status_txt = str(n.get("status_text") or "").strip()
        ser_status_txt = (
            meta["description"]
            if (raw_status == "idle" and (not raw_status_txt or raw_status_txt in _ALL_DEFAULT_NODE_DESCS.get(ntype, set())))
            else raw_status_txt
        )
        if ntype == "timer":
            tgt_ts = _safe_timer_ts(n.get("timer_target_ts"))
            if raw_status == "waiting_timer":
                spec_info = _parse_timer_spec(str(n.get("system_prompt") or ""), now_ts=time.time())
                rem_s = max(0.0, tgt_ts - time.time()) if tgt_ts > 0.0 else float(spec_info.get("delay_sec") or 0.0)
                ser_status_txt = _acp_t(
                    lang,
                    "timer_status_waiting",
                    hooks=self._hooks,
                    spec=spec_info["label"],
                    remaining=_format_timer_remaining(rem_s),
                )
            elif raw_status == "stopped":
                if not bool(n.get("enabled", True)):
                    ser_status_txt = _acp_t(lang, "timer_status_disabled", hooks=self._hooks)
                else:
                    ser_status_txt = _acp_t(lang, "timer_status_stopped", hooks=self._hooks)
            elif raw_status == "done":
                spec_info = _parse_timer_spec(str(n.get("system_prompt") or ""), now_ts=time.time())
                ser_status_txt = _acp_t(lang, "timer_status_fired", spec=spec_info["label"], hooks=self._hooks)
        live_ctx = int(n.get("tokens_used") or 0)
        compacted_toks = int(n.get("tokens_compacted") or 0)
        cum_total = max(int(n.get("tokens_total") or 0), live_ctx + compacted_toks)
        nid = str(n.get("id") or "")
        return {
            "id": nid,
            "type": ntype,
            "icon": meta["icon"],
            "title": ser_title,
            "x": n.get("x", 100.0),
            "y": n.get("y", 100.0),
            **({"root_x": n["root_x"]} if "root_x" in n else {}),
            **({"root_y": n["root_y"]} if "root_y" in n else {}),
            **({"root_gx": n["root_gx"]} if "root_gx" in n else {}),
            **({"root_gy": n["root_gy"]} if "root_gy" in n else {}),
            **({"team_root_x": n["team_root_x"]} if "team_root_x" in n else {}),
            **({"team_root_y": n["team_root_y"]} if "team_root_y" in n else {}),
            **({"custom_root_pos": bool(n["custom_root_pos"])} if "custom_root_pos" in n else {}),
            "cwd": str(n.get("cwd") or ""),
            "effective_cwd": str(n.get("cwd") or wf_cur.get("cwd") or self._default_cwd),
            "branch_tag": str(n.get("branch_tag") or ""),
            "group_id": str(n.get("group_id") or "").strip()[:48] or None,
            "tool_match": list(n.get("tool_match") or []),
            "tool_id": tid,
            "tool_name": tinfo.get("name") or tid,
            "tool_short_name": tinfo.get("short_name") or tid,
            "tool_kind": tinfo.get("kind") or ("root_brain" if ntype == "trigger" else "cli"),
            "model_id": mid,
            "model_name": model_name,
            "effective_model_id": eff_mid,
            "token_saver_routed": ts_routed,
            "connector_id": n.get("connector_id", ""),
            "system_prompt": n.get("system_prompt", ""),
            "acp_mode": n.get("acp_mode", "default"),
            "gate_mode": normalize_gate_mode(n.get("gate_mode")),
            "enabled": bool(n.get("enabled", True)),
            "auto_restart": bool(n.get("auto_restart", False)),
            "timer_armed": bool(n.get("timer_armed", False)),
            "timer_target_ts": _safe_timer_ts(n.get("timer_target_ts")),
            "auto_fallback": bool(wf_cur.get("auto_fallback", True)) if n.get("auto_fallback") is None else bool(n.get("auto_fallback")),
            "auto_fallback_override": n.get("auto_fallback") is not None,
            "cooldown_sec": int(n.get("cooldown_sec") or n.get("fallback_cooldown_sec") or 0),
            "fallback_cooldown_sec": int(n.get("cooldown_sec") or n.get("fallback_cooldown_sec") or 0),
            "fallback_chain": copy.deepcopy(n.get("fallback_chain") or []),
            "max_tool_steps": int(n.get("max_tool_steps") if n.get("max_tool_steps") is not None else DEFAULT_MAX_TOOL_STEPS),
            "preflight_checks": copy.deepcopy(n.get("preflight_checks") or []),
            "script_command": str(n.get("script_command") or ""),
            "script_timeout_sec": int(n.get("script_timeout_sec") or DEFAULT_SCRIPT_TIMEOUT_SEC),
            "mcp_servers": list(n.get("mcp_servers") or []),
            "auto_escalate": bool(wf_cur.get("auto_escalate", False)) if n.get("auto_escalate") is None else bool(n.get("auto_escalate")),
            "auto_escalate_override": n.get("auto_escalate") is not None,
            "escalation_chain": copy.deepcopy(n.get("escalation_chain") or []),
            "rolling_context": str(n.get("rolling_context") or ""),
            "last_model_label": str(n.get("last_model_label") or ""),
            "last_fallback_used": bool(n.get("last_fallback_used", False)),
            "fallback_history": copy.deepcopy((n.get("fallback_history") or [])[-20:]),
            "timer_remaining_sec": (
                max(0.0, round(_safe_timer_ts(n.get("timer_target_ts")) - time.time(), 1))
                if _safe_timer_ts(n.get("timer_target_ts")) > 0.0
                else 0.0
            ),
            "inputs": meta["inputs"],
            "outputs": meta["outputs"],
            "status": raw_status,
            "status_text": ser_status_txt,
            "is_active": bool(
                (nid in self._active_nodes and self._status in ("running", "awaiting_permission", "awaiting_gate"))
                or raw_status in ("running", "waiting_permission", "waiting_gate", "waiting_timer")
            ),
            "tokens_used": live_ctx,
            "live_context_tokens": live_ctx,
            "tokens_compacted": compacted_toks,
            "tokens_total": cum_total,
            "context_size": int(n.get("context_size") or 0),
            "last_preview": n.get("last_preview", ""),
            "learned_rules": list(n.get("learned_rules") or []),
            "message_count": len(n.get("messages") or []),
            "media_count": sum(len(m.get("media") or []) for m in (n.get("messages") or [])),
            "updated_ts": n.get("updated_ts", 0.0),
        }

    @classmethod
    def _is_review_node_passed(cls, node: dict[str, Any] | None) -> bool:
        """Return True ONLY when a review node completed AND its latest review report passed the approval gate."""
        if not isinstance(node, dict):
            return False
        if node.get("type") != "review":
            return node.get("status") == "done"
        if node.get("status") != "done":
            return False
        lo = str(node.get("last_output") or "").strip()
        if not lo:
            for m in reversed(node.get("messages") or []):
                if isinstance(m, dict) and m.get("role") == "assistant" and str(m.get("text") or "").strip():
                    lo = str(m["text"]).strip()
                    break
        if not lo:
            return False
        return cls._is_review_approved(lo)

    def _compute_resume_frontier_locked(self, wf: dict[str, Any]) -> tuple[bool, list[str], list[str]]:
        """Identify exact interrupted or next-unrun frontier node IDs without ever skipping an unpassed QA node."""
        if self._status in ("running", "awaiting_gate", "awaiting_permission"):
            return False, [], []
        nodes = [
            n
            for n in (wf.get("nodes") or [])
            if isinstance(n, dict) and n.get("id") and n.get("enabled", True)
        ]
        nodes_by_id = {str(n["id"]): n for n in nodes}
        raw_edges = wf.get("edges") if isinstance(wf.get("edges"), list) else []
        edges = [
            e
            for e in raw_edges
            if isinstance(e, dict)
            and e.get("from_node") in nodes_by_id
            and e.get("to_node") in nodes_by_id
        ]
        fwd_edges = [e for e in edges if e.get("from_port") != "reject"]

        non_trig = [n for n in nodes if n.get("type") != "trigger"]
        # Review nodes MUST have passed the QA gate (`_is_review_node_passed`) to count as `done_ids`!
        done_ids = {
            n["id"]
            for n in non_trig
            if n.get("status") == "done" and (n.get("type") != "review" or self._is_review_node_passed(n))
        }
        has_any_checkpoint = bool(done_ids) or bool(wf.get("last_task_brief")) or any(
            bool(n.get("last_output")) for n in non_trig
        )
        if not has_any_checkpoint:
            return False, [], []

        # Collect all unpassed review nodes (done with NEEDS_FIX / loop-limit, or stopped/error/idle)
        # and mark every forward-downstream node (e.g., Build / Publish) as blocked until QA passes.
        unpassed_done_reviews = [
            n
            for n in non_trig
            if n.get("type") == "review" and n.get("status") == "done" and not self._is_review_node_passed(n)
        ]
        all_unpassed_review_ids = {
            n["id"]
            for n in non_trig
            if n.get("type") == "review" and not self._is_review_node_passed(n)
        }
        fwd_map: dict[str, list[str]] = collections.defaultdict(list)
        for fe in fwd_edges:
            fwd_map[fe["from_node"]].append(fe["to_node"])
        blocked_by_unpassed_qa: set[str] = set()
        bq = collections.deque(all_unpassed_review_ids)
        while bq:
            cur_b = bq.popleft()
            for nxt_b in fwd_map.get(cur_b) or []:
                if nxt_b not in blocked_by_unpassed_qa:
                    blocked_by_unpassed_qa.add(nxt_b)
                    bq.append(nxt_b)

        # Priority 1: explicitly stopped or errored nodes (excluding passive tool nodes & nodes blocked behind unpassed QA)
        interrupted = [
            n["id"]
            for n in non_trig
            if n.get("type") != "tool"
            and n.get("status") in ("stopped", "error")
            and n["id"] not in blocked_by_unpassed_qa
        ]
        if interrupted:
            titles = [str(nodes_by_id[nid].get("title") or nid) for nid in interrupted if nid in nodes_by_id]
            return True, interrupted, titles

        # Priority 2 (Safety Gate): unpassed review node (`NEEDS_FIX` / loop limit) MUST be resolved before Build/Publish!
        if unpassed_done_reviews:
            start_ids: list[str] = []
            for rn in unpassed_done_reviews:
                rej_tgts = [
                    e.get("to_node")
                    for e in edges
                    if e.get("from_node") == rn["id"] and e.get("from_port") == "reject" and e.get("to_node")
                ]
                lo = str(rn.get("last_output") or "")
                targeted = _parse_reject_targets(lo, set(rej_tgts)) if rej_tgts else []
                chosen = targeted or rej_tgts or [rn["id"]]
                for cid_u in chosen:
                    if cid_u in nodes_by_id and cid_u not in start_ids:
                        start_ids.append(cid_u)
            if start_ids:
                titles = [str(nodes_by_id[nid].get("title") or nid) for nid in start_ids if nid in nodes_by_id]
                return True, start_ids, titles

        # Priority 3: idle nodes whose immediate forward parent(s) are done (excluding unpassed QA & downstream)
        ready_idle: list[str] = []
        for n in non_trig:
            if n.get("status") != "idle" or n["id"] in blocked_by_unpassed_qa:
                continue
            in_srcs = [e.get("from_node") for e in fwd_edges if e.get("to_node") == n["id"]]
            if any(src in done_ids for src in in_srcs):
                ready_idle.append(n["id"])
        if ready_idle:
            titles = [str(nodes_by_id[nid].get("title") or nid) for nid in ready_idle if nid in nodes_by_id]
            return True, ready_idle, titles

        return False, [], []

    def snapshot(self, workflow_id: str = "") -> dict[str, Any]:
        self.maybe_reload_workflows()
        tools = self.discover_tools()
        tool_map = {t["id"]: t for t in tools}
        connectors_masked = self.list_connectors_masked()
        live_cursors_out = self.get_live_cursors()
        with self._lock:
            wf = self._active_wf(workflow_id)
            running_wf_ids: set[str] = set()
            for _rw_k, _r_rec in self._active_runs.items():
                if _rw_k in self._workflows and str(_r_rec.get("status") or "") in ("running", "awaiting_permission", "awaiting_gate", "waiting_timer"):
                    running_wf_ids.add(_rw_k)
            if self._status in ("running", "awaiting_permission", "awaiting_gate") or self._active_nodes:
                if self._running_workflow_id and self._running_workflow_id in self._workflows:
                    running_wf_ids.add(self._running_workflow_id)
                for _rw_id, _rw_obj in self._workflows.items():
                    if any(isinstance(_rn, dict) and _rn.get("status") in ("running", "waiting_permission", "waiting_gate", "waiting_timer") for _rn in (_rw_obj.get("nodes") or [])):
                        running_wf_ids.add(_rw_id)
                if not running_wf_ids and self._active_workflow_id:
                    running_wf_ids.add(self._active_workflow_id)
            wf_is_running = wf["id"] in running_wf_ids
            wf_nodes = [n for n in (wf.get("nodes") or []) if isinstance(n, dict)]
            wf_edges = [e for e in (wf.get("edges") or []) if isinstance(e, dict)] if isinstance(wf.get("edges"), list) else []
            wf_node_ids = {n["id"] for n in wf_nodes if n.get("id")}
            wf_edge_ids = {e["id"] for e in wf_edges if e.get("id")}
            wf_active_nodes = [nid for nid in self._active_nodes if nid in wf_node_ids]
            wf_active_edges = [eid for eid in self._active_edges if eid in wf_edge_ids]
            wf_pending_perms = [dict(p) for p in self._pending_perms.values() if not p.get("node_id") or p.get("node_id") in wf_node_ids]
            wf_pending_gates = [dict(g) for g in self._pending_gates.values() if not g.get("node_id") or g.get("node_id") in wf_node_ids]
            if wf_pending_perms:
                wf_status = "awaiting_permission"
            elif wf_pending_gates:
                wf_status = "awaiting_gate"
            elif wf_is_running or wf_active_nodes:
                wf_status = "running"
            else:
                wf_status = "idle"
            can_resume, resume_ids, resume_titles = self._compute_resume_frontier_locked(wf)
            group_progress_map = self._compute_group_progress_locked(wf)
            nodes_out = []
            for n in wf_nodes:
                ser_n = self._serialize_node(n, tool_map)
                gp = group_progress_map.get(str(n.get("id") or ""))
                if gp is not None:
                    ser_n["group_progress"] = gp
                nodes_out.append(ser_n)
            edges_out = [
                {
                    **dict(e),
                    "is_active": bool(e.get("id") in wf_active_edges and wf_status in ("running", "awaiting_permission", "awaiting_gate")),
                }
                for e in wf_edges
            ]
            live_context_tokens = sum(int(n.get("tokens_used") or 0) for n in wf_nodes)
            total_tokens = sum(
                max(int(n.get("tokens_total") or 0), int(n.get("tokens_used") or 0) + int(n.get("tokens_compacted") or 0))
                for n in wf_nodes
            )
            eff_max_loops = self._resolve_effective_max_loops(wf)
            active_runs_out: list[dict[str, Any]] = []
            if self._active_runs_by_id:
                for _ar_rec in self._active_runs_by_id.values():
                    active_runs_out.append({
                        "run_id": str(_ar_rec.get("run_id") or "active"),
                        "workflow_id": str(_ar_rec.get("workflow_id") or ""),
                        "status": str(_ar_rec.get("status") or "running"),
                        "timer_sleeping": bool(_ar_rec.get("timer_sleeping", False)),
                        "timer_node_id": str(_ar_rec.get("timer_node_id") or ""),
                        "active_nodes": list(_ar_rec.get("active_nodes") or ()),
                        "current_loop": int(_ar_rec.get("current_loop") or 0),
                    })
            elif self._active_runs:
                for _ar_wid, _ar_rec in self._active_runs.items():
                    active_runs_out.append({
                        "run_id": str(_ar_rec.get("run_id") or "active"),
                        "workflow_id": _ar_wid,
                        "status": str(_ar_rec.get("status") or "running"),
                        "timer_sleeping": bool(_ar_rec.get("timer_sleeping", False)),
                        "timer_node_id": str(_ar_rec.get("timer_node_id") or ""),
                        "active_nodes": list(_ar_rec.get("active_nodes") or ()),
                        "current_loop": int(_ar_rec.get("current_loop") or 0),
                    })
            elif self._status in ("running", "awaiting_permission", "awaiting_gate") or self._active_nodes:
                active_runs_out.append({
                    "run_id": self._run_id or "active",
                    "workflow_id": self._running_workflow_id or wf["id"],
                    "status": self._status,
                    "timer_sleeping": False,
                    "active_nodes": list(self._active_nodes),
                    "current_loop": self._current_loop,
                })
            wf_current_loop = max(
                (int(r.get("current_loop") or 0) for r in active_runs_out if str(r.get("workflow_id") or "") == wf["id"]),
                default=(self._current_loop if (wf_is_running and not self._active_runs_by_id and not self._active_runs) else 0),
            )
            wf_scope, wf_mids = self._normalize_wf_team_scope_locked(wf)
            wf_grants_raw = wf.get("team_branch_grants") if isinstance(wf.get("team_branch_grants"), dict) else {}
            wf_grants_clean = {
                str(k): [str(x) for x in v if str(x).strip()]
                for k, v in wf_grants_raw.items()
                if isinstance(v, list)
            }
            workflows_list = []
            for w in self._workflows.values():
                w_scope, w_mids = self._normalize_wf_team_scope_locked(w)
                workflows_list.append(
                    {
                        "id": w["id"],
                        "name": w["name"],
                        "node_count": len(w.get("nodes") or []),
                        "edge_count": len(w.get("edges") or []),
                        "is_active": w["id"] == wf["id"],
                        "is_running": w["id"] in running_wf_ids,
                        "team_scope": w_scope,
                        "team_member_ids": list(w_mids),
                        "updated_ts": w.get("updated_ts", 0.0),
                    }
                )
            return {
                "ok": True,
                "seq": self._seq,
                "full_seq": self._full_seq,
                "live_cursors": live_cursors_out,
                "engine_version": CORE_ENGINE_VERSION,
                "status": wf_status,
                "global_status": self._status,
                "running_workflow_ids": sorted(running_wf_ids),
                "active_workflow_id": wf["id"],
                "workspace_team_scope": wf_scope,
                "workspace_team_member_ids": list(wf_mids),
                "workspace_branch_grants": wf_grants_clean,
                "workflows": workflows_list,
                "workflow": {
                    "id": wf["id"],
                    "name": wf["name"],
                    "team_scope": wf_scope,
                    "team_member_ids": list(wf_mids),
                    "team_branch_grants": wf_grants_clean,
                    "cwd": wf.get("cwd", self._default_cwd),
                    "git_checkpoint": bool(wf.get("git_checkpoint", False)),
                    "max_loops": int(wf.get("max_loops", 3)),
                    "effective_max_loops": eff_max_loops,
                    "token_saver_mode": bool(wf.get("token_saver_mode", False)),
                    "auto_approve": bool(wf.get("auto_approve", False)),
                    "pure_orchestrator": bool(wf.get("pure_orchestrator", False)),
                    "auto_fallback": bool(wf.get("auto_fallback", True)),
                    "cooldown_sec": int(wf.get("cooldown_sec") or wf.get("fallback_cooldown_sec") or DEFAULT_COOLDOWN_SEC),
                    "fallback_cooldown_sec": int(wf.get("cooldown_sec") or wf.get("fallback_cooldown_sec") or DEFAULT_COOLDOWN_SEC),
                    "fallback_chain": copy.deepcopy(wf.get("fallback_chain") or []),
                    "internal_protocol": normalize_internal_protocol(wf.get("internal_protocol"), DEFAULT_INTERNAL_PROTOCOL),
                    "idle_reap_sec": normalize_idle_reap_sec(wf.get("idle_reap_sec"), DEFAULT_IDLE_REAP_SEC),
                    "auto_escalate": bool(wf.get("auto_escalate", False)),
                    "escalation_chain": copy.deepcopy(wf.get("escalation_chain") or []),
                    "preflight_checks": copy.deepcopy(wf.get("preflight_checks") or []),
                    "current_loop": wf_current_loop,
                    "live_context_tokens": live_context_tokens,
                    "total_tokens": total_tokens,
                    "active_nodes": wf_active_nodes,
                    "active_edges": wf_active_edges,
                    "group_progress": group_progress_map,
                    "nodes": nodes_out,
                    "edges": edges_out,
                },
                "group_progress": group_progress_map,
                "run_id": self._run_id,
                "task_text": self._task_text,
                "active_runs": active_runs_out,
                "active_run_count": len(active_runs_out),
                "queued_commands": [],
                "queued_count": 0,
                "cwd": wf.get("cwd", self._default_cwd),
                "project_name": os.path.basename(wf.get("cwd", self._default_cwd)) or wf.get("cwd", self._default_cwd),
                "recent_projects": [dict(p) for p in self._recent_projects[:15] if p.get("path") and os.path.isdir(p["path"])],
                "max_loops": int(wf.get("max_loops", 3)),
                "effective_max_loops": eff_max_loops,
                "token_saver_mode": bool(wf.get("token_saver_mode", False)),
                "auto_approve": bool(wf.get("auto_approve", False)),
                "pure_orchestrator": bool(wf.get("pure_orchestrator", False)),
                "current_loop": wf_current_loop,
                "live_context_tokens": live_context_tokens,
                "total_tokens": total_tokens,
                "direct_tool_id": self._direct_tool_id,
                "direct_model_id": self._direct_model_id,
                "active_direct_session_id": self._active_direct_session_id,
                "direct_sessions": self.list_direct_sessions_summary(),
                "checkpoint": dict(self._checkpoint) if self._checkpoint else {},
                "can_rollback": bool(self._checkpoint and self._checkpoint.get("supported")),
                "can_undo_graph": bool(self._graph_undo_stack.get(wf["id"])),
                "can_resume": can_resume,
                "resume_node_ids": resume_ids,
                "resume_nodes": resume_titles,
                "node_types": _localized_node_type_catalog(self._get_lang()),
                "tools": tools,
                "connectors": connectors_masked,
                "fallback": self.get_fallback_config(),
                "fallback_config": self.get_fallback_config(),
                "llm_runners": self.list_llm_runners_masked(include_presets=True),
                "mcp_servers": self.list_mcp_servers(mask_secrets=True),
                "idle_reap_sec": normalize_idle_reap_sec(wf.get("idle_reap_sec"), DEFAULT_IDLE_REAP_SEC),
                "internal_protocol": normalize_internal_protocol(wf.get("internal_protocol"), DEFAULT_INTERNAL_PROTOCOL),
                "auto_escalate": bool(wf.get("auto_escalate", False)),
                "pending_permissions": wf_pending_perms,
                "pending_gates": wf_pending_gates,
                "master_timeline": [dict(x) for x in self._master_timeline[-50:]],
                "workflows_reloaded_ts": self._workflows_reloaded_ts,
                "last_summary": self._last_summary,
                "last_error": self._last_error,
            }

    def list_workflows(self, reload: bool = False) -> dict[str, Any]:
        """Return compact summary of all Agent Studio workflows (auto-reloading `acp_workflows.json` if modified)."""
        reload_res = self.maybe_reload_workflows(force=bool(reload))
        with self._lock:
            active_wf = self._active_wf()
            running_wf_ids: set[str] = set()
            for _rw_k, _r_rec in self._active_runs.items():
                if _rw_k in self._workflows and str(_r_rec.get("status") or "") in ("running", "awaiting_permission", "awaiting_gate", "waiting_timer"):
                    running_wf_ids.add(_rw_k)
            if self._status in ("running", "awaiting_permission", "awaiting_gate") or self._active_nodes:
                if self._running_workflow_id and self._running_workflow_id in self._workflows:
                    running_wf_ids.add(self._running_workflow_id)
                for _rw_id, _rw_obj in self._workflows.items():
                    if any(
                        isinstance(_rn, dict) and _rn.get("status") in ("running", "waiting_permission", "waiting_gate", "waiting_timer")
                        for _rn in (_rw_obj.get("nodes") or [])
                    ):
                        running_wf_ids.add(_rw_id)
            items: list[dict[str, Any]] = []
            for w in self._workflows.values():
                w_scope, w_mids = self._normalize_wf_team_scope_locked(w)
                items.append(
                    {
                        "id": w["id"],
                        "name": w.get("name") or w["id"],
                        "cwd": w.get("cwd", self._default_cwd),
                        "node_count": len(w.get("nodes") or []),
                        "edge_count": len(w.get("edges") or []),
                        "is_active": w["id"] == active_wf["id"],
                        "is_running": w["id"] in running_wf_ids,
                        "auto_approve": bool(w.get("auto_approve", False)),
                        "max_loops": int(w.get("max_loops", 3)),
                        "team_scope": w_scope,
                        "team_member_ids": list(w_mids),
                        "updated_ts": w.get("updated_ts", 0.0),
                    }
                )
            return {
                "ok": True,
                "seq": self._seq,
                "active_workflow_id": active_wf["id"],
                "running_workflow_ids": sorted(running_wf_ids),
                "count": len(items),
                "workflows": items,
                "reloaded": bool(reload_res.get("reloaded", False)),
                "workflows_reloaded_ts": self._workflows_reloaded_ts,
            }

    def get_compact_status(self, workflow_id: str = "") -> dict[str, Any]:
        """Return a concise status overview of Agent Studio for MCP `dani_acp_status`."""
        self.maybe_reload_workflows()
        with self._lock:
            wf = self._active_wf(workflow_id)
            running_wf_ids: set[str] = set()
            for _rw_k, _r_rec in self._active_runs.items():
                if _rw_k in self._workflows and str(_r_rec.get("status") or "") in ("running", "awaiting_permission", "awaiting_gate", "waiting_timer"):
                    running_wf_ids.add(_rw_k)
            if self._status in ("running", "awaiting_permission", "awaiting_gate") or self._active_nodes:
                if self._running_workflow_id and self._running_workflow_id in self._workflows:
                    running_wf_ids.add(self._running_workflow_id)
                for _rw_id, _rw_obj in self._workflows.items():
                    if any(
                        isinstance(_rn, dict) and _rn.get("status") in ("running", "waiting_permission", "waiting_gate", "waiting_timer")
                        for _rn in (_rw_obj.get("nodes") or [])
                    ):
                        running_wf_ids.add(_rw_id)
                if not running_wf_ids and self._active_workflow_id:
                    running_wf_ids.add(self._active_workflow_id)

            wf_nodes = [n for n in (wf.get("nodes") or []) if isinstance(n, dict)]
            wf_node_ids = {str(n.get("id") or "") for n in wf_nodes if n.get("id")}
            active_nodes = [nid for nid in self._active_nodes if nid in wf_node_ids]
            error_nodes = [
                {
                    "id": str(n.get("id") or ""),
                    "title": str(n.get("title") or n.get("id") or ""),
                    "status": str(n.get("status") or ""),
                    "status_text": str(n.get("status_text") or "")[:240],
                }
                for n in wf_nodes
                if str(n.get("status") or "") == "error"
            ]
            pending_gates = [
                dict(g) for g in self._pending_gates.values() if not g.get("node_id") or g.get("node_id") in wf_node_ids
            ]
            pending_perms = [
                dict(p) for p in self._pending_perms.values() if not p.get("node_id") or p.get("node_id") in wf_node_ids
            ]
            wf_status = self._status
            if pending_perms:
                wf_status = "awaiting_permission"
            elif pending_gates:
                wf_status = "awaiting_gate"
            elif wf["id"] in running_wf_ids or active_nodes:
                wf_status = "running"
            elif self._running_workflow_id and self._running_workflow_id != wf["id"]:
                wf_status = "idle"

            active_runs_out: list[dict[str, Any]] = []
            if self._active_runs_by_id:
                for _ar_rec in self._active_runs_by_id.values():
                    active_runs_out.append(
                        {
                            "run_id": str(_ar_rec.get("run_id") or "active"),
                            "workflow_id": str(_ar_rec.get("workflow_id") or ""),
                            "status": str(_ar_rec.get("status") or "running"),
                            "timer_sleeping": bool(_ar_rec.get("timer_sleeping", False)),
                            "timer_node_id": str(_ar_rec.get("timer_node_id") or ""),
                            "active_nodes": list(_ar_rec.get("active_nodes") or ()),
                            "current_loop": int(_ar_rec.get("current_loop") or 0),
                            "task_text": str(_ar_rec.get("task_text") or ""),
                        }
                    )
            elif self._status in ("running", "awaiting_permission", "awaiting_gate") or self._active_nodes:
                active_runs_out.append(
                    {
                        "run_id": self._run_id or "active",
                        "workflow_id": self._running_workflow_id or wf["id"],
                        "status": self._status,
                        "active_nodes": list(self._active_nodes),
                        "current_loop": self._current_loop,
                        "task_text": self._task_text,
                    }
                )
            wf_current_loop_compact = max(
                (int(r.get("current_loop") or 0) for r in active_runs_out if str(r.get("workflow_id") or "") == wf["id"]),
                default=(self._current_loop if (wf["id"] in running_wf_ids and not self._active_runs_by_id) else 0),
            )

            wf_summaries = [
                {
                    "id": w["id"],
                    "name": w.get("name") or w["id"],
                    "node_count": len(w.get("nodes") or []),
                    "edge_count": len(w.get("edges") or []),
                    "is_active": w["id"] == wf["id"],
                    "is_running": w["id"] in running_wf_ids,
                }
                for w in self._workflows.values()
            ]
            return {
                "ok": True,
                "seq": self._seq,
                "status": wf_status,
                "global_status": self._status,
                "active_workflow_id": wf["id"],
                "active_workflow_name": wf.get("name") or wf["id"],
                "running_workflow_ids": sorted(running_wf_ids),
                "active_runs": active_runs_out,
                "active_run_count": len(active_runs_out),
                "cwd": wf.get("cwd", self._default_cwd),
                "run_id": self._run_id,
                "task_text": self._task_text,
                "current_loop": wf_current_loop_compact,
                "max_loops": int(wf.get("max_loops", 3)),
                "auto_approve": bool(wf.get("auto_approve", False)),
                "active_nodes": active_nodes,
                "error_nodes": error_nodes,
                "pending_gates": pending_gates,
                "pending_permissions": pending_perms,
                "workflows_count": len(wf_summaries),
                "workflows": wf_summaries,
                "workflows_reloaded_ts": self._workflows_reloaded_ts,
                "last_summary": self._last_summary,
                "last_error": self._last_error,
            }

    def save_workflow(self, workflow: dict[str, Any], select: bool = False) -> dict[str, Any]:
        """Create or update a full ACP workflow definition and persist to `acp_workflows.json`."""
        if not isinstance(workflow, dict):
            return {"ok": False, "error": "invalid_workflow_payload"}
        nodes_raw = workflow.get("nodes")
        if not isinstance(nodes_raw, list):
            return {"ok": False, "error": "workflow_nodes_required"}
        wid = str(workflow.get("id") or "").strip()
        if not wid:
            wid = "wf_" + uuid.uuid4().hex[:8]
        wf_copy = copy.deepcopy(workflow)
        wf_copy["id"] = wid
        wf_copy["name"] = str(wf_copy.get("name") or wid).strip()[:120] or wid
        wf_copy.setdefault("cwd", self._default_cwd)
        wf_copy.setdefault("git_checkpoint", False)
        try:
            wf_copy["max_loops"] = max(1, int(wf_copy.get("max_loops") or 3))
        except Exception:
            wf_copy["max_loops"] = 3
        if not isinstance(wf_copy.get("edges"), list):
            wf_copy["edges"] = []
        wf_copy["updated_ts"] = round(time.time(), 3)

        with self._lock:
            is_target_running = (
                self._status in ("running", "awaiting_permission", "awaiting_gate")
                and (self._running_workflow_id == wid)
            )
            if is_target_running:
                return {"ok": False, "error": self._t("wf_running_stop_first"), "workflow_id": wid}
            try:
                max_msg_id = self._normalize_loaded_workflow(wf_copy, self._msg_seq - 1)
                # Validate normalized graph structure BEFORE mutating RAM or persisting to disk
                self._compute_resume_frontier_locked(wf_copy)
            except Exception as exc:
                return {"ok": False, "error": f"invalid_workflow_payload: {exc}", "workflow_id": wid}
            if max_msg_id >= self._msg_seq:
                self._msg_seq = max_msg_id + 1
            self._workflows[wid] = wf_copy
            if select or self._active_workflow_id not in self._workflows:
                self._active_workflow_id = wid
            self._seed_recent_projects()
            self._save_workflows()

        self._bump()
        return {
            "ok": True,
            "workflow_id": wid,
            "selected": bool(select),
            "active_workflow_id": self._active_workflow_id,
            "state": self.snapshot(wid),
        }

    def get_node_detail(self, node_id: str, workflow_id: str = "") -> dict[str, Any]:
        self.maybe_reload_workflows()
        nid = str(node_id or "").strip()
        req_wid = str(workflow_id or "").strip()
        lang = self._get_lang()
        tools = self.discover_tools()
        tool_map = {t["id"]: t for t in tools}
        with self._lock:
            if nid in ("master", "timeline"):
                return {
                    "ok": True,
                    "seq": self._seq,
                    "node_id": "timeline",
                    "type": "timeline",
                    "title": _acp_t(lang, "timeline_title", hooks=self._hooks),
                    "status": self._status,
                    "messages": [dict(x) for x in self._master_timeline],
                    "pending_permissions": [dict(p) for p in self._pending_perms.values()],
                    "pending_gates": [dict(g) for g in self._pending_gates.values()],
                }
            if nid == "direct":
                tinfo = tool_map.get(self._direct_tool_id, {})
                return {
                    "ok": True,
                    "seq": self._seq,
                    "node_id": "direct",
                    "type": "direct",
                    "title": f"{tinfo.get('name') or self._direct_tool_id} · {_acp_t(lang, 'direct_chat_suffix', hooks=self._hooks)}",
                    "tool_id": self._direct_tool_id,
                    "model_id": self._direct_model_id,
                    "tokens_used": 0,
                    "context_size": 0,
                    "messages": [dict(m) for m in self._direct_messages[-120:]],
                    "pending_permissions": [dict(p) for p in self._pending_perms.values() if p.get("node_id") == "direct"],
                    "pending_gates": [],
                }
            if req_wid and req_wid not in self._workflows:
                return {"ok": False, "error": f"workflow_not_found:{req_wid}"}
            wf = self._active_wf(req_wid)
            node = self._find_node(nid, wf)
            if not node:
                return {"ok": False, "error": _acp_t(lang, "node_not_found", node_id=node_id, hooks=self._hooks)}
            ser = self._serialize_node(node, tool_map)
            ser["ok"] = True
            ser["seq"] = self._seq
            ser["workflow_id"] = wf["id"]
            ser["node_id"] = node["id"]
            ser["messages"] = [dict(m) for m in (node.get("messages") or [])[-120:]]
            ser["pending_permissions"] = [dict(p) for p in self._pending_perms.values() if p.get("node_id") == node["id"]]
            ser["pending_gates"] = [dict(g) for g in self._pending_gates.values() if g.get("node_id") == node["id"]]
            return ser

    def _next_msg_id(self) -> int:
        with self._lock:
            mid = self._msg_seq
            self._msg_seq += 1
            return mid

    def _append_timeline(
        self,
        kind: str,
        title: str,
        text: str,
        meta: dict[str, Any] | None = None,
        media: list[dict[str, str]] | None = None,
    ) -> None:
        entry = {
            "id": self._next_msg_id(),
            "role": "user" if kind == "user_task" else ("handoff" if kind == "handoff" else "system"),
            "kind": kind,
            "title": title,
            "text": text,
            "media": list(media or []),
            "ts": round(time.time(), 3),
            "meta": dict(meta or {}),
        }
        with self._lock:
            self._master_timeline.append(entry)
            if len(self._master_timeline) > 150:
                del self._master_timeline[:30]
        self._bump()

    def _append_node_msg(
        self,
        node_id: str,
        msg_role: str,
        text: str,
        streaming: bool = False,
        media: list[dict[str, str]] | None = None,
        meta: dict[str, Any] | None = None,
        wf: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        entry = {
            "id": self._next_msg_id(),
            "role": msg_role,
            "text": text,
            "streaming": streaming,
            "media": list(media or []),
            "ts": round(time.time(), 3),
            "meta": dict(meta or {}),
        }
        with self._lock:
            if node_id == "direct":
                if not self._active_direct_session_id:
                    self._ensure_direct_session(self._direct_tool_id, create_new=False)
                self._direct_messages.append(entry)
                # Auto-title new CLI session from first user message
                for s in self._direct_sessions.get(self._direct_tool_id, []):
                    if s["id"] == self._active_direct_session_id:
                        s["updated_ts"] = entry["ts"]
                        if msg_role == "user" and s["title"].startswith("Phiên mới") and text.strip():
                            s["title"] = _short_preview(text, 44)
                        break
                if len(self._direct_messages) > 150:
                    del self._direct_messages[:30]
            else:
                node = self._find_node(node_id, wf)
                if node is not None:
                    node.setdefault("messages", []).append(entry)
                    if len(node["messages"]) > 150:
                        del node["messages"][:30]
                    if text.strip():
                        node["last_preview"] = _short_preview(text)
                    node["updated_ts"] = entry["ts"]
            if not streaming:
                self._save_workflows()
            qa_cb = self._on_qa_media
            qa_btag = str((self._find_node(node_id, wf) or {}).get("branch_tag") or "") if node_id != "direct" else ""
        self._bump()
        if qa_cb and node_id != "direct" and entry.get("media"):
            imgs = [m for m in entry["media"] if isinstance(m, dict) and str(m.get("kind") or "image").lower() == "image"]
            if imgs:
                try:
                    qa_cb(node_id, qa_btag, imgs)
                except Exception:
                    pass
        return entry

    def _append_stream_chunk(
        self,
        node_id: str,
        msg_id: int,
        chunk: str,
        wf: dict[str, Any] | None = None,
    ) -> None:
        if not chunk:
            return
        with self._lock:
            node = None if node_id == "direct" else self._find_node(node_id, wf)
            target = self._direct_messages if node_id == "direct" else (node or {}).get("messages", [])
            for m in reversed(target):
                if m["id"] == msg_id:
                    m["text"] += chunk
                    m["ts"] = round(time.time(), 3)
                    if node is not None:
                        node["last_preview"] = _short_preview(m["text"])
                        node["updated_ts"] = m["ts"]
                    break
        self._bump()

    def _attach_msg_media(
        self,
        node_id: str,
        msg_id: int,
        media: list[dict[str, str]],
        wf: dict[str, Any] | None = None,
    ) -> None:
        if not media:
            return
        with self._lock:
            node = None if node_id == "direct" else self._find_node(node_id, wf)
            target = self._direct_messages if node_id == "direct" else (node or {}).get("messages", [])
            for m in reversed(target):
                if m["id"] == msg_id:
                    existing = list(m.get("media") or [])
                    seen = {x.get("filename") for x in existing}
                    for item in media:
                        if item.get("filename") not in seen:
                            existing.append(item)
                            seen.add(item.get("filename"))
                    m["media"] = existing
                    break
            self._save_workflows()
            qa_cb = self._on_qa_media
            qa_btag = str((node or {}).get("branch_tag") or "") if node_id != "direct" else ""
        self._bump()
        if qa_cb and node_id != "direct" and media:
            imgs = [m for m in media if isinstance(m, dict) and str(m.get("kind") or "image").lower() == "image"]
            if imgs:
                try:
                    qa_cb(node_id, qa_btag, imgs)
                except Exception:
                    pass

    def _harvest_generated_images(
        self,
        reply_text: str,
        since_ts: float,
        cwd: str,
        wf: dict[str, Any] | None = None,
    ) -> list[dict[str, str]]:
        """Collect images generated by agy acp (`image-generator`) or Antigravity IDE and copy into acp_media."""
        found_paths: list[str] = []
        seen_norm: set[str] = set()
        media_root_norm = os.path.normcase(os.path.abspath(self._media_dir))

        def _add_candidate(p: str) -> None:
            sp = str(p or "").strip().strip("`\"'()[]<>.,;")
            if not sp:
                return
            if not os.path.isfile(sp):
                return
            ext = os.path.splitext(sp)[1].lower()
            if ext not in (".png", ".jpg", ".jpeg", ".webp"):
                return
            ab = os.path.abspath(sp)
            if os.path.normcase(os.path.dirname(ab)) == media_root_norm:
                try:
                    if os.path.getmtime(ab) < (since_ts - 2.0):
                        return
                except OSError:
                    return
            nk = os.path.normcase(ab)
            if nk in seen_norm:
                return
            # Avoid picking unrelated old files unless explicitly named in reply
            seen_norm.add(nk)
            found_paths.append(ab)

        # 1. Explicit paths mentioned in agent reply (Windows & POSIX style)
        for m in re.finditer(r'(?:(?:[A-Za-z]:[\\/]|/)[^\s`"\'<>|]+?\.(?:png|jpg|jpeg|webp))', reply_text or "", re.IGNORECASE):
            _add_candidate(m.group(0))

        # 2. Recently modified image files in cwd (including assets subfolders depth <= 3) & Antigravity IDE/CLI brain dirs
        search_roots: list[str] = []
        if cwd and os.path.isdir(cwd):
            search_roots.append(cwd)
            skip_dirs = {".git", "node_modules", "__pycache__", ".venv", "venv", "build", "dist", ".gradle"}
            try:
                for dirpath, dirnames, _ in os.walk(cwd):
                    rel = os.path.relpath(dirpath, cwd)
                    depth = 0 if rel == "." else rel.count(os.sep) + 1
                    dirnames[:] = [d for d in dirnames if d not in skip_dirs and not d.startswith(".")]
                    if depth >= 3:
                        dirnames[:] = []
                    if dirpath != cwd:
                        search_roots.append(dirpath)
                    if len(search_roots) >= 40:
                        break
            except Exception:
                pass

        for brain_rel in ("~/.gemini/antigravity-cli/brain", "~/.gemini/antigravity/brain"):
            brain_root = os.path.expanduser(brain_rel)
            if os.path.isdir(brain_root):
                try:
                    subdirs = sorted(
                        [os.path.join(brain_root, d) for d in os.listdir(brain_root) if os.path.isdir(os.path.join(brain_root, d))],
                        key=lambda x: os.path.getmtime(x),
                        reverse=True,
                    )[:8]
                    search_roots.extend(subdirs)
                except Exception:
                    pass

        for root in search_roots:
            try:
                with os.scandir(root) as it:
                    for e in it:
                        if not e.is_file():
                            continue
                        ext = os.path.splitext(e.name)[1].lower()
                        if ext not in (".png", ".jpg", ".jpeg", ".webp"):
                            continue
                        try:
                            if e.stat().st_mtime >= (since_ts - 2.0):
                                _add_candidate(e.path)
                        except OSError:
                            pass
            except Exception:
                pass

        media_out: list[dict[str, str]] = []
        os.makedirs(self._media_dir, exist_ok=True)
        for src in found_paths[:12]:
            try:
                ext = os.path.splitext(src)[1].lower() or ".png"
                fname = f"gen_{uuid.uuid4().hex[:10]}{ext}"
                dst = os.path.join(self._media_dir, fname)
                shutil.copy2(src, dst)
                media_out.append(
                    {
                        "kind": "image",
                        "filename": fname,
                        "url": f"/api/acp/media/{fname}",
                        "local_path": dst,
                    }
                )
            except Exception:
                pass
        return media_out

    def _finish_stream_msg(self, node_id: str, msg_id: int, wf: dict[str, Any] | None = None) -> str:
        final_txt = ""
        with self._lock:
            target = self._direct_messages if node_id == "direct" else (self._find_node(node_id, wf) or {}).get("messages", [])
            for m in reversed(target):
                if m["id"] == msg_id:
                    m["streaming"] = False
                    final_txt = m["text"]
                    break
            self._save_workflows()
        self._bump()
        return final_txt

    def _replace_node_msg(
        self,
        node_id: str,
        msg_id: int,
        new_text: str,
        finish_streaming: bool = True,
        wf: dict[str, Any] | None = None,
    ) -> bool:
        replaced = False
        clean_txt = str(new_text or "")
        with self._lock:
            node = None if node_id == "direct" else self._find_node(node_id, wf)
            target = self._direct_messages if node_id == "direct" else (node or {}).get("messages", [])
            for m in reversed(target):
                if m["id"] == msg_id:
                    m["text"] = clean_txt
                    m["ts"] = round(time.time(), 3)
                    if finish_streaming:
                        m["streaming"] = False
                    if node is not None:
                        if clean_txt.strip():
                            node["last_preview"] = _short_preview(clean_txt)
                        node["updated_ts"] = m["ts"]
                    replaced = True
                    break
            if replaced and finish_streaming:
                self._save_workflows()
        if replaced:
            self._bump()
        return replaced

    def _set_node_status(
        self,
        node_id: str,
        status: str,
        status_text: str = "",
        wf: dict[str, Any] | None = None,
    ) -> None:
        with self._lock:
            node = self._find_node(node_id, wf)
            if not node:
                return
            node["status"] = status
            if status_text:
                node["status_text"] = status_text
            node["updated_ts"] = round(time.time(), 3)
            if status in ("running", "done"):
                _st_rid = str(ACP_REQ_RUN_ID.get("") or "").strip()
                _st_rec = self._active_runs_by_id.get(_st_rid) if _st_rid else None
                if isinstance(_st_rec, dict) and node_id:
                    _st_rec.setdefault("visited_nodes", set()).add(str(node_id))
        self._bump()

    def _request_user_permission(self, node_id: str, params: dict[str, Any]) -> dict[str, Any]:
        perm_id = "perm_" + uuid.uuid4().hex[:10]
        tc = params.get("toolCall") if isinstance(params.get("toolCall"), dict) else {}
        title = str(tc.get("title") or tc.get("kind") or "Yêu cầu xác nhận thao tác").strip()
        raw_input = tc.get("rawInput")
        cmd_preview = ""
        if isinstance(raw_input, dict):
            cmd_preview = str(
                raw_input.get("command")
                or raw_input.get("CommandLine")
                or raw_input.get("path")
                or raw_input.get("file_path")
                or json.dumps(raw_input, ensure_ascii=False)[:240]
            )
        elif raw_input:
            cmd_preview = str(raw_input)[:240]
        options = params.get("options") if isinstance(params.get("options"), list) else []
        allow_opt = ""
        reject_opt = ""
        clean_opts: list[dict[str, str]] = []
        for o in options:
            if not isinstance(o, dict):
                continue
            oid = str(o.get("optionId") or "")
            kind = str(o.get("kind") or "")
            name = str(o.get("name") or oid)
            clean_opts.append({"optionId": oid, "kind": kind, "name": name})
            if not allow_opt and kind in ("allow_once", "allow_always"):
                allow_opt = oid
            if not reject_opt and kind in ("reject_once", "reject_always"):
                reject_opt = oid

        node = self._find_node(node_id)
        node_title = node["title"] if node else "Trò chuyện 1-1"

        # Optional policy decision via isolated instance `on_permission_check` hook
        hook_perm = self._hooks.resolve_first(
            "on_permission_check",
            {
                "node_id": node_id,
                "title": title,
                "command_preview": cmd_preview,
                "workflow_id": str(self._active_wf().get("id") or ""),
            },
        )
        if hook_perm is True:
            auto_opt = allow_opt or (clean_opts[0]["optionId"] if clean_opts else "")
            if auto_opt:
                return {"outcome": {"outcome": "selected", "optionId": auto_opt}}
        elif hook_perm is False:
            if reject_opt:
                return {"outcome": {"outcome": "selected", "optionId": reject_opt}}
            return {"outcome": {"outcome": "cancelled"}}

        # Fast-path Auto-Approve when enabled on the active Workflow!
        if self._active_wf().get("auto_approve"):
            auto_opt = allow_opt or (clean_opts[0]["optionId"] if clean_opts else "")
            if auto_opt:
                self._append_timeline("system", f"Auto duyệt · {node_title}", _short_preview(title or cmd_preview, 180))
                return {"outcome": {"outcome": "selected", "optionId": auto_opt}}

        perm_card = {
            "perm_id": perm_id,
            "node_id": node_id,
            "branch_role": node_id,
            "branch_title": node_title,
            "title": title,
            "command_preview": cmd_preview,
            "options": clean_opts,
            "created_ts": round(time.time(), 3),
        }
        evt = threading.Event()
        box: dict[str, Any] = {}
        with self._lock:
            self._pending_perms[perm_id] = perm_card
            self._perm_events[perm_id] = (evt, box)
            if node:
                node["status"] = "waiting_permission"
                node["status_text"] = f"Chờ duyệt: {_short_preview(title, 38)}"
            if self._status == "running":
                self._status = "awaiting_permission"
        self._bump()
        self._speak(f"Node {node_title} đang xin phép: {title}. Bạn bấm cho phép hoặc từ chối nhé.", True)

        cancel_evt = self._current_cancel_evt()
        deadline = time.monotonic() + 900.0
        while not evt.is_set() and not cancel_evt.is_set() and time.monotonic() < deadline:
            evt.wait(timeout=0.4)

        with self._lock:
            self._pending_perms.pop(perm_id, None)
            self._perm_events.pop(perm_id, None)
            if self._status == "awaiting_permission" and not self._pending_perms:
                self._status = "running"
            if node and node["status"] == "waiting_permission":
                node["status"] = "running"
                node["status_text"] = "Đang tiếp tục xử lý..."
        self._bump()

        if cancel_evt.is_set() or not box:
            return {"outcome": {"outcome": "cancelled"}}
        chosen = str(box.get("option_id") or "").strip()
        if chosen:
            return {"outcome": {"outcome": "selected", "optionId": chosen}}
        if box.get("allow"):
            if allow_opt:
                return {"outcome": {"outcome": "selected", "optionId": allow_opt}}
            return {"outcome": {"outcome": "selected", "optionId": clean_opts[0]["optionId"]}} if clean_opts else {"outcome": {"outcome": "cancelled"}}
        if reject_opt:
            return {"outcome": {"outcome": "selected", "optionId": reject_opt}}
        return {"outcome": {"outcome": "cancelled"}}

    def resolve_permission(self, perm_id: str, allow: bool, option_id: str = "") -> dict[str, Any]:
        pid = str(perm_id or "").strip()
        with self._lock:
            waiter = self._perm_events.get(pid)
        if not waiter:
            return {"ok": False, "error": self._t("perm_expired")}
        evt, box = waiter
        box["allow"] = bool(allow)
        box["option_id"] = str(option_id or "").strip()
        evt.set()
        return {"ok": True, "perm_id": pid, "allow": bool(allow)}

    def _wait_human_gate(
        self,
        node: dict[str, Any],
        summary: str,
        *,
        wf: dict[str, Any] | None = None,
        media: list[dict[str, Any]] | None = None,
        run_id: str = "",
    ) -> tuple[bool, str]:
        target_wf = wf if isinstance(wf, dict) else self._active_wf()
        eff_rid = str(run_id or ACP_REQ_RUN_ID.get() or "").strip()
        gate_mode = normalize_gate_mode(node.get("gate_mode"))
        should_auto_approve = (
            gate_mode == "auto"
            or (gate_mode == "inherit" and bool(target_wf.get("auto_approve")))
        )
        if should_auto_approve:
            self._append_timeline("system", f"Auto duyệt chốt · {node['title']}", _short_preview(summary, 220))
            return True, "Auto duyệt"
        gid = "gate_" + uuid.uuid4().hex[:8]
        evt = threading.Event()
        box: dict[str, Any] = {}
        card = {
            "gate_id": gid,
            "node_id": node["id"],
            "node_title": node["title"],
            "gate_mode": gate_mode,
            "summary": _short_preview(summary, 900),
            "created_ts": round(time.time(), 3),
        }
        with self._lock:
            self._pending_gates[gid] = card
            self._gate_events[gid] = (evt, box)
            node["status"] = "waiting_gate"
            node["status_text"] = "Đang chờ bạn xác nhận tiếp tục"
            if self._status == "running":
                self._status = "awaiting_gate"
        self._bump()
        self._emit_supervisor_event(
            "on_gate",
            target_wf,
            {
                "run_id": eff_rid,
                "node_id": str(node.get("id") or ""),
                "node": node,
                "gate_id": gid,
                "gate_mode": gate_mode,
                "summary": summary,
                "media": list(media or []),
            },
            run_id=eff_rid,
        )
        if not evt.is_set():
            self._speak(f"Luồng tạm dừng tại {node['title']}. Bạn bấm tiếp tục hoặc dừng nhé.", True)

        cancel_evt = self._current_cancel_evt(str(target_wf.get("id") or ""))
        while not evt.is_set() and not cancel_evt.is_set():
            evt.wait(timeout=0.4)

        with self._lock:
            self._pending_gates.pop(gid, None)
            self._gate_events.pop(gid, None)
            if self._status == "awaiting_gate" and not self._pending_gates:
                self._status = "running"
        self._bump()
        if cancel_evt.is_set() or not box.get("approved"):
            return False, str(box.get("note") or "").strip()
        return True, str(box.get("note") or "").strip()

    def resolve_gate(self, gate_id: str = "", approved: bool = True, note: str = "") -> dict[str, Any]:
        gid = str(gate_id or "").strip()
        with self._lock:
            if not gid and self._gate_events:
                gid = next(iter(self._gate_events.keys()))
            waiter = self._gate_events.get(gid)
        if not waiter:
            return {"ok": False, "error": self._t("no_pending_gate")}
        evt, box = waiter
        box["approved"] = bool(approved)
        box["note"] = str(note or "").strip()
        evt.set()
        return {"ok": True, "gate_id": gid, "approved": bool(approved)}

    def _save_graph_snapshot_locked(self, wf: dict[str, Any], label: str = "") -> None:
        wid = str(wf.get("id") or "")
        if not wid:
            return
        snap = {
            "ts": round(time.time(), 3),
            "label": str(label or "")[:120],
            "name": str(wf.get("name") or ""),
            "nodes": copy.deepcopy(wf.get("nodes") or []),
            "edges": copy.deepcopy(wf.get("edges") or []),
        }
        stack = self._graph_undo_stack.setdefault(wid, [])
        stack.append(snap)
        if len(stack) > 10:
            del stack[:-10]
        try:
            bak_dir = os.path.join(self._runtime_dir, "backups")
            os.makedirs(bak_dir, exist_ok=True)
            bak_path = os.path.join(bak_dir, f"acp_graph_{wid}_{time.strftime('%Y%m%d_%H%M%S')}.json")
            with open(bak_path, "w", encoding="utf-8") as bf:
                json.dump(snap, bf, ensure_ascii=False, indent=2)
        except Exception:
            pass

    def undo_last_graph_op(self, workflow_id: str = "") -> dict[str, Any]:
        with self._lock:
            wid = str(workflow_id or self._active_workflow_id).strip()
            wf = self._workflows.get(wid) or self._active_wf()
            wid = wf["id"]
            stack = self._graph_undo_stack.get(wid) or []
            if not stack:
                return {"ok": False, "error": self._t("no_graph_undo_snap")}
            snap = stack.pop()
            wf["nodes"] = copy.deepcopy(snap["nodes"])
            wf["edges"] = copy.deepcopy(snap["edges"])
            if snap.get("name"):
                wf["name"] = snap["name"]
            wf["updated_ts"] = round(time.time(), 3)
            self._save_workflows()
        self._append_timeline("build_graph", "Hoàn tác sơ đồ Node", f"Đã khôi phục sơ đồ {wf['name']} về mốc trước khi chỉnh sửa.")
        self._bump()
        return {"ok": True, "workflow_id": wid, "state": self.snapshot()}

    def _inspect_graph_health(self, wf: dict[str, Any], focus_ids: set[str] | None = None) -> dict[str, Any]:
        """Pure read-only objective inspector for post-build AI self-review (NEVER mutates graph)."""
        nodes = list(wf.get("nodes") or [])
        edges = list(wf.get("edges") or [])
        by_id = {n["id"]: n for n in nodes}
        focus = set(focus_ids or set())
        expanded = set(focus)
        for e in edges:
            if e["from_node"] in focus or e["to_node"] in focus:
                expanded.add(e["from_node"])
                expanded.add(e["to_node"])
        if not expanded:
            expanded = set(by_id.keys())

        warnings: list[str] = []
        # 1. Card coordinate overlap among focused/neighbor nodes vs all nodes
        for nid in sorted(focus):
            n1 = by_id.get(nid)
            if not n1:
                continue
            x1, y1 = float(n1.get("x", 0.0)), float(n1.get("y", 0.0))
            for n2 in nodes:
                if n2["id"] == nid:
                    continue
                x2, y2 = float(n2.get("x", 0.0)), float(n2.get("y", 0.0))
                if abs(x1 - x2) < 310.0 and abs(y1 - y2) < 235.0:
                    warnings.append(f"OVERLAP: `{nid}` ({x1},{y1}) is too close to `{n2['id']}` ({x2},{y2})")

        # 2. Backward forward-edges (right-to-left curves across cards)
        for e in edges:
            if e.get("from_port") == "reject":
                continue
            if e["from_node"] not in expanded and e["to_node"] not in expanded:
                continue
            s_n = by_id.get(e["from_node"])
            d_n = by_id.get(e["to_node"])
            if not s_n or not d_n or s_n.get("type") == "tool" or d_n.get("type") == "tool":
                continue
            sx, dx = float(s_n.get("x", 0.0)), float(d_n.get("x", 0.0))
            if sx >= dx:
                warnings.append(
                    f"BACKWARD_EDGE: `{s_n['id']}` (x={sx}) -> `{d_n['id']}` (x={dx}) flows backward or shares a column; space x left-to-right by >= 350px."
                )

        # 3. Rule & topology sanity on expanded nodes
        for nid in sorted(expanded):
            n = by_id.get(nid)
            if not n:
                continue
            nt = str(n.get("type") or "")
            sp = str(n.get("system_prompt") or "")
            if nt == "lead":
                if "ROUTE_CHILDREN" not in sp:
                    warnings.append(f"LEAD_RULE: `{nid}` is missing `ROUTE_CHILDREN` instruction in system_prompt.")
                mentioned_ids = set(
                    re.findall(r"`((?:node_|n_|lead_|agent_|dev_|qa_|build_|tool_|gate_|out_|wf_)[a-z0-9_]+)`", sp)
                )
                for mid_ref in sorted(mentioned_ids):
                    if mid_ref not in by_id:
                        warnings.append(f"MISSING_ID_IN_PROMPT: `{nid}` references non-existent node ID `{mid_ref}`.")
            elif nt == "review":
                has_rej = any(e["from_node"] == nid and e.get("from_port") == "reject" for e in edges)
                if not has_rej:
                    warnings.append(f"REVIEW_LOOP: `{nid}` is missing a `reject` edge looping back to an upstream worker.")
                if "VERDICT:" not in sp and "Bảng Audit" not in sp and "Audit" not in sp:
                    warnings.append(f"REVIEW_RULE: `{nid}` is missing explicit `Audit` / `VERDICT:` rules in system_prompt.")
            if nt != "trigger":
                has_any = any(e["from_node"] == nid or e["to_node"] == nid for e in edges)
                if not has_any:
                    warnings.append(f"ISOLATED: `{nid}` ({n['title']}) has no incoming or outgoing edges.")

        nodes_view = [
            {
                "id": by_id[nid]["id"],
                "type": by_id[nid]["type"],
                "title": by_id[nid]["title"],
                "x": by_id[nid].get("x", 0),
                "y": by_id[nid].get("y", 0),
                "model_id": by_id[nid].get("model_id", ""),
                "cwd": by_id[nid].get("cwd", ""),
                "branch_tag": by_id[nid].get("branch_tag", ""),
                "rule": _short_preview(by_id[nid].get("system_prompt") or "", 260),
            }
            for nid in sorted(expanded)
            if nid in by_id
        ]
        edges_view = [
            {"from": e["from_node"], "from_port": e.get("from_port", "out"), "to": e["to_node"]}
            for e in edges
            if e["from_node"] in expanded and e["to_node"] in expanded
        ]
        return {"nodes": nodes_view, "edges": edges_view, "warnings": warnings[:20]}

    def _self_review_root_graph(
        self,
        root_node: dict[str, Any],
        user_text: str,
        wf: dict[str, Any],
        touched_ids: set[str],
        base_reply: str,
        op_items: list[str],
    ) -> tuple[dict[str, Any], str, list[str]]:
        """Give the user's configured Root Trigger model 1-2 open post-build turns to inspect the REAL applied graph and self-patch flaws."""
        tid = str(root_node.get("tool_id") or "agy_acp")
        mid = str(root_node.get("model_id") or ("gemini-3.8-flash-medium" if tid == "agy_acp" else ""))
        cur_reply = base_reply
        cur_items = list(op_items)

        cancel_evt = self._current_cancel_evt(wf["id"])
        for r_idx in range(1, 3):
            if cancel_evt.is_set():
                break
            health = self._inspect_graph_health(wf, touched_ids)
            self._set_node_status(root_node["id"], "running", f"Đang tự hậu kiểm sơ đồ (vòng {r_idx}/2)...")
            review_prompt = (
                f"=== POST-BUILD GRAPH SELF-REVIEW (ROUND {r_idx}/2) ===\n"
                f"Original user request: \"{user_text}\"\n"
                f"Actual applied nodes (real IDs, real x/y coordinates, rules):\n"
                f"{json.dumps(health['nodes'], ensure_ascii=False)}\n\n"
                f"Actual applied edges:\n{json.dumps(health['edges'], ensure_ascii=False)}\n\n"
                f"Objective structural warnings ({len(health['warnings'])}):\n"
                f"{json.dumps(health['warnings'], ensure_ascii=False)}\n\n"
                "Critically inspect the graph you just built:\n"
                "1) Do all IDs referenced inside `lead` nodes' `system_prompt` match 100% of real node IDs, and do they keep `ROUTE_CHILDREN`?\n"
                "2) Are `(x, y)` coordinates clean, aligned, non-overlapping, with forward edges flowing left-to-right (`from.x < to.x`) without S-curves?\n"
                "3) Are specialist roles, attached tools, and QA review rules (`Audit [PASS]/[FAIL]`, `VERDICT`, visual `.png` verification, zero colored emojis) complete and wired properly?\n"
                "Reply ONLY with ONE valid JSON object (write `reply` in the same language as the user's request):\n"
                "- If the graph is clean and complete: {\"verdict\": \"OK\", \"reply\": \"<concise final summary>\"}\n"
                "- If any flaw should be patched: {\"verdict\": \"PATCH\", \"reply\": \"<concise summary of self-fixes>\", \"workflow_op\": {\"mode\": \"patch\", \"add_nodes\": [...], \"update_nodes\": [{\"node_id\": \"...\", \"x\": ..., \"y\": ..., \"title\": \"...\", \"system_prompt\": \"...\"}], \"delete_nodes\": [], \"connect\": [...], \"disconnect\": [...]}}\n"
            )
            try:
                res = self._execute_tool_for_node(
                    root_node["id"],
                    tid,
                    mid,
                    review_prompt,
                    system_prompt=root_node.get("system_prompt") or "",
                    acp_mode="plan",
                    cwd=wf.get("cwd", self._default_cwd),
                    silent_stream=True,
                )
            except Exception:
                break
            raw = str(res.get("text") or "").strip()
            m = re.search(r"\{[\s\S]*\}", raw)
            if not m:
                break
            try:
                parsed = json.loads(m.group(0))
            except Exception:
                break
            if not isinstance(parsed, dict):
                break
            verdict = str(parsed.get("verdict") or "OK").strip().upper()
            p_reply = str(parsed.get("reply") or "").strip()
            if p_reply:
                cur_reply = p_reply
            patch_op = parsed.get("workflow_op") if isinstance(parsed.get("workflow_op"), dict) else {}
            has_ops = any(bool(patch_op.get(k)) for k in ("add_nodes", "update_nodes", "delete_nodes", "connect", "disconnect"))
            if verdict == "PATCH" and has_ops:
                patch_op["mode"] = "patch"
                wf, p_sum = self._apply_root_graph_op(wf, patch_op, save_snapshot=False, touched_out=touched_ids)
                p_items = [x.strip() for x in str(p_sum or "").splitlines() if x.strip()]
                if p_items:
                    cur_items.extend(f"[Self-Review r{r_idx}] {it}" for it in p_items)
                self._append_timeline("build_graph", f"Hey Dani tự hậu kiểm & vá sơ đồ (vòng {r_idx})", "\n".join(p_items) or cur_reply)
                continue
            self._append_timeline("build_graph", f"Hey Dani tự hậu kiểm sơ đồ: ĐẠT (vòng {r_idx})", cur_reply)
            break

        return wf, cur_reply, cur_items

    def _flush_qa_learned_rules(self, node: dict[str, Any], rules: list[str]) -> list[str]:
        """Persist buffered `QA_LEARN:` rules into `node['learned_rules']` + `node['system_prompt']` once the whole branch finishes."""
        if not isinstance(node, dict) or not rules:
            return []
        emoji_re = re.compile(r"[\U00010000-\U0010FFFF]")
        added: list[str] = []
        with self._lock:
            existing: list[str] = [str(x).strip() for x in (node.get("learned_rules") or []) if str(x).strip()]
            norm_existing = {re.sub(r"\W+", "", x.lower()) for x in existing}
            for raw_r in rules:
                clean_r = emoji_re.sub("", str(raw_r or "")).strip().strip("-•*` ").strip()
                clean_r = re.sub(r"\s+", " ", clean_r)[:180]
                if len(clean_r) < 12:
                    continue
                nk = re.sub(r"\W+", "", clean_r.lower())
                if not nk or nk in norm_existing or any(nk in ex or ex in nk for ex in norm_existing if len(ex) >= 16):
                    continue
                existing.append(clean_r)
                norm_existing.add(nk)
                added.append(clean_r)
            if not added:
                return []
            if len(existing) > 15:
                existing = existing[-15:]
            node["learned_rules"] = existing
            sp = str(node.get("system_prompt") or "")
            sp_base = re.sub(
                r"\s*<!--\s*QA_AUTO_LEARN_START\s*-->[\s\S]*?<!--\s*QA_AUTO_LEARN_END\s*-->\s*",
                "\n",
                sp,
            ).strip()
            block_lines = "\n".join(f"- {r}" for r in existing)
            learn_block = (
                "\n\n<!-- QA_AUTO_LEARN_START -->\n"
                "AUTO-LEARNED QA RULES FROM PRIOR FIXES (ALWAYS RE-CHECK):\n"
                f"{block_lines}\n"
                "<!-- QA_AUTO_LEARN_END -->"
            )
            node["system_prompt"] = (sp_base + learn_block).strip()
            self._save_workflows()
        self._append_timeline(
            "system",
            f"QA tự học +{len(added)} quy tắc · {node.get('title', node.get('id', ''))}",
            "\n".join(f"- {r}" for r in added),
        )
        self._bump()
        return added

    def _apply_qa_self_learning(self, node: dict[str, Any], rev_txt: str) -> list[str]:
        """Extract reusable `QA_LEARN:` rules from a review node's audit output and persist them into `node['learned_rules']` + `node['system_prompt']`."""
        rules = _extract_qa_learn_rules(rev_txt)
        if not rules:
            return []
        return self._flush_qa_learned_rules(node, rules)

    @staticmethod
    def _build_qa_review_prompt(
        *,
        task_brief: str,
        combined_in: str,
        delta_body: str,
        media_block: str,
        stat_txt: str,
        diff_txt: str,
        qa_shot_dir: str,
        rej_candidates_block: str,
        attached_tools_block: str,
        prev_rev_loops: int,
        max_loops: int,
        node_is_warm: bool,
        round1_checklist: str = "",
    ) -> tuple[str, bool]:
        """
        Build the QA review prompt implementing:
        - Round 1 (`prev_rev_loops == 0`): Full requirement coverage + complete Round-1 issue checklist expansion
          + Playwright `?qa_isolated=1&qa_theme=light|dark` isolation guidance.
        - Round 2+ with finite cap (`prev_rev_loops >= 1` and `max_loops > 0`): Inject `[STRICT_VERIFICATION_LOCK]`
          + Round-1 locked issue checklist so QA ONLY re-verifies Round-1 issues and newly introduced build/crash regressions,
          strictly forbidding new ideas or moving goalposts.
        - Unlimited mode (`max_loops == 0`): Preserves full Adversarial deep-dive verification unchanged.
        Returns `(prompt_text, is_delta_mode)`.
        """
        loop_cap_lbl = "∞" if max_loops == 0 else str(max_loops)
        round_num = prev_rev_loops + 1
        strict_lock_active = prev_rev_loops >= 1 and max_loops > 0
        qa_is_delta = bool(prev_rev_loops >= 1 and (node_is_warm or strict_lock_active))
        pw_iso_rule = (
            "     + KHI CHỤP PLAYWRIGHT LIGHT/DARK TRÊN DESKTOP UI: BẮT BUỘC mở URL có query `?qa_isolated=1&qa_theme=light` "
            "và `?qa_isolated=1&qa_theme=dark` để cô lập hoàn toàn giao diện kiểm thử, KHÔNG làm thay đổi cài đặt theme đã lưu của người dùng.\n"
        )

        if strict_lock_active:
            locked_items = str(round1_checklist or "").strip() or "(Đối chiếu đúng danh sách `[FAIL]` còn lại ở vòng trước)"
            strict_header = (
                f"[STRICT_VERIFICATION_LOCK · FAIL-ONLY] — TÁI KIỂM DUYỆT KHÓA PHẠM VI (VÒNG {round_num}/{loop_cap_lbl})\n"
                "LUẬT KHÓA PHẠM VI & FAIL-ONLY BẮT BUỘC:\n"
                "- CHỈ kiểm chứng lại ĐÚNG các lỗi còn lại trong danh sách Fail-Only dưới đây (các mục đã `[PASS]` ở vòng trước đã được tự động lược bỏ) + kiểm tra xem bản vá có gây hồi quy build/cú pháp/crash mới hay không.\n"
                "- TUYỆT ĐỐI CẤM nghĩ thêm ý tưởng mới, mở rộng phạm vi, bắt bẻ thẩm mỹ phụ hoặc dời cột mốc (no moving goalposts / no scope creep).\n"
                "- Nếu 100% mục trong danh sách Fail-Only dưới đây đã được sửa xong và KHÔNG có hồi quy build/crash mới -> BẮT BUỘC trả `VERDICT: APPROVED`.\n\n"
                "=== DANH SÁCH LỖI CÒN LẠI (FAIL-ONLY · ĐÃ LỌC BỎ CÁC MỤC [PASS]) ===\n"
                f"{locked_items}\n\n"
            )
            body_src = delta_body if (node_is_warm and delta_body) else combined_in
            prompt = (
                strict_header
                + f"QUY TẮC TỐI ƯU THỊ GIÁC VÒNG 2+ (FAIL-ONLY LATE-VISION): KHÔNG bắt buộc chụp/mở lại ảnh các màn hình UI đã `[PASS]` ở vòng trước! "
                f"CHỈ chụp và mở ảnh (lưu tại `{qa_shot_dir}`, gọi `read_file` ở bước cuối) nếu danh sách lỗi còn lại có hạng mục UI/trực quan; "
                "nếu chỉ còn lỗi logic/API/backend hoặc UI đã đạt từ vòng trước, hãy ghi `UI_ALREADY_PASSED_R1` và tập trung kiểm chứng test/code.\n"
                + pw_iso_rule
                + f"\n{body_src}\n\n"
                + media_block
                + (f"Git diff gọn:\n```diff\n{diff_txt}\n```\n\n" if diff_txt else "")
                + rej_candidates_block
                + "Kết thúc bằng:\n"
                "- Bảng Audit ngắn gọn theo đúng các mục Fail-Only còn lại (`- [PASS]` / `- [FAIL]`)\n"
                "- `QA_LEARN: <quy tắc tổng quát <=180 ký tự>` (nếu rút ra quy tắc tái sử dụng; hệ thống sẽ lưu sau khi cả nhánh hoàn tất)\n"
                "- Nếu vẫn còn lỗi trong danh sách khóa hoặc crash/build mới: `REJECT_TARGETS: <chỉ ID các Node thật sự lỗi, cách nhau dấu phẩy>`\n"
                "- Dòng cuối cùng: `VERDICT: APPROVED` hoặc `VERDICT: NEEDS_FIX`."
            )
            if not node_is_warm and attached_tools_block:
                prompt += attached_tools_block
            return prompt, qa_is_delta

        if node_is_warm and prev_rev_loops >= 1:
            # Unlimited (`max_loops == 0`) warm Adversarial deep-dive delta turn with Fail-Only compaction
            rem_block = (
                "=== DANH SÁCH LỖI CÒN LẠI (FAIL-ONLY · ĐÃ LỌC BỎ CÁC MỤC [PASS]) ===\n"
                + str(round1_checklist).strip()
                + "\n\n"
                if str(round1_checklist or "").strip()
                else ""
            )
            prompt = (
                f"=== TÁI KIỂM DUYỆT ADVERSARIAL DEEP-DIVE · FAIL-ONLY (VÒNG {round_num}/{loop_cap_lbl}) ===\n"
                "Chế độ vòng lặp không giới hạn (`∞`): tập trung kiểm chứng các lỗi còn lại và hồi quy từ thay đổi mới.\n"
                + rem_block
                + f"QUY TẮC TỐI ƯU THỊ GIÁC VÒNG 2+ (FAIL-ONLY LATE-VISION): KHÔNG bắt buộc chụp/mở lại ảnh UI đã `[PASS]` ở vòng trước; "
                f"CHỈ chụp & mở ảnh (lưu tại `{qa_shot_dir}`, gọi `read_file` ở bước cuối) nếu thay đổi mới hoặc lỗi còn lại chạm tới UI/trực quan.\n"
                + pw_iso_rule
                + f"\n{delta_body}\n\n"
                + media_block
                + (f"Git diff gọn:\n```diff\n{diff_txt}\n```\n\n" if diff_txt else "")
                + rej_candidates_block
                + "Kết thúc bằng:\n"
                "- Bảng Audit ngắn gọn (`- [PASS]` / `- [FAIL]`)\n"
                "- `QA_LEARN: <quy tắc tổng quát <=180 ký tự>` (nếu phát hiện lỗi tái diễn mới)\n"
                "- Nếu chưa đạt: `REJECT_TARGETS: <chỉ ID các Node thật sự lỗi, cách nhau dấu phẩy>`\n"
                "- Dòng cuối cùng: `VERDICT: APPROVED` hoặc `VERDICT: NEEDS_FIX`."
            )
            return prompt, True

        round1_scope_rule = (
            "QUY TẮC MỞ RỘNG & CHỐT DANH SÁCH VÒNG 1 (ROUND-1 COMPLETE CHECKLIST):\n"
            "- Ở Vòng 1 này, BẮT BUỘC rà soát 100% phạm vi yêu cầu ngay trong một lượt và liệt kê ĐẦY ĐỦ tất cả lỗi thật bằng `- [FAIL] ...` "
            "(tuyệt đối không giấu lỗi sang vòng sau; từ Vòng 2 trở đi hệ thống sẽ khóa phạm vi theo đúng danh sách Vòng 1 khi có giới hạn vòng).\n\n"
            if max_loops > 0
            else "CHẾ ĐỘ KHÔNG GIỚI HẠN (`∞` — ADVERSARIAL DEEP-DIVE): Kiểm thử nghiêm ngặt toàn diện ở mọi vòng cho tới khi sạch lỗi 100%.\n\n"
        )
        prompt = (
            f"Nhiệm vụ gốc: {task_brief}\n\n"
            f"{combined_in}\n\n"
            + media_block
            + (f"Git status:\n{stat_txt}\n\nGit diff:\n```diff\n{diff_txt}\n```\n\n" if diff_txt else "")
            + "=== YÊU CẦU KIỂM THỬ NGHIÊM NGẶT ZERO-MERCY (3 TẦNG — KHÔNG KHOAN NHƯỢNG) ===\n"
            + round1_scope_rule
            + "TƯ DUY BẮT BUỘC: Mặc định coi sản phẩm ĐANG CÓ LỖI; nhiệm vụ của bạn là TÌM LỖI ĐỂ ĐÁNH RỚT, TUYỆT ĐỐI KHÔNG tự bỏ qua lỗi nhỏ ('minor', 'tạm ổn', 'để sau').\n"
            "ĐỘC LẬP & TIẾT KIỆM TOKEN: Dùng `[SHARED LANE CACHE]` (Bản đồ mã 0-token + Hợp đồng Lead) và `FILES_CHANGED` để mở thẳng đúng tệp/dòng thật kiểm chứng; "
            "TUYỆT ĐỐI KHÔNG tin lời tự báo PASS của nhánh thực thi và tránh quét đệ quy thừa toàn bộ repo.\n\n"
            "1. KIỂM THỬ LOGIC, DỮ LIỆU & RUNTIME (LÀM TRƯỚC KHI MỞ ẢNH):\n"
            "   - Kiểm tra cú pháp, logic nghiệp vụ, đồng bộ phiên bản/kênh phát hành, các trường hợp biên, lỗi build, lỗi console JS và HTTP 4xx/5xx.\n"
            "   - Kiểm thử tương tác ngược (negative/edge cases): bấm thử TẤT CẢ tab, bộ lọc, nút chuyển Sáng/Tối, nút zoom, nhiều ngôn ngữ; kiểm tra 0 trùng nhãn, 0 rò rỉ dữ liệu riêng tư, 0 emoji màu.\n"
            "   - KHÔNG tự sửa mã nguồn sản phẩm (chỉ chạy lệnh kiểm thử, mở bản xem thử và chụp ảnh kiểm chứng).\n"
            "   - CHẠY ĐỒNG BỘ TRỌN VẸN TRONG 1 LƯỢT: Luôn chờ lệnh biên dịch / test / Playwright chạy xong hoàn toàn trước khi trả lời; TUYỆT ĐỐI KHÔNG kết thúc lượt sớm với câu 'đang chạy nền / chờ kết quả' khi chưa có Bảng Audit và `VERDICT:`.\n\n"
            "2. KIỂM THỬ TRỰC QUAN BẰNG ẢNH THỰC TẾ — QUY TẮC LATE-VISION (BẮT BUỘC — CỔNG HỆ THỐNG SẼ TỰ ĐỘNG TỪ CHỐI NẾU THIẾU ẢNH):\n"
            "   - Với mọi sản phẩm có giao diện / Web / Game 2D-3D / App / Biểu đồ / Video / Ảnh:\n"
            f"     + BẮT BUỘC chạy thử thực tế sản phẩm (Playwright/headless browser/render), chụp gọn **2 đến 4 ảnh trọng tâm** (.png/.jpg) đại diện cho các trạng thái/kích thước quan trọng nhất (Desktop + Mobile 390px/360px, Sáng + Tối — tránh chụp tràn lan 8-12 ảnh trùng lặp) và lưu vào `{qa_shot_dir}`.\n"
            + pw_iso_rule
            + "     + **QUY TẮC LATE-VISION (BẮT BUỘC)**: Hoàn tất TOÀN BỘ bước 1 (kiểm mã, build, test API) và bước chụp ảnh xong xuôi TRƯỚC; CHỈ gọi `read_file` MỞ VÀ XEM TRỰC TIẾP toàn bộ ảnh ở **BƯỚC CUỐI CÙNG** ngay trước khi viết Bảng Audit & `VERDICT:` (KHÔNG mở đọc ảnh sớm giữa phiên rồi chạy thêm hàng chục lệnh phía sau làm phình token ảnh!).\n"
            "     + Soi kỹ từng chi tiết trên ảnh: tràn ngang (`scrollWidth > clientWidth`), cắt cụt tab/nút, tiêu đề/badge rớt dòng xấu, trùng nhãn, sai kênh, chồng đè, thiếu tương phản, nội dung rườm rà/thuật ngữ nội bộ.\n"
            "     + Ghi rõ đường dẫn tuyệt đối từng tệp ảnh thực tế đã chụp & mô tả cụ thể những gì thực sự thấy trên từng ảnh.\n"
            "   - Chỉ bỏ qua bước chụp ảnh nếu tác vụ thuần backend/CLI hoàn toàn không chạm UI (BẮT BUỘC chạy test thật và ghi rõ dòng `UI_NOT_MODIFIED: <lý do>`).\n\n"
            "3. BẢNG AUDIT BẮT BUỘC TRƯỚC KẾT LUẬN:\n"
            "   - Liệt kê từng hạng mục kiểm tra theo định dạng `- [PASS] <hạng mục>: <bằng chứng>` hoặc `- [FAIL] <hạng mục>: <lỗi cụ thể>`.\n"
            "   - CHỈ CẦN CÓ >= 1 MỤC `[FAIL]` hoặc thiếu bằng chứng ảnh -> BẮT BUỘC kết thúc bằng `VERDICT: NEEDS_FIX`.\n\n"
            "4. TỰ HỌC & CẬP NHẬT QUY TẮC QA (LƯU SAU KHI NHÁNH HOÀN TẤT):\n"
            "   - Nếu bạn vừa bắt được lỗi có khả năng tái diễn cho các lần sau, hãy rút gọn thành 1-2 dòng `QA_LEARN: <1 quy tắc kiểm tra tổng quát, tái sử dụng, tối đa 180 ký tự, không chứa đường dẫn tạm hay số phiên bản cố định>` đặt ngay trước dòng `VERDICT:` để hệ thống gom lưu khi cả nhánh hoàn tất.\n\n"
            "5. CHỈ ĐỊNH ĐÚNG NODE LỖI (`REJECT_TARGETS`) KHI ĐÁNH RỚT:\n"
            + rej_candidates_block
            + "   - Nếu trả `VERDICT: NEEDS_FIX`, BẮT BUỘC thêm 1 dòng `REJECT_TARGETS: <chỉ ID của 1 hoặc các Node thật sự bị lỗi, cách nhau dấu phẩy>` ngay trước `VERDICT:` để hệ thống chỉ chạy lại đúng Node lỗi (không đánh thức các Node đã đạt).\n\n"
            "Kết thúc báo cáo bằng đúng 1 dòng cuối:\n"
            "- VERDICT: APPROVED (CHỈ khi 100% mục trong Bảng Audit đều [PASS] và đã mở xem đủ ảnh thực tế)\n"
            "- VERDICT: NEEDS_FIX kèm danh sách lỗi cụ thể để nhánh thực thi sửa ngay."
            + attached_tools_block
        )
        return prompt, False

    def _apply_root_graph_op(
        self,
        wf: dict[str, Any],
        op: dict[str, Any],
        save_snapshot: bool = True,
        touched_out: set[str] | None = None,
    ) -> tuple[dict[str, Any], str]:
        if not isinstance(op, dict):
            return wf, ""
        mode = str(op.get("mode") or "patch").strip().lower()
        created_summary: list[str] = []
        ref_to_id: dict[str, str] = {}

        with self._lock:
            if save_snapshot and mode != "new_workflow":
                self._save_graph_snapshot_locked(wf, f"pre-{mode}")
            if mode == "new_workflow":
                wf_name = str(op.get("workflow_name") or "").strip() or f"Workflow {len(self._workflows) + 1}"
                new_wf = self._create_default_starter_workflow(wf_name, blank=True)
                self._workflows[new_wf["id"]] = new_wf
                self._active_workflow_id = new_wf["id"]
                wf = new_wf
                created_summary.append(f"Tạo Workflow mới: {wf_name}")
            elif mode == "replace_nodes":
                root_n = next((n for n in wf["nodes"] if n["type"] == "trigger"), None)
                wf["nodes"] = [root_n] if root_n else []
                wf["edges"] = []
                if op.get("workflow_name"):
                    wf["name"] = str(op["workflow_name"]).strip()[:60]
                created_summary.append(f"Dựng lại sơ đồ cho {wf['name']}")

            root_n = next((n for n in wf["nodes"] if n["type"] == "trigger"), None)
            if root_n:
                ref_to_id["root"] = root_n["id"]
                ref_to_id["node_root"] = root_n["id"]
                ref_to_id[root_n["id"]] = root_n["id"]

            for existing in wf["nodes"]:
                ref_to_id[existing["id"]] = existing["id"]
                ref_to_id[existing["title"].strip().lower()] = existing["id"]

            # 1. Delete requested nodes (never delete root trigger)
            del_list = op.get("delete_nodes")
            if isinstance(del_list, list):
                for raw_d in del_list:
                    key = str(raw_d or "").strip()
                    tid = ref_to_id.get(key) or ref_to_id.get(key.lower())
                    if tid and root_n and tid != root_n["id"]:
                        wf["nodes"] = [n for n in wf["nodes"] if n["id"] != tid]
                        wf["edges"] = [e for e in wf["edges"] if e["from_node"] != tid and e["to_node"] != tid]
                        created_summary.append(f"Xóa Node {key}")

            # 2. Update existing nodes (rename / coords x,y / write or update rule system_prompt / tool / model)
            upd_list = op.get("update_nodes")
            if isinstance(upd_list, list):
                for u in upd_list:
                    if not isinstance(u, dict):
                        continue
                    key = str(u.get("node_id") or u.get("node_id_or_title") or u.get("ref") or "").strip()
                    target_id = ref_to_id.get(key) or ref_to_id.get(key.lower())
                    target = self._find_node(target_id, wf) if target_id else None
                    if not target:
                        # Fuzzy substring match by title
                        kl = key.lower()
                        for cand in wf["nodes"]:
                            if kl and kl in cand["title"].lower():
                                target = cand
                                break
                    if not target:
                        continue
                    if u.get("title"):
                        target["title"] = str(u["title"]).strip()[:60]
                    if "x" in u and u["x"] is not None:
                        ux = _safe_finite_coord(u["x"])
                        if ux is not None:
                            target["x"] = ux
                    if "y" in u and u["y"] is not None:
                        uy = _safe_finite_coord(u["y"])
                        if uy is not None:
                            target["y"] = uy
                    if "system_prompt" in u and u["system_prompt"] is not None:
                        target["system_prompt"] = str(u["system_prompt"]).strip()
                    if "cwd" in u and u["cwd"] is not None:
                        target["cwd"] = str(u["cwd"]).strip()
                    if "branch_tag" in u and u["branch_tag"] is not None:
                        target["branch_tag"] = str(u["branch_tag"]).strip()[:40]
                    if "group_id" in u:
                        raw_ug = str(u.get("group_id") or "").strip()
                        resolved_ug = ref_to_id.get(raw_ug) or ref_to_id.get(raw_ug.lower()) or raw_ug
                        ok_ug, norm_ug, _, _ = self._validate_group_assignment_locked(wf, str(target["id"]), resolved_ug)
                        if ok_ug:
                            target["group_id"] = norm_ug
                    if "enabled" in u and target.get("type") != "trigger":
                        target["enabled"] = bool(u["enabled"])
                    if "tool_match" in u and isinstance(u["tool_match"], list):
                        target["tool_match"] = [str(x).strip() for x in u["tool_match"] if str(x).strip()][:24]
                    if u.get("tool_id") and self._get_tool(str(u["tool_id"]).strip()):
                        target["tool_id"] = str(u["tool_id"]).strip()
                    if u.get("model_id"):
                        target["model_id"] = str(u["model_id"]).strip()
                    if u.get("acp_mode") in ("default", "plan", "accept-edits"):
                        target["acp_mode"] = str(u["acp_mode"]).strip()
                    if touched_out is not None:
                        touched_out.add(target["id"])
                    created_summary.append(f"Cập nhật rule/cấu hình cho {target['title']}")

            # 3. Add new specialized nodes with smart column-by-type + neighbor-lane zero-overlap placement!
            add_list = op.get("add_nodes")
            if isinstance(add_list, list):
                conn_preview = op.get("connect") if isinstance(op.get("connect"), list) else []

                # Build canonical X-column per node type from existing graph (prevents flying off behind Output!)
                type_xs: dict[str, list[float]] = collections.defaultdict(list)
                for ex_n in wf["nodes"]:
                    ex_t = str(ex_n.get("type") or "agent")
                    type_xs[ex_t].append(float(ex_n.get("x", 100.0)))

                def _canonical_x_for_type(nt: str) -> float:
                    xs = sorted(type_xs.get(nt) or [])
                    if not xs and nt in ("image", "api"):
                        xs = sorted(type_xs.get("agent") or [])
                    if xs:
                        buckets = collections.Counter(round(v / 10.0) * 10.0 for v in xs)
                        top_x, top_cnt = buckets.most_common(1)[0]
                        return float(top_x) if top_cnt >= 2 else float(xs[len(xs) // 2])
                    fallback_order = {
                        "lead": 850.0, "agent": 1260.0, "image": 1260.0, "api": 1260.0,
                        "review": 1670.0, "build": 2080.0, "tool": 2900.0, "gate": 3310.0, "output": 3690.0,
                    }
                    if len(wf["nodes"]) <= 2:
                        return max((float(n.get("x", 60.0)) for n in wf["nodes"]), default=60.0) + 340.0
                    return fallback_order.get(nt, 1260.0)

                def _find_free_slot(target_x: float, target_y: float) -> tuple[float, float]:
                    def _collides(cx: float, cy: float) -> bool:
                        for ex_n in wf["nodes"]:
                            ex_x = float(ex_n.get("x", 0.0))
                            ex_y = float(ex_n.get("y", 0.0))
                            if abs(ex_x - cx) < 330.0 and abs(ex_y - cy) < 275.0:
                                return True
                        return False

                    base_y = max(40.0, round(float(target_y), 1))
                    if not _collides(target_x, base_y):
                        return round(target_x, 1), base_y
                    step = 295.0
                    for k in range(1, 35):
                        for sign in (1, -1):
                            cand_y = round(base_y + sign * k * step, 1)
                            if cand_y >= 40.0 and not _collides(target_x, cand_y):
                                return round(target_x, 1), cand_y
                    return round(target_x, 1), round(max((float(n.get("y", 40.0)) for n in wf["nodes"]), default=40.0) + step, 1)

                for idx, spec in enumerate(add_list):
                    if not isinstance(spec, dict):
                        continue
                    ntype = str(spec.get("type") or "agent").strip().lower()
                    if ntype not in NODE_TYPE_MAP or ntype == "trigger":
                        ntype = "agent"
                    col = spec.get("col")
                    row = spec.get("row")
                    ref_k = str(spec.get("ref") or spec.get("node_id") or "").strip()
                    title_k = str(spec.get("title") or "").strip()
                    spec_x = _safe_finite_coord(spec.get("x")) if spec.get("x") is not None else None
                    spec_y = _safe_finite_coord(spec.get("y")) if spec.get("y") is not None else None

                    if spec_x is not None and spec_y is not None:
                        nx, ny = _find_free_slot(spec_x, spec_y)
                    elif mode in ("new_workflow", "replace_nodes"):
                        raw_x = spec_x if spec_x is not None else (60.0 + max(1, int(col) if col is not None else (idx % 4 + 1)) * 380.0)
                        raw_y = spec_y if spec_y is not None else (140.0 + (int(row) if row is not None else (idx // 4)) * 255.0)
                        nx, ny = _find_free_slot(raw_x, raw_y)
                    else:
                        target_x = spec_x if spec_x is not None else _canonical_x_for_type(ntype)
                        nbr_ys: list[float] = []
                        cand_keys = {k for k in (ref_k, ref_k.lower(), title_k, title_k.lower()) if k}
                        for c_item in conn_preview:
                            if not isinstance(c_item, dict):
                                continue
                            fk = str(c_item.get("from") or c_item.get("from_node") or "").strip()
                            tk = str(c_item.get("to") or c_item.get("to_node") or "").strip()
                            other_k = ""
                            if fk in cand_keys or fk.lower() in cand_keys:
                                other_k = tk
                            elif tk in cand_keys or tk.lower() in cand_keys:
                                other_k = fk
                            if other_k:
                                oid = ref_to_id.get(other_k) or ref_to_id.get(other_k.lower())
                                onode = self._find_node(oid, wf) if oid else None
                                if onode is not None:
                                    nbr_ys.append(float(onode.get("y", 140.0)))
                        if spec_y is not None:
                            target_y = spec_y
                        elif nbr_ys:
                            target_y = sum(nbr_ys) / len(nbr_ys)
                        elif row is not None:
                            target_y = 140.0 + int(row) * 255.0
                        else:
                            same_ys = [float(n.get("y", 140.0)) for n in wf["nodes"] if n.get("type") == ntype]
                            target_y = (max(same_ys) + 255.0) if same_ys else (140.0 + idx * 255.0)
                        nx, ny = _find_free_slot(target_x, target_y)

                    req_tool = str(spec.get("tool_id") or "").strip()
                    if req_tool and not self._get_tool(req_tool):
                        req_tool = ""
                    # Preserve clean custom `ref` as real `node_id` so prompts never mismatch generated IDs!
                    custom_nid = ""
                    if ref_k and re.fullmatch(r"[a-z][a-z0-9_]{2,35}", ref_k):
                        if not any(ex_n["id"] == ref_k for ex_n in wf["nodes"]):
                            custom_nid = ref_k
                    spec_gid_raw = str(spec.get("group_id") or "").strip()
                    spec_gid_resolved = ref_to_id.get(spec_gid_raw) or ref_to_id.get(spec_gid_raw.lower()) or spec_gid_raw
                    ok_sg, norm_sg, _, _ = self._validate_group_assignment_locked(wf, custom_nid, spec_gid_resolved)
                    node = self._make_node(
                        node_type=ntype,
                        title=title_k,
                        x=nx,
                        y=ny,
                        tool_id=req_tool,
                        model_id=str(spec.get("model_id") or "").strip(),
                        system_prompt=str(spec.get("system_prompt") or "").strip(),
                        acp_mode=str(spec.get("acp_mode") or "default").strip(),
                        node_id=custom_nid,
                        cwd=str(spec.get("cwd") or "").strip(),
                        branch_tag=str(spec.get("branch_tag") or "").strip()[:40],
                        group_id=norm_sg if ok_sg else None,
                        enabled=bool(spec.get("enabled", True)),
                        tool_match=spec.get("tool_match") if isinstance(spec.get("tool_match"), list) else None,
                    )
                    wf["nodes"].append(node)
                    type_xs[ntype].append(nx)
                    if touched_out is not None:
                        touched_out.add(node["id"])
                    if ref_k:
                        ref_to_id[ref_k] = node["id"]
                        ref_to_id[ref_k.lower()] = node["id"]
                    ref_to_id[node["id"]] = node["id"]
                    ref_to_id[node["title"].strip().lower()] = node["id"]
                    created_summary.append(f"Thêm Node {node['title']} ({ntype}, id={node['id']})")

            # 4. Disconnect requested edges
            disc_list = op.get("disconnect")
            if isinstance(disc_list, list):
                for d in disc_list:
                    if not isinstance(d, dict):
                        continue
                    fk = str(d.get("from") or d.get("from_node") or "").strip()
                    tk = str(d.get("to") or d.get("to_node") or "").strip()
                    fn = ref_to_id.get(fk) or ref_to_id.get(fk.lower()) or fk
                    tn = ref_to_id.get(tk) or ref_to_id.get(tk.lower()) or tk
                    wf["edges"] = [e for e in wf["edges"] if not (e["from_node"] == fn and e["to_node"] == tn)]

            # 5. Connect edges cleanly
            conn_list = op.get("connect")
            if isinstance(conn_list, list):
                for c in conn_list:
                    if not isinstance(c, dict):
                        continue
                    fk = str(c.get("from") or c.get("from_node") or "").strip()
                    tk = str(c.get("to") or c.get("to_node") or "").strip()
                    fp = str(c.get("from_port") or "out").strip()
                    fn = ref_to_id.get(fk) or ref_to_id.get(fk.lower())
                    tn = ref_to_id.get(tk) or ref_to_id.get(tk.lower())
                    if not fn or not tn or fn == tn:
                        continue
                    src_n = self._find_node(fn, wf)
                    dst_n = self._find_node(tn, wf)
                    if not src_n or not dst_n or dst_n["type"] == "trigger" or src_n["type"] in ("output", "tool"):
                        continue
                    valid_ports = [p["id"] for p in NODE_TYPE_MAP[src_n["type"]]["outputs"]]
                    if src_n["type"] == "review":
                        is_back = self._is_upstream_node_locked(wf, tn, fn)
                        if fp not in valid_ports:
                            fp = "reject" if is_back else "approved"
                        elif fp == "approved" and is_back:
                            fp = "reject"
                    elif fp not in valid_ports:
                        fp = valid_ports[0] if valid_ports else "out"
                    if not any(e["from_node"] == fn and e["from_port"] == fp and e["to_node"] == tn for e in wf["edges"]):
                        wf["edges"].append(
                            {"id": "e_" + uuid.uuid4().hex[:8], "from_node": fn, "from_port": fp, "to_node": tn, "to_port": "in"}
                        )

            # 6. Auto-wire every `image` node to an `output` node & every `review` node loopback (`reject` -> upstream)
            for n_item in list(wf["nodes"]):
                if n_item.get("type") == "image":
                    auto_e = self._ensure_image_output_wire_locked(wf, n_item)
                    if auto_e is not None:
                        created_summary.append(f"Tự nối {n_item['title']} -> Đầu ra xem ảnh")
                elif n_item.get("type") == "review":
                    rev_edges = self._ensure_review_reject_wire_locked(wf, n_item)
                    for re_item in rev_edges:
                        tgt_n = self._find_node(re_item["to_node"], wf)
                        tgt_lbl = tgt_n["title"] if tgt_n else re_item["to_node"]
                        port_lbl = "Chưa đạt (Lặp)" if re_item.get("from_port") == "reject" else "Đạt"
                        created_summary.append(f"Tự nối {n_item['title']} ({port_lbl}) -> {tgt_lbl}")

            wf["updated_ts"] = round(time.time(), 3)
            self._save_workflows()
        self._bump()
        return wf, "\n".join(created_summary)

    def _evaluate_root_node(
        self,
        root_node: dict[str, Any],
        user_text: str,
        wf: dict[str, Any],
        force_dispatch: bool = False,
    ) -> dict[str, Any]:
        """
        Returns dict: {"action": "chat" | "build_graph" | "dispatch" | "resume" | "undo_graph", "reply": str, "task_brief": str, "workflow_op": dict, "run_after": bool}
        """
        clean = user_text.strip()
        tid = str(root_node.get("tool_id") or "agy_acp")
        eff_root_mid, _ = self._resolve_effective_model(root_node, wf)
        mid = str(eff_root_mid or ("gemini-3.8-flash-medium" if tid == "agy_acp" else ""))

        if force_dispatch:
            return {"action": "dispatch", "reply": "", "task_brief": clean, "workflow_op": {}, "run_after": False}

        # Fast-path obvious casual greetings (0ms, 0 token cost!)
        if CASUAL_GREETING_RE.match(clean):
            reply = (
                f"Chào bạn, tôi là trung tâm điều phối của Workflow {wf['name']}. "
                "Bạn có thể nhờ tôi dựng thêm Node, lên rule cho từng nhánh, hoặc giao nhiệm vụ để tôi điều phối chạy nhé."
            )
            return {"action": "chat", "reply": reply, "task_brief": "", "workflow_op": {}, "run_after": False}

        nodes_brief = [
            {
                "id": n["id"],
                "type": n["type"],
                "title": n["title"],
                "x": n.get("x", 0),
                "y": n.get("y", 0),
                "branch_tag": n.get("branch_tag", ""),
                "cwd": n.get("cwd", ""),
                "enabled": bool(n.get("enabled", True)),
                "status": n.get("status", "idle"),
                "tool_id": n.get("tool_id", ""),
                "rule": _short_preview(n.get("system_prompt") or "", 140),
            }
            for n in wf["nodes"]
        ]
        edges_brief = [
            {"from": e["from_node"], "from_port": e.get("from_port", "out"), "to": e["to_node"]}
            for e in wf["edges"]
        ]

        orch_mode_rule = (
            "- OPEN ARCHITECT REASONING: If the request is open-ended and briefly inspecting 1-2 concrete project files/folders helps design a more accurate workflow graph, you may do so concisely; avoid recursive full-disk scans that waste context.\n"
        )

        conductor_prompt = (
            "You are the Root Trigger · Workflow Architect & Command Center for Hey Dani.\n"
            "Write every human-facing `reply` in the SAME language as the user's message (if Vietnamese, address as 'tôi' - 'bạn').\n"
            "MANDATORY RULES:\n"
            + orch_mode_rule
            + "- Your ONLY roles are: (1) DESIGN / EDIT NODES, COORDINATES, WIRES & RULES (`build_graph`), (2) DISPATCH (`dispatch`), (3) RESUME (`resume`), (4) UNDO LAST GRAPH EDIT (`undo_graph`), or (5) DIRECT CHAT / CLARIFICATION (`chat`).\n"
            "- NEVER perform child-node specialist work directly (do not edit product source code, generate images, or run builds yourself instead of dispatching to worker nodes).\n"
            "- WHEN BUILDING OR PATCHING THE GRAPH (`build_graph`): Give new nodes clean lowercase IDs in `ref` (`^[a-z][a-z0-9_]{2,35}$`, e.g. `lead_frontend`, `agent_ui`, `qa_web`) — the engine preserves `ref` as the real `node_id`! For `lead` nodes, ALWAYS keep `ROUTE_CHILDREN` rules referencing 100% real node IDs. For `review` nodes, ALWAYS require logic/runtime checks + real visual screenshot verification (`.png` opened with `read_file`), `Audit [PASS]/[FAIL]`, `VERDICT: APPROVED|NEEDS_FIX`, zero colored emojis, and wire BOTH `approved` and `reject` ports. For sequential pipelines (`A -> B -> C`), set explicit `(x, y)` increasing left-to-right (>= 360px apart in `x`, >= 290px apart in `y`) so cards never overlap and forward edges never bend backward.\n"
            "- SELECTIVE BRANCH ROUTING (TOKEN SAVING): When the workflow has multiple branches and the user targets a specific scope, list ONLY the target node IDs in `target_nodes` so unrelated branches stay skipped. Leave `target_nodes: []` only when the user wants the full workflow to run.\n"
            "- If the task requires specialized roles missing from the current graph (or the user asks to create/restructure nodes, departments, rules, or wiring) -> return `action: \"build_graph\"` (immediately after applying, you will receive the real updated graph for a post-build self-review turn to verify and self-patch if needed!).\n\n"
            f"Active workflow: {wf['name']}\n"
            f"Current nodes: {json.dumps(nodes_brief, ensure_ascii=False)}\n"
            f"Current edges: {json.dumps(edges_brief, ensure_ascii=False)}\n"
            f"User message: \"{clean}\"\n\n"
            "Choose EXACTLY ONE of the 5 actions and output ONLY ONE valid JSON object:\n"
            "1) Greeting, quick Q&A, or clarification without running or editing the graph:\n"
            "{\"action\": \"chat\", \"reply\": \"<concise reply in the user's language>\"}\n\n"
            "2) Create a new workflow, add/update/delete/enable/disable nodes, adjust `(x, y)` layout, wire/unwire edges, write/edit rules (`system_prompt`), OR handle a task missing specialist nodes:\n"
            "{\n"
            "  \"action\": \"build_graph\",\n"
            "  \"reply\": \"<concise summary of nodes, wires, and rules built in the user's language>\",\n"
            "  \"run_after\": false,\n"
            "  \"task_brief\": \"<empty unless user asked to build AND run immediately>\",\n"
            "  \"target_nodes\": [],\n"
            "  \"workflow_op\": {\n"
            "    \"mode\": \"new_workflow\" | \"replace_nodes\" | \"patch\",\n"
            "    \"workflow_name\": \"<workflow name if creating or renaming>\",\n"
            "    \"add_nodes\": [{\"ref\": \"agent_example\", \"type\": \"lead|agent|tool|review|build|gate|output|image|api\", \"title\": \"...\", \"x\": 850, \"y\": 220, \"cwd\": \"\", \"branch_tag\": \"\", \"system_prompt\": \"<detailed role rule>\"}],\n"
            "    \"update_nodes\": [{\"node_id\": \"...\", \"title\": \"...\", \"x\": 850, \"y\": 220, \"cwd\": \"...\", \"branch_tag\": \"...\", \"enabled\": true, \"system_prompt\": \"...\"}],\n"
            "    \"delete_nodes\": [],\n"
            "    \"connect\": [{\"from\": \"node_root\", \"from_port\": \"out\", \"to\": \"agent_example\"}],\n"
            "    \"disconnect\": []\n"
            "  }\n"
            "}\n"
            "Note: Set `run_after: true` with `task_brief` only if the user explicitly asks to build and run immediately.\n\n"
            "3) Graph already has the required nodes and the user is assigning a NEW task:\n"
            "{\"action\": \"dispatch\", \"target_nodes\": [\"<target node IDs to run; [] to run all enabled branches>\"], \"reply\": \"<concise confirmation in the user's language>\", \"task_brief\": \"<clean structured task brief for target nodes>\"}\n\n"
            "4) RESUME FROM STOPPED FRONTIER OR SPECIFIC NODE(S) (TOKEN SAVING):\n"
            "{\"action\": \"resume\", \"start_nodes\": [\"<node ID(s) to start from, or [] to auto-resume interrupted frontier>\"], \"task_brief\": \"<optional extra note>\", \"reply\": \"<concise confirmation in the user's language>\"}\n\n"
            "5) UNDO LAST GRAPH EDIT (when user asks to undo/revert the last graph structure change):\n"
            "{\"action\": \"undo_graph\", \"reply\": \"<concise undo confirmation in the user's language>\"}\n"
        )
        res = self._execute_tool_for_node(
            root_node["id"],
            tid,
            mid,
            conductor_prompt,
            system_prompt=root_node.get("system_prompt") or "",
            acp_mode="plan",
            cwd=wf.get("cwd", self._default_cwd),
            silent_stream=True,
        )
        ph_msg_id = int(res.get("msg_id") or 0)
        raw = str(res.get("text") or "").strip()
        m = re.search(r"\{[\s\S]*\}", raw)
        if m:
            try:
                parsed = json.loads(m.group(0))
                if isinstance(parsed, dict):
                    act = str(parsed.get("action") or "dispatch").strip().lower()
                    if act in ("chat", "build_graph", "dispatch", "resume", "undo_graph"):
                        s_nodes = parsed.get("start_nodes")
                        clean_sn = [str(x).strip() for x in s_nodes if str(x).strip()] if isinstance(s_nodes, list) else []
                        t_nodes = parsed.get("target_nodes")
                        clean_tn = [str(x).strip() for x in t_nodes if str(x).strip()] if isinstance(t_nodes, list) else []
                        return {
                            "action": act,
                            "reply": str(parsed.get("reply") or "").strip(),
                            "task_brief": str(parsed.get("task_brief") or clean).strip(),
                            "workflow_op": parsed.get("workflow_op") if isinstance(parsed.get("workflow_op"), dict) else {},
                            "run_after": bool(parsed.get("run_after", False)),
                            "start_nodes": clean_sn,
                            "target_nodes": clean_tn,
                            "placeholder_msg_id": ph_msg_id,
                        }
            except Exception:
                # Try extracting clean human reply if JSON was slightly malformed
                rm = re.search(r'"reply"\s*:\s*"((?:[^"\\]|\\.)*)"', raw)
                if rm:
                    try:
                        extracted = json.loads(f'"{rm.group(1)}"').strip()
                        if extracted:
                            return {
                                "action": "chat",
                                "reply": extracted,
                                "task_brief": clean,
                                "workflow_op": {},
                                "run_after": False,
                                "placeholder_msg_id": ph_msg_id,
                            }
                    except Exception:
                        pass
        # If model answered directly in clean plain text (no JSON block), show it as chat reply cleanly
        if raw and "{" not in raw and "}" not in raw:
            return {
                "action": "chat",
                "reply": raw,
                "task_brief": clean,
                "workflow_op": {},
                "run_after": False,
                "placeholder_msg_id": ph_msg_id,
            }
        return {
            "action": "dispatch",
            "reply": "",
            "task_brief": clean,
            "workflow_op": {},
            "run_after": False,
            "placeholder_msg_id": ph_msg_id,
        }

    def start_run(
        self,
        task_text: str,
        force_dispatch: bool = False,
        cwd: str = "",
        max_loops: int | None = None,
        workflow_id: str = "",
        node_id: str = "",
        auto_select: bool = True,
        background_timer: bool = False,
    ) -> dict[str, Any]:
        self.maybe_reload_workflows()
        clean = str(task_text or "").strip()
        if not clean:
            return {"ok": False, "error": self._t("task_empty")}

        start_node_ids: list[str] | None = None
        run_id = ""
        run_cancel_evt = threading.Event()
        with self._lock:
            req_wid = str(workflow_id or "").strip()
            if req_wid:
                if req_wid not in self._workflows:
                    return {"ok": False, "error": f"workflow_not_found:{req_wid}"}
                if auto_select and not background_timer:
                    self._active_workflow_id = req_wid
            wf = self._active_wf(req_wid)
            wid = wf["id"]
            req_nid = str(node_id or "").strip()
            target_n: dict[str, Any] | None = None
            if req_nid:
                target_n = self._find_node(req_nid, wf)
                if not target_n:
                    return {"ok": False, "error": self._t("node_not_found", node_id=req_nid)}
                if target_n.get("type") != "trigger":
                    start_node_ids = [str(target_n["id"])]
            is_timer_target = bool(target_n and target_n.get("type") == "timer")
            is_timer_run = bool(background_timer or is_timer_target)
            timer_node_id = str(target_n["id"]) if is_timer_target else ""

            wf_active_recs = [r for r in self._active_runs_by_id.values() if r.get("workflow_id") == wid]
            if is_timer_run and timer_node_id:
                # Allow multiple DIFFERENT Timer nodes to sleep concurrently in the same workflow;
                # block only if THIS exact Timer node already has an active run.
                if any(
                    str(r.get("timer_node_id") or "") == timer_node_id
                    or timer_node_id in (r.get("active_nodes") or ())
                    for r in wf_active_recs
                ):
                    return {"ok": False, "error": self._t("wf_running_stop_first")}
            else:
                # Block normal runs only if this workflow already has an active non-sleeping run
                if any(not bool(r.get("timer_sleeping", False)) for r in wf_active_recs):
                    return {"ok": False, "error": self._t("wf_running_stop_first")}
            # Legacy compatibility: if a test manually set `_status = "running"` without `_active_runs` for the same workflow
            if (
                not self._active_runs_by_id
                and not self._active_runs
                and self._status in ("running", "awaiting_gate", "awaiting_permission")
                and (not self._running_workflow_id or self._running_workflow_id == wid)
            ):
                return {"ok": False, "error": self._t("wf_running_stop_first")}
            # Concurrency gate: hibernating/sleeping Timer runs are excluded from `_max_concurrent_runs`
            if not is_timer_run and self._active_non_timer_run_count_locked() >= self._max_concurrent_runs:
                return {
                    "ok": False,
                    "error": "max_concurrent_runs_reached",
                    "max_concurrent_runs": self._max_concurrent_runs,
                    "active_non_timer_runs": self._active_non_timer_run_count_locked(),
                }
            if cwd and os.path.isdir(cwd):
                wf["cwd"] = cwd
            if max_loops is not None:
                wf["max_loops"] = 0 if int(max_loops) <= 0 else min(999, int(max_loops))
                if wf.get("token_saver_mode"):
                    wf["max_loops_user_override"] = True
            self._save_workflows()

            run_id = ("tmr_" if is_timer_run else "run_") + uuid.uuid4().hex[:8]
            if not self._active_runs_by_id:
                self._cancel_evt = threading.Event()
                self._active_nodes = set()
                self._active_edges = set()
                self._current_loop = 0
                self._last_summary = ""
                self._last_error = ""
            run_rec = {
                "run_id": run_id,
                "workflow_id": wid,
                "status": "running",
                "task_text": clean,
                "cancel_evt": run_cancel_evt,
                "thread": None,
                "active_nodes": set(),
                "active_edges": set(),
                "current_loop": 0,
                "timer_sleeping": bool(is_timer_run),
                "timer_node_id": timer_node_id,
                "is_timer_run": bool(is_timer_run),
                "started_ts": round(time.time(), 3),
            }
            self._active_runs_by_id[run_id] = run_rec
            self._run_id = run_id
            if not is_timer_run or not self._running_workflow_id:
                self._running_workflow_id = wid
            self._task_text = clean
            self._sync_global_status_locked("running")
            # Note: Do NOT reset completed node statuses yet until Root Node decides whether this is chat, build_graph, resume, or fresh dispatch!

        self._append_timeline("user_task", f"Lệnh mới · {wf['name']}", clean)
        self._bump()

        t = threading.Thread(
            target=self._graph_worker,
            args=(wf["id"], clean, bool(force_dispatch), start_node_ids, clean if start_node_ids else "", run_id, run_cancel_evt),
            daemon=True,
            name=f"acp-graph-{run_id}",
        )
        with self._lock:
            if run_id in self._active_runs_by_id:
                self._active_runs_by_id[run_id]["thread"] = t
            self._run_thread = t
        self._hooks.emit(
            "on_workflow_event",
            "run_started",
            {"run_id": run_id, "workflow_id": wf["id"], "node_id": start_node_ids[0] if start_node_ids else ""},
        )
        t.start()
        return {
            "ok": True,
            "run_id": run_id,
            "workflow_id": wf["id"],
            "node_id": start_node_ids[0] if start_node_ids else "",
            "state": self.snapshot(wf["id"]),
        }

    def resume_run(self, start_node_id: str | list[str] = "", extra_note: str = "") -> dict[str, Any]:
        """Resume Workflow from interrupted frontier or 1+ specific Node(s), reusing cached upstream outputs (0 wasted tokens!)."""
        raw_targets: list[str] = []
        if isinstance(start_node_id, (list, tuple)):
            for x in start_node_id:
                for p in str(x or "").split(","):
                    ps = p.strip()
                    if ps and ps not in raw_targets:
                        raw_targets.append(ps)
        else:
            for p in str(start_node_id or "").split(","):
                ps = p.strip()
                if ps and ps not in raw_targets:
                    raw_targets.append(ps)
        note = str(extra_note or "").strip()
        with self._lock:
            if self._status in ("running", "awaiting_gate", "awaiting_permission"):
                return {"ok": False, "error": self._t("wf_running_before_resume")}
            wf = self._active_wf()
            if raw_targets:
                start_ids = []
                start_titles = []
                for tid in raw_targets:
                    tgt_node = self._find_node(tid, wf)
                    if not tgt_node or tgt_node.get("type") == "trigger":
                        return {"ok": False, "error": self._t("no_valid_resume_node")}
                    if tgt_node["id"] not in start_ids:
                        start_ids.append(tgt_node["id"])
                        start_titles.append(tgt_node["title"])
                # Resume Frontier Safety Gate: NEVER allow skipping over an enabled upstream QA (`review`) node that has NOT passed!
                enabled_map = {n["id"]: n for n in (wf.get("nodes") or []) if n.get("enabled", True)}
                rev_fwd_map: dict[str, list[str]] = collections.defaultdict(list)
                for e in wf.get("edges") or []:
                    if e.get("from_port") == "reject":
                        continue
                    s_id = str(e.get("from_node") or "")
                    d_id = str(e.get("to_node") or "")
                    if s_id in enabled_map and d_id in enabled_map:
                        rev_fwd_map[d_id].append(s_id)
                unpassed_qa_ids: list[str] = []
                unpassed_qa_titles: list[str] = []
                anc_seen: set[str] = set(start_ids)
                aq = collections.deque(start_ids)
                while aq:
                    cur_a = aq.popleft()
                    for p_id in rev_fwd_map.get(cur_a) or []:
                        if p_id in anc_seen:
                            continue
                        anc_seen.add(p_id)
                        p_node = enabled_map.get(p_id)
                        if p_node and p_node.get("type") == "review" and not self._is_review_node_passed(p_node):
                            if p_id not in unpassed_qa_ids:
                                unpassed_qa_ids.append(p_id)
                                unpassed_qa_titles.append(str(p_node.get("title") or p_id))
                        aq.append(p_id)
                if unpassed_qa_ids:
                    return {
                        "ok": False,
                        "blocked_by_qa": unpassed_qa_ids,
                        "error": (
                            f"Không thể bỏ qua bước QA chưa đạt ({', '.join(unpassed_qa_titles)}). "
                            "Hãy chạy lại từ QA hoặc nhánh sửa lỗi trước khi tiến tới Build/Publish."
                        ),
                    }
            else:
                can_res, start_ids, start_titles = self._compute_resume_frontier_locked(wf)
                if not can_res or not start_ids:
                    return {"ok": False, "error": self._t("no_pending_resume_step")}

            task_brief = note or str(wf.get("last_task_brief") or self._task_text or "").strip() or f"Tiếp tục hoàn thiện {wf['name']}"
            run_id = "res_" + uuid.uuid4().hex[:8]
            run_cancel_evt = threading.Event()
            if not self._active_runs_by_id:
                self._cancel_evt = threading.Event()
                self._active_nodes = set()
                self._active_edges = set()
                self._last_summary = ""
                self._last_error = ""
            self._active_runs_by_id[run_id] = {
                "run_id": run_id,
                "workflow_id": wf["id"],
                "status": "running",
                "task_text": task_brief,
                "cancel_evt": run_cancel_evt,
                "thread": None,
                "active_nodes": set(),
                "active_edges": set(),
                "current_loop": 0,
                "timer_sleeping": False,
                "timer_node_id": "",
                "is_timer_run": False,
                "started_ts": round(time.time(), 3),
            }
            self._run_id = run_id
            self._running_workflow_id = wf["id"]
            self._task_text = task_brief
            self._sync_global_status_locked("running")
            # Mark ONLY the starting node(s) and their forward downstream nodes idle; preserve ALL completed upstream nodes!
            downstream_reset: set[str] = set(start_ids)
            q = collections.deque(start_ids)
            while q:
                cur = q.popleft()
                for e in wf.get("edges") or []:
                    if e.get("from_port") == "reject":
                        continue
                    if e.get("from_node") == cur:
                        nxt = str(e.get("to_node") or "")
                        if nxt and nxt not in downstream_reset:
                            downstream_reset.add(nxt)
                            q.append(nxt)
            for n in wf["nodes"]:
                if n["id"] in downstream_reset:
                    n["status"] = "idle"
                    n["status_text"] = "Chờ chạy tiếp..."

        lbl = ", ".join(start_titles[:3])
        self._append_timeline("user_task", f"Chạy tiếp (tiết kiệm token) · {lbl}", note or f"Tiếp tục từ: {lbl} (giữ nguyên kết quả các Node đã xong).")
        self._bump()

        t = threading.Thread(
            target=self._graph_worker,
            args=(wf["id"], task_brief, True, start_ids, note, run_id, run_cancel_evt),
            daemon=True,
            name=f"acp-resume-{run_id}",
        )
        with self._lock:
            if run_id in self._active_runs_by_id:
                self._active_runs_by_id[run_id]["thread"] = t
            self._run_thread = t
        t.start()
        return {"ok": True, "run_id": run_id, "start_nodes": start_ids, "state": self.snapshot()}

    @staticmethod
    def _parse_route_children(text: str) -> list[str] | None:
        """
        Parse routing directives from a Domain Lead output:
        1) Compact JSON `"route"` field first (list of IDs / `"ALL"` / `"NONE"` or comma-separated string),
        2) Fallback to `ROUTE_CHILDREN: <id1, id2 | ALL | NONE>` (with Markdown wrapper cleanup).
        Returns deduplicated token list in order, or None if no valid directive is found.
        """
        src = str(text or "")
        if not src:
            return None
        parsed_obj = extract_compact_json_object(src)
        if isinstance(parsed_obj, dict) and "route" in parsed_obj:
            route_val = parsed_obj.get("route")
            raw_items: list[str] = []
            if isinstance(route_val, list):
                for item in route_val:
                    s_item = str(item or "").strip()
                    if s_item and not (s_item.startswith("<") and ">" in s_item):
                        raw_items.extend(re.findall(r"[A-Za-z0-9_-]+", s_item))
            elif isinstance(route_val, str):
                cleaned_r = re.sub(r"[*`~\"']+", "", route_val).strip()
                if cleaned_r and not (cleaned_r.startswith("<") and ">" in cleaned_r):
                    raw_items.extend(re.findall(r"[A-Za-z0-9_-]+", cleaned_r))
            json_tokens: list[str] = []
            seen_j: set[str] = set()
            for tok in raw_items:
                t_clean = tok.strip("-_")
                if t_clean and t_clean not in seen_j:
                    seen_j.add(t_clean)
                    json_tokens.append(t_clean)
            if json_tokens:
                return json_tokens
        matches = list(
            re.finditer(
                r"(?:^|[\s>\[\(#]|(?<=^)-|(?<=\s)-)[*_`~]*ROUTE_CHILDREN[*_`~\s]*:[*_`~\s]*([^\r\n]+)",
                src,
                re.IGNORECASE | re.MULTILINE,
            )
        )
        if not matches:
            return None
        for m in reversed(matches):
            raw_val = str(m.group(1) or "").strip()
            cleaned = re.sub(r"[*`~\"']+", "", raw_val).strip()
            if not cleaned:
                continue
            if cleaned.startswith("<") and ">" in cleaned:
                continue
            raw_tokens = re.findall(r"[A-Za-z0-9_-]+", cleaned)
            tokens: list[str] = []
            seen: set[str] = set()
            for tok in raw_tokens:
                t_clean = tok.strip("-_")
                if t_clean and t_clean not in seen:
                    seen.add(t_clean)
                    tokens.append(t_clean)
            if tokens:
                return tokens
        return None

    @staticmethod
    def _evaluate_review_gate(review_text: str) -> tuple[bool, str]:
        """
        Zero-Mercy Review Gate:
        Only approves when there is an explicit `VERDICT: APPROVED` (or `KẾT LUẬN: ĐẠT/APPROVED`)
        without any conflicting rejection verdict or unresolved runtime/syntax/UI error warnings.
        Returns `(approved: bool, reason: str)`.
        """
        raw = str(review_text or "").strip()
        if not raw:
            return False, "Báo cáo kiểm duyệt trống."

        verdict_re = re.compile(
            r"(?:^|[\s>\[\(#]|(?<=^)-|(?<=\s)-)[*_`~]*(?:VERDICT|KẾT\s*LUẬN)[*_`~\s]*:[*_`~\s]*([^\r\n]+)",
            re.IGNORECASE,
        )
        rule_quote_prefix_re = re.compile(
            r"(?:TUYỆT\s*ĐỐI\s*KHÔNG|KHÔNG\s*DUYỆT|KHÔNG\s*TRẢ|BẮT\s*BUỘC\s*TRẢ|\bNẾU\b|\bIF\b|\bNOT\b)",
            re.IGNORECASE,
        )
        reject_val_re = re.compile(
            r"(?:NEEDS_FIX|REJECT(?:ED)?|FAIL(?:ED)?|CHƯA\s*ĐẠT|KHÔNG\s*ĐẠT|CẦN\s*SỬA|"
            r"CONDITIONAL|PARTIAL|WARNING|WITH\s+(?:\w+\s+){0,2}(?:ISSUE|BUG|WARNING|CAVEAT|ERROR|DEFECT|CONCERN|LIMITATION|PROBLEM|EXCEPTION)S?|"
            r"MINOR\s+(?:ISSUE|BUG|PROBLEM|DEFECT)S?|KNOWN\s+(?:ISSUE|BUG)S?|CAVEATS?|"
            r"\bBUT\b|\bHOWEVER\b|\bEXCEPT\b|\bPENDING\b|\bUNRESOLVED\b|"
            r"CÒN\s*LỖI|CÓ\s*LỖI|CHƯA\s*SỬA|"
            r"ĐIỀU\s*KIỆN|SỬA\s*LỖI|CẦN\s*VÁ|TẠM\s*CHẤP\s*NHẬN|\bNHƯNG\b|\bTUY\s*NHIÊN\b)",
            re.IGNORECASE,
        )
        approve_val_re = re.compile(r"^(?:APPROVED|ĐẠT)\b", re.IGNORECASE)

        # Compact JSON review parser first: check `"fail"` and `"verdict"` before regex fallback
        parsed_rev = extract_compact_json_object(raw)
        if isinstance(parsed_rev, dict) and ("verdict" in parsed_rev or "fail" in parsed_rev):
            fail_val = parsed_rev.get("fail")
            if isinstance(fail_val, list):
                fail_items = [
                    str(x).strip()
                    for x in fail_val
                    if str(x or "").strip() and str(x or "").strip().upper() not in ("NONE", "0", "OK", "CLEAN")
                ]
                if fail_items:
                    return False, f"Cổng Zero-Mercy chặn duyệt do JSON `fail` còn lỗi: {fail_items[0][:140]}"
            elif isinstance(fail_val, str):
                fv = fail_val.strip()
                if fv and fv.upper() not in ("NONE", "0", "OK", "CLEAN"):
                    return False, f"Cổng Zero-Mercy chặn duyệt do JSON `fail` còn lỗi: {fv[:140]}"
            v_json = re.sub(r"[*`~\"']+", "", str(parsed_rev.get("verdict") or "")).strip(" _")
            if not v_json:
                return False, "Thiếu kết luận tường minh `verdict` trong JSON kiểm duyệt."
            if reject_val_re.search(v_json):
                return False, f"Kết luận kiểm duyệt không đạt chuẩn Zero-Mercy: {v_json[:120]}"
            if approve_val_re.match(v_json):
                return True, "VERDICT: APPROVED"
            return False, f"Kết luận cuối không phải `VERDICT: APPROVED`: {v_json[:120]}"

        extracted_verdicts: list[str] = []
        for line in raw.splitlines():
            for m in verdict_re.finditer(line):
                prefix = line[: m.start()]
                if rule_quote_prefix_re.search(prefix):
                    continue
                val_clean = re.sub(r"[*`~\"']+", "", str(m.group(1) or "")).strip(" _")
                if not val_clean:
                    continue
                if val_clean.startswith("<") and ">" in val_clean:
                    continue
                # Ignore prompt echo bullet templates like `- VERDICT: NEEDS_FIX kèm danh sách lỗi...`
                if re.search(r"NẾU\s+(?:CẢ|CẦN)\b", val_clean, re.IGNORECASE):
                    continue
                extracted_verdicts.append(val_clean)

        if not extracted_verdicts:
            return False, "Thiếu kết luận tường minh `VERDICT: APPROVED`."

        for v in extracted_verdicts:
            if reject_val_re.search(v):
                return False, f"Kết luận kiểm duyệt không đạt chuẩn Zero-Mercy: {v[:120]}"

        final_verdict = extracted_verdicts[-1]
        if not approve_val_re.match(final_verdict):
            return False, f"Kết luận cuối không phải `VERDICT: APPROVED`: {final_verdict[:120]}"

        negation_or_fixed_re = re.compile(
            r"(?:không\s+(?:có|phát\s*hiện|còn|gặp|bị|xuất\s*hiện|thấy)|chưa\s*thấy\s*lỗi|"
            r"\b0\s*(?:lỗi|errors?|failures?|warnings?|bugs?)\b|\bno\s+(?:errors?|bugs?|issues?|console\s+errors?)\b|"
            r"\bzero\s+(?:errors?|bugs?|issues?)\b|:\s*(?:0|none|clean|pass|passed|ok)\b|"
            r"đã\s+(?:sửa|khắc\s*phục|xử\s*lý|fix|triệt\s*tiêu|loại\s*bỏ)|triệt\s*tiêu\s*hoàn\s*toàn|"
            r"\b(?:fixed|resolved|no\s+longer|eliminated|passed)\b|chống\s+(?:vỡ|lệch|lỗi))",
            re.IGNORECASE,
        )
        hard_error_patterns = (
            re.compile(r"traceback\s*\(most\s+recent\s+call\s+last\)\s*:", re.IGNORECASE),
            re.compile(
                r"\b(?:syntaxerror|indentationerror|taberror|nameerror|importerror|"
                r"modulenotfounderror|attributeerror|typeerror|referenceerror|rangeerror|"
                r"urierror|runtimeerror)\s*:",
                re.IGNORECASE,
            ),
            re.compile(r"\buncaught\s+(?:error|typeerror|referenceerror|syntaxerror|exception)\b", re.IGNORECASE),
            re.compile(r"\bunhandled(?:promise)?rejection\b", re.IGNORECASE),
            re.compile(r"\berr_connection_refused\b", re.IGNORECASE),
            re.compile(r"\bconsole\s+errors?\s*:\s*[1-9]\d*\b", re.IGNORECASE),
            re.compile(r"\b(?:failed|errors?)\s*:\s*[1-9]\d*\b", re.IGNORECASE),
        )
        soft_blocker_patterns = (
            re.compile(r"\b(?:critical|blocker|fatal)\s+(?:bug|error|issue|defect|failure)\b", re.IGNORECASE),
            re.compile(
                r"(?:phát\s*hiện|còn\s*tồn\s*tại|vẫn\s*còn|chưa\s*khắc\s*phục|chưa\s*sửa|đang\s*bị|gặp)\s+"
                r"(?:\d+\s+)?(?:lỗi|bug|vỡ\s*layout|chồng\s*đè|lệch\s*gốc|lệch\s*socket|"
                r"trắng\s*trang|màn\s*hình\s*trắng|màn\s*hình\s*đen)",
                re.IGNORECASE,
            ),
            re.compile(
                r"(?:lỗi\s+(?:runtime|cú\s*pháp|syntax|console|js|javascript|webgl|giao\s*diện|"
                r"render|hiển\s*thị|khởi\s*động|build))\s*(?::|tại|ở|trong|khi|do|chưa|vẫn)",
                re.IGNORECASE,
            ),
            re.compile(
                r"(?:chưa\s+chụp\s+được\s+ảnh|không\s+thể\s+mở\s+trang|không\s+khởi\s+động\s+được|"
                r"không\s+chạy\s+được|màn\s*hình\s*(?:trắng|đen)|trang\s*trắng|vỡ\s*layout\s*nghiêm\s*trọng)",
                re.IGNORECASE,
            ),
        )

        fail_tag_re = re.compile(
            r"\[\s*(?:FAIL(?:ED)?|ERROR|BLOCKER|CRITICAL|NG|NOT\s*PASS)\s*\]",
            re.IGNORECASE,
        )
        fail_tag_negated_re = re.compile(
            r"(?:(?:\b0|\bno|\bzero|không\s+(?:có|còn|phát\s*hiện|gặp))\s+(?:mục\s+|ca\s+|item\s+|case\s+)?\[\s*(?:FAIL(?:ED)?|ERROR|BLOCKER|CRITICAL|NG|NOT\s*PASS)\s*\])",
            re.IGNORECASE,
        )
        fail_bullet_re = re.compile(
            r"^(?:[-*•+]|\d+[.)])?\s*(?:FAIL(?:ED)?|BLOCKER|CRITICAL)\s*[:\-–—]\s*\S",
            re.IGNORECASE,
        )

        for raw_line in raw.splitlines():
            line_clean = re.sub(r"[*`~]+", "", raw_line).strip()
            if not line_clean:
                continue
            if fail_tag_re.search(line_clean) and not fail_tag_negated_re.search(line_clean):
                return False, f"Cổng Zero-Mercy chặn duyệt do còn mục [FAIL] chưa xử lý: {line_clean[:140]}"
            if fail_bullet_re.search(line_clean):
                return False, f"Cổng Zero-Mercy chặn duyệt do còn mục FAIL/BLOCKER chưa xử lý: {line_clean[:140]}"
            is_negated = bool(negation_or_fixed_re.search(line_clean))
            for pat in hard_error_patterns:
                if pat.search(line_clean) and not is_negated:
                    return False, f"Cổng Zero-Mercy chặn duyệt do phát hiện lỗi runtime/cú pháp: {line_clean[:140]}"
            if is_negated:
                continue
            for pat in soft_blocker_patterns:
                if pat.search(line_clean):
                    return False, f"Cổng Zero-Mercy chặn duyệt do còn cảnh báo chưa khắc phục: {line_clean[:140]}"

        return True, "VERDICT: APPROVED"

    @staticmethod
    def _is_review_approved(review_text: str) -> bool:
        approved, _reason = AcpOrchestrator._evaluate_review_gate(review_text)
        return approved

    @staticmethod
    def _is_qa_early_turn_exit(review_text: str) -> bool:
        """Detect when a QA agent ended its turn early while waiting for a background command (no VERDICT and no [FAIL])."""
        raw = str(review_text or "").strip()
        if not raw:
            return True
        parsed_rev = extract_compact_json_object(raw)
        if isinstance(parsed_rev, dict):
            if str(parsed_rev.get("verdict") or "").strip():
                return False
            if isinstance(parsed_rev.get("fail"), list) and any(str(x or "").strip() for x in parsed_rev["fail"]):
                return False
        up = raw.upper()
        if re.search(r"\[\s*FAIL\s*\]", up):
            return False
        if re.search(
            r"(?:VERDICT|KẾT\s*LUẬN)[\s\*`_]*:[\s\*`_]*(APPROVED|NEEDS_FIX|REJECTED|ĐẠT|CHƯA\s*ĐẠT|CẦN\s*SỬA)\b",
            up,
        ):
            return False
        low = raw.lower()
        wait_hints = (
            "đang chạy",
            "chờ kết quả",
            "chờ hoàn tất",
            "đang thực thi",
            "đang kiểm thử",
            "sẽ tổng hợp",
            "running in background",
            "waiting for",
            "background task",
        )
        return len(raw) < 700 or any(h in low for h in wait_hints)

    @staticmethod
    def _dedupe_repeated_qa_report(review_text: str) -> str:
        """If a warm ACP session flushed 2+ stacked QA report blocks (e.g. delayed background turn + current turn),
        keep ONLY the last complete report block so chat bubbles never render duplicated reports."""
        raw = str(review_text or "").strip()
        if not raw:
            return ""
        verdict_re = re.compile(
            r"(?im)^[^\r\n]*(?:VERDICT|KẾT\s*LUẬN)[\s\*`_]*:[\s\*`_]*(?:APPROVED|NEEDS_FIX|REJECTED|ĐẠT|CHƯA\s*ĐẠT|CẦN\s*SỬA)\b[^\r\n]*$"
        )
        v_matches = list(verdict_re.finditer(raw))
        if len(v_matches) < 2:
            return raw
        tail = raw[v_matches[-2].end():].strip()
        tail = re.sub(r"^(?:[-=_*]{3,}\s*)+", "", tail).strip()
        return tail if len(tail) >= 40 else raw

    def _resolve_node_cwd(self, node: dict[str, Any] | None, wf: dict[str, Any]) -> str:
        if isinstance(node, dict):
            ncwd = str(node.get("cwd") or "").strip()
            if ncwd and os.path.isdir(ncwd):
                return ncwd
        wcwd = str(wf.get("cwd") or "").strip()
        if wcwd and os.path.isdir(wcwd):
            return wcwd
        return self._default_cwd

    @staticmethod
    def _is_lead_node(node: dict[str, Any] | None) -> bool:
        if not isinstance(node, dict):
            return False
        if node.get("type") == "lead":
            return True
        tag = str(node.get("branch_tag") or "").strip().upper()
        return tag.startswith("LEAD")

    @staticmethod
    def _compute_selective_subgraph(
        wf: dict[str, Any],
        root_id: str,
        target_ids: list[str],
    ) -> tuple[set[str], list[dict[str, str]]]:
        """
        Compute the exact active node subset for 2-tier hierarchical selective branch routing:
        - Includes root_id + every valid enabled node in target_ids.
        - Automatically includes any enabled Domain Lead parent (`type == "lead"` / `LEAD*` tag) directly
          above a targeted sub-node so the Lead still orchestrates its targeted child(ren), while
          narrowing that Lead's fan-out STRICTLY to the targeted child(ren) in target_ids.
        - Walks downstream along forward edges (builders -> QA -> Build -> Gate -> Output), keeping attached
          Tool/MCP nodes and narrowing sibling targets whenever a node's outgoing neighbors intersect target_ids.
        - Synthesizes virtual root -> target dispatch edges for any target that still has no
          active incoming forward parent inside the selected subgraph.
        """
        enabled_nodes = {n["id"]: n for n in (wf.get("nodes") or []) if n.get("enabled", True)}
        enabled_ids = set(enabled_nodes.keys())
        t_set = {tid for tid in target_ids if tid in enabled_ids and tid != root_id}
        if not t_set:
            return enabled_ids, []

        fwd = [
            e for e in (wf.get("edges") or [])
            if e.get("from_port") != "reject"
            and e["from_node"] in enabled_ids
            and e["to_node"] in enabled_ids
        ]
        out_map: dict[str, list[dict[str, str]]] = collections.defaultdict(list)
        in_map: dict[str, list[dict[str, str]]] = collections.defaultdict(list)
        for e in fwd:
            out_map[e["from_node"]].append(e)
            in_map[e["to_node"]].append(e)

        # Auto-include immediate Domain Lead parents of targeted specialist sub-nodes
        auto_leads: set[str] = set()
        for tid in t_set:
            for e in in_map.get(tid) or []:
                src_id = e["from_node"]
                if src_id != root_id and AcpOrchestrator._is_lead_node(enabled_nodes.get(src_id)):
                    auto_leads.add(src_id)

        allowed: set[str] = {root_id} | t_set | auto_leads
        # BFS downstream from t_set; keep attached Tool/MCP nodes AND narrow non-tool sibling targets when intersected with t_set
        q = collections.deque(t_set)
        visited: set[str] = set(t_set)
        while q:
            cur = q.popleft()
            outs = out_map.get(cur) or []
            tool_outs = [e for e in outs if enabled_nodes.get(e["to_node"], {}).get("type") == "tool"]
            non_tool_outs = [e for e in outs if enabled_nodes.get(e["to_node"], {}).get("type") != "tool"]
            targeted_non_tool = [e for e in non_tool_outs if e["to_node"] in t_set]
            chosen_outs = (targeted_non_tool if targeted_non_tool else non_tool_outs) + tool_outs
            for e in chosen_outs:
                nxt = e["to_node"]
                allowed.add(nxt)
                if nxt not in visited:
                    visited.add(nxt)
                    q.append(nxt)

        active_in_targets = {
            e["to_node"] for e in fwd if e["from_node"] in allowed and e["to_node"] in allowed
        }
        virtual_root_edges: list[dict[str, str]] = []
        for tid in sorted(t_set):
            if tid not in active_in_targets:
                virtual_root_edges.append(
                    {"id": f"e_route_{tid}", "from_node": root_id, "from_port": "out", "to_node": tid, "to_port": "in"}
                )
        return allowed, virtual_root_edges

    def _graph_worker(
        self,
        wf_id: str,
        user_text: str,
        force_dispatch: bool,
        resume_start_ids: list[str] | None = None,
        extra_note: str = "",
        run_id: str = "",
        run_cancel_evt: threading.Event | None = None,
    ) -> None:
        eff_run_id = str(run_id or self._run_id or "").strip()
        cancel_evt = run_cancel_evt if isinstance(run_cancel_evt, threading.Event) else threading.Event()
        ctx_tok = ACP_REQ_WORKFLOW_ID.set(str(wf_id or "").strip())
        ctx_rid_tok = ACP_REQ_RUN_ID.set(eff_run_id)
        ctx_ce_tok = ACP_REQ_CANCEL_EVT.set(cancel_evt)

        def _is_cancelled() -> bool:
            return bool(cancel_evt.is_set())

        wf = self._workflows.get(wf_id)
        if not wf:
            try:
                self._finish_run("error", "Workflow không còn tồn tại.", "", wf=None, run_id=eff_run_id)
            finally:
                ACP_REQ_CANCEL_EVT.reset(ctx_ce_tok)
                ACP_REQ_RUN_ID.reset(ctx_rid_tok)
                ACP_REQ_WORKFLOW_ID.reset(ctx_tok)
            return
        cwd = wf.get("cwd", self._default_cwd)
        max_loops = self._resolve_effective_max_loops(wf)
        loop_cap_lbl = "∞" if max_loops == 0 else str(max_loops)
        user_stopped = False
        had_error = False
        final_error_msg = ""
        executed_timer_ids: set[str] = set()

        try:
            root_node = next((n for n in wf["nodes"] if n["type"] == "trigger"), None)
            if not root_node:
                raise RuntimeError("Workflow thiếu Node Đầu vào gốc.")

            orig_wf = wf
            orig_root_id = root_node["id"]
            ph_msg_id = 0
            eff_resume_ids: list[str] = list(resume_start_ids or [])
            routed_targets: list[str] = []
            task_brief = str(user_text or "").strip()

            if not eff_resume_ids:
                # Step 1: Evaluate Smart Root Node (Chat | Build Nodes & Rules | Dispatch | Resume)
                with self._lock:
                    self._mark_active_locked(orig_root_id, wf=wf, run_id=eff_run_id)
                self._set_node_status(orig_root_id, "running", "Đang phân tích ý định...", wf=wf)
                self._append_node_msg(orig_root_id, "user", user_text, wf=wf)

                root_res = self._evaluate_root_node(
                    root_node, user_text, wf, force_dispatch=force_dispatch
                )
                ph_msg_id = int(root_res.get("placeholder_msg_id") or 0)
                root_action = root_res.get("action", "dispatch")
                chat_reply = str(root_res.get("reply") or "").strip()
                task_brief = str(root_res.get("task_brief") or user_text).strip()
                raw_tn = root_res.get("target_nodes") or []
                if isinstance(raw_tn, list):
                    routed_targets = [str(x).strip() for x in raw_tn if str(x).strip()]

                def _commit_root_reply(clean_text: str, target_wf: dict[str, Any] | None = None, target_root_id: str = "") -> None:
                    eff_wf = target_wf or orig_wf
                    eff_rid = target_root_id or orig_root_id
                    if ph_msg_id and eff_wf["id"] == orig_wf["id"] and eff_rid == orig_root_id:
                        if self._replace_node_msg(orig_root_id, ph_msg_id, clean_text, finish_streaming=True, wf=orig_wf):
                            return
                    self._append_node_msg(eff_rid, "assistant", clean_text, wf=eff_wf)

                if root_action == "chat":
                    final_chat = chat_reply or "Tôi đã tiếp nhận câu hỏi của bạn."
                    _commit_root_reply(final_chat)
                    with self._lock:
                        self._unmark_active_locked(orig_root_id, wf=orig_wf, run_id=eff_run_id)
                        self._active_runs_by_id.pop(eff_run_id, None)
                        self._sync_global_status_locked("idle")
                        self._last_summary = final_chat
                    self._set_node_status(orig_root_id, "done", "Đã trả lời trực tiếp", wf=orig_wf)
                    self._append_timeline("chat_reply", "Node Đầu vào trả lời trực tiếp", final_chat)
                    self._bump()
                    if final_chat:
                        self._speak(_short_preview(final_chat, 260), True)
                    return

                if root_action == "undo_graph":
                    u_res = self.undo_last_graph_op(wf["id"])
                    u_reply = (
                        chat_reply or f"Tôi đã hoàn tác sơ đồ {wf['name']} về mốc trước khi chỉnh sửa rồi."
                        if u_res.get("ok")
                        else str(u_res.get("error") or self._t("no_graph_undo_snap"))
                    )
                    _commit_root_reply(u_reply)
                    with self._lock:
                        self._unmark_active_locked(orig_root_id, wf=orig_wf, run_id=eff_run_id)
                        self._active_runs_by_id.pop(eff_run_id, None)
                        self._sync_global_status_locked("idle")
                        self._last_summary = u_reply
                    self._set_node_status(orig_root_id, "done", "Đã hoàn tác sơ đồ" if u_res.get("ok") else "Không có mốc hoàn tác", wf=orig_wf)
                    self._bump()
                    self._speak(_short_preview(u_reply, 220), True)
                    return

                if root_action == "build_graph":
                    touched_ids: set[str] = set()
                    wf, op_sum = self._apply_root_graph_op(
                        wf,
                        root_res.get("workflow_op") or {},
                        save_snapshot=True,
                        touched_out=touched_ids,
                    )
                    # Re-resolve root_node in case a brand new workflow was created
                    root_node = next((n for n in wf["nodes"] if n["type"] == "trigger"), root_node)
                    op_items = [x.strip() for x in str(op_sum or "").splitlines() if x.strip()]
                    base_reply = chat_reply or (
                        f"Tôi đã cập nhật sơ đồ Node cho Workflow {wf['name']}."
                        if op_items
                        else "Tôi đã cập nhật sơ đồ Node xong."
                    )
                    if touched_ids and not _is_cancelled():
                        wf, base_reply, op_items = self._self_review_root_graph(
                            root_node, user_text, wf, touched_ids, base_reply, op_items
                        )
                    if op_items:
                        bullets = "\n".join(f"• {it}" for it in op_items[:16])
                        final_reply = f"{base_reply}\n\nCấu trúc đã dựng & hậu kiểm:\n{bullets}"
                    else:
                        final_reply = base_reply

                    if wf["id"] != orig_wf["id"]:
                        # Finalize original workflow's placeholder cleanly and mirror clean Q&A into the new workflow
                        if ph_msg_id:
                            self._replace_node_msg(
                                orig_root_id,
                                ph_msg_id,
                                f"Tôi đã tạo Workflow mới \"{wf['name']}\" và chuyển sang đó rồi.",
                                finish_streaming=True,
                                wf=orig_wf,
                            )
                        self._append_node_msg(root_node["id"], "user", user_text, wf=wf)
                        self._append_node_msg(root_node["id"], "assistant", final_reply, wf=wf)
                    else:
                        _commit_root_reply(final_reply, target_wf=wf, target_root_id=root_node["id"])

                    self._append_timeline("build_graph", "Hey Dani tự dựng Node & Rule", final_reply)
                    if not root_res.get("run_after"):
                        with self._lock:
                            self._unmark_active_locked(orig_root_id, wf=orig_wf, run_id=eff_run_id)
                            self._unmark_active_locked(root_node["id"], wf=wf, run_id=eff_run_id)
                            self._active_runs_by_id.pop(eff_run_id, None)
                            self._sync_global_status_locked("idle")
                            self._last_summary = final_reply
                        self._set_node_status(root_node["id"], "done", "Đã dựng Node & Rule (sẵn sàng chạy)", wf=wf)
                        self._bump()
                        self._speak(_short_preview(base_reply, 260), True)
                        return
                    self._speak(_short_preview(base_reply, 200) + " Đang bắt đầu chạy luôn.", True)
                elif root_action == "resume":
                    req_sn = [x for x in (root_res.get("start_nodes") or []) if self._find_node(x, wf)]
                    if not req_sn:
                        with self._lock:
                            _, req_sn, _ = self._compute_resume_frontier_locked(wf)
                    if req_sn:
                        eff_resume_ids = req_sn
                        extra_note = user_text
                        if wf.get("last_task_brief"):
                            task_brief = str(wf["last_task_brief"])
                        titles_str = ", ".join((self._find_node(x, wf) or {}).get("title", x) for x in eff_resume_ids)
                        res_note = chat_reply or f"Tôi sẽ chạy tiếp từ {titles_str} và giữ nguyên kết quả các Node đã xong để tiết kiệm token."
                        _commit_root_reply(res_note, target_wf=wf, target_root_id=root_node["id"])
                    else:
                        dispatch_note = chat_reply or f"Tôi đã tiếp nhận nhiệm vụ và chuyển luồng sang các Node phía dưới:\n• {_short_preview(task_brief, 240)}"
                        _commit_root_reply(dispatch_note, target_wf=wf, target_root_id=root_node["id"])
                else:
                    dispatch_note = chat_reply or f"Tôi đã tiếp nhận nhiệm vụ và chuyển luồng sang các Node phía dưới:\n• {_short_preview(task_brief, 240)}"
                    _commit_root_reply(dispatch_note, target_wf=wf, target_root_id=root_node["id"])

                self._set_node_status(root_node["id"], "done", "Đã chốt nhiệm vụ & đẩy luồng", wf=wf)
                with self._lock:
                    self._unmark_active_locked(orig_root_id, wf=orig_wf, run_id=eff_run_id)
                    self._unmark_active_locked(root_node["id"], wf=wf, run_id=eff_run_id)
                    if not eff_resume_ids:
                        wf["last_task_brief"] = task_brief[:3000]
                        for n in wf["nodes"]:
                            if n["id"] != root_node["id"]:
                                n["status"] = "idle"
                                n["status_text"] = "Đang chờ..."
                        self._save_workflows()

            # Optional Git Checkpoint
            if wf.get("git_checkpoint"):
                cp = create_git_checkpoint(cwd)
                with self._lock:
                    self._checkpoint = cp
                if cp.get("supported"):
                    self._append_timeline(
                        "git_checkpoint",
                        "Chốt an toàn Git Checkpoint",
                        f"Nhánh `{cp.get('branch')}` · Commit `{str(cp.get('head_sha') or '')[:7]}`.",
                    )

            # Auto-heal & auto-wire any `review` nodes' `reject` loopback edges before graph execution
            pre_wired_review = False
            with self._lock:
                for n_chk in list(wf["nodes"]):
                    if n_chk.get("type") == "review" and n_chk.get("enabled", True):
                        if self._ensure_review_reject_wire_locked(wf, n_chk):
                            pre_wired_review = True
                if pre_wired_review:
                    wf["updated_ts"] = round(time.time(), 3)
                    self._save_workflows()
            if pre_wired_review:
                self._bump()

            # Build adjacency structures (supporting Selective Branch Routing to avoid running unrelated lanes!)
            all_enabled_by_id = {n["id"]: n for n in wf["nodes"] if n.get("enabled", True)}
            allowed_ids: set[str]
            virtual_root_edges: list[dict[str, str]] = []
            if routed_targets and not eff_resume_ids:
                allowed_ids, virtual_root_edges = self._compute_selective_subgraph(
                    wf, root_node["id"], routed_targets
                )
                with self._lock:
                    for n_item in wf["nodes"]:
                        if n_item["id"] == root_node["id"]:
                            continue
                        if not n_item.get("enabled", True):
                            n_item["status"] = "idle"
                            n_item["status_text"] = "Đã tắt nhánh này"
                        elif n_item["id"] not in allowed_ids:
                            n_item["status"] = "idle"
                            n_item["status_text"] = "Bỏ qua (ngoài phạm vi lệnh)"
                routed_names = [
                    all_enabled_by_id[tid]["title"]
                    for tid in routed_targets
                    if tid in all_enabled_by_id
                ]
                if routed_names:
                    self._append_timeline(
                        "handoff",
                        f"Định tuyến chọn lọc ({len(allowed_ids) - 1} Node)",
                        "Chỉ chạy các nhánh trong phạm vi lệnh: " + ", ".join(routed_names[:8]),
                    )
            else:
                allowed_ids = set(all_enabled_by_id.keys())
                with self._lock:
                    for n_item in wf["nodes"]:
                        if not n_item.get("enabled", True) and n_item["id"] != root_node["id"]:
                            n_item["status"] = "idle"
                            n_item["status_text"] = "Đã tắt nhánh này"

            # Restrict active graph strictly to nodes reachable forward from this run's entry point(s)
            entry_seeds = [sid for sid in eff_resume_ids if sid in all_enabled_by_id] if eff_resume_ids else [root_node["id"]]
            if entry_seeds:
                reach_edges = [e for e in wf["edges"] if e.get("from_port") != "reject"] + list(virtual_root_edges)
                reach_map: dict[str, list[str]] = collections.defaultdict(list)
                for re_e in reach_edges:
                    if re_e["from_node"] in all_enabled_by_id and re_e["to_node"] in all_enabled_by_id:
                        reach_map[re_e["from_node"]].append(re_e["to_node"])
                reachable_ids: set[str] = set(entry_seeds)
                rq = collections.deque(entry_seeds)
                while rq:
                    cur_r = rq.popleft()
                    for nxt_r in reach_map.get(cur_r) or []:
                        if nxt_r not in reachable_ids:
                            reachable_ids.add(nxt_r)
                            rq.append(nxt_r)
                if eff_resume_ids:
                    reachable_ids.add(root_node["id"])
                    # Keep QA reject-loop targets reachable so a resumed Review node can still loop back if NEEDS_FIX!
                    for re_rej in wf["edges"]:
                        if (
                            re_rej.get("from_port") == "reject"
                            and re_rej["from_node"] in reachable_ids
                            and re_rej["to_node"] in all_enabled_by_id
                        ):
                            reachable_ids.add(re_rej["to_node"])
                allowed_ids &= reachable_ids

            nodes_by_id = {nid: n for nid, n in all_enabled_by_id.items() if nid in allowed_ids}
            edges_list = [e for e in wf["edges"] if e["from_node"] in nodes_by_id and e["to_node"] in nodes_by_id]
            if virtual_root_edges:
                edges_list.extend(virtual_root_edges)

            # Identify review loop edges (`from_port == "reject"`) separately from forward DAG edges
            forward_edges = [e for e in edges_list if e.get("from_port") != "reject"]
            reject_edges = [e for e in edges_list if e.get("from_port") == "reject"]

            # Track outputs, media attachments, completed/executed/skipped join barrier & loop counters
            node_outputs: dict[str, str] = {root_node["id"]: task_brief}
            node_media: dict[str, list[dict[str, str]]] = {}
            completed_nodes: set[str] = {root_node["id"]}
            executed_nodes: set[str] = set()
            skipped_nodes: set[str] = set()
            if eff_resume_ids:
                for n_prev in wf["nodes"]:
                    pid = n_prev["id"]
                    if pid == root_node["id"] or pid in eff_resume_ids:
                        continue
                    if n_prev.get("status") == "done" and (n_prev.get("type") != "review" or self._is_review_node_passed(n_prev)):
                        completed_nodes.add(pid)
                    cached_out = str(n_prev.get("last_output") or "").strip()
                    if not cached_out:
                        for m in reversed(n_prev.get("messages") or []):
                            if m.get("role") == "assistant" and str(m.get("text") or "").strip():
                                cached_out = str(m["text"]).strip()[:5000]
                                break
                    if cached_out:
                        node_outputs[pid] = cached_out
                    cached_med = [dict(x) for x in (n_prev.get("last_media") or []) if isinstance(x, dict)]
                    if not cached_med:
                        for m in reversed(n_prev.get("messages") or []):
                            if isinstance(m.get("media"), list) and m["media"]:
                                cached_med = [dict(x) for x in m["media"] if isinstance(x, dict)]
                                break
                    if cached_med:
                        node_media[pid] = cached_med

            def _save_node_checkpoint(n_obj: dict[str, Any], out_text: str, media_items: list[dict[str, str]] | None = None) -> None:
                with self._lock:
                    n_obj["last_output"] = str(out_text or "")[:6000]
                    if media_items is not None:
                        n_obj["last_media"] = [dict(x) for x in media_items[:12] if isinstance(x, dict)]
                    n_obj["rolling_context"] = compact_rolling_context(
                        str(n_obj.get("rolling_context") or ""),
                        str(out_text or ""),
                        node_id=str(n_obj.get("id") or ""),
                        max_tokens=DEFAULT_ROLLING_CONTEXT_MAX_TOKENS,
                    )
                    self._save_workflows()
            loop_count_by_review: dict[str, int] = {}
            round1_checklist_by_review: dict[str, str] = {}
            pending_learned_rules: dict[str, list[str]] = collections.defaultdict(list)
            last_review_sig: dict[str, str] = {}
            last_round_changed_by_review: dict[str, list[str]] = {}
            final_outputs: list[str] = []
            final_media: list[dict[str, str]] = []
            run_errors: list[str] = []
            error_supervisor_emitted_ids: set[str] = set()
            exec_lock = threading.Lock()

            def _merge_media_lists(*lists: list[dict[str, str]]) -> list[dict[str, str]]:
                seen_fn: set[str] = set()
                out_m: list[dict[str, str]] = []
                for lst in lists:
                    for item in lst or []:
                        fn = str(item.get("filename") or item.get("url") or "").strip()
                        if fn and fn not in seen_fn:
                            seen_fn.add(fn)
                            out_m.append(dict(item))
                return out_m

            def _cascade_skip_locked(initial_ids: list[str]) -> list[str]:
                """Mark skipped nodes and cascade to downstream nodes whose ALL active forward parents are skipped."""
                newly_skipped: list[str] = []
                skip_q = collections.deque(initial_ids)
                while skip_q:
                    sk_id = skip_q.popleft()
                    if sk_id in skipped_nodes:
                        continue
                    skipped_nodes.add(sk_id)
                    newly_skipped.append(sk_id)
                    for fe in forward_edges:
                        if fe["from_node"] == sk_id:
                            cand = fe["to_node"]
                            if cand in skipped_nodes or cand in completed_nodes:
                                continue
                            cand_parents = {
                                pe["from_node"]
                                for pe in forward_edges
                                if pe["to_node"] == cand and nodes_by_id.get(pe["from_node"], {}).get("type") != "tool"
                            }
                            if cand_parents and cand_parents.issubset(skipped_nodes):
                                skip_q.append(cand)
                return newly_skipped

            def _incoming_forward(nid: str) -> list[dict[str, str]]:
                return [e for e in forward_edges if e["to_node"] == nid]

            def _attached_tool_edges(nid: str) -> list[dict[str, str]]:
                return [
                    e for e in edges_list
                    if e["from_node"] == nid and nodes_by_id.get(e["to_node"], {}).get("type") == "tool"
                ]

            def _outgoing_for_port(nid: str, port: str) -> list[dict[str, str]]:
                return [
                    e for e in edges_list
                    if e["from_node"] == nid
                    and e.get("from_port", "out") == port
                    and nodes_by_id.get(e["to_node"], {}).get("type") != "tool"
                ]

            def _build_attached_tools_block(att_edges: list[dict[str, str]]) -> str:
                if not att_edges:
                    return ""
                lines = []
                for ae in att_edges:
                    tn = nodes_by_id.get(ae["to_node"])
                    if not tn:
                        continue
                    t_tag = str(tn.get("branch_tag") or "TOOL").strip()
                    t_desc = str(tn.get("system_prompt") or tn.get("status_text") or "").strip()
                    lines.append(f"- [{t_tag}] {tn['title']} (`{tn['id']}`): {t_desc}")
                if not lines:
                    return ""
                return (
                    "\n\n=== CÔNG CỤ & MCP ĐƯỢC GẮN TRỰC TIẾP CHO NODE NÀY (BẮT BUỘC DÙNG ĐÚNG) ===\n"
                    + "\n".join(lines)
                    + "\nSau khi chạy xong, hãy nêu rõ tên từng công cụ/MCP đã thực sự gọi (vd: `TOOLS_USED: <tên/id>`)."
                )

            def _audit_attached_tools(src_node: dict[str, Any], att_edges: list[dict[str, str]], out_text: str) -> None:
                if not att_edges:
                    return
                haystack = str(out_text or "").lower()
                for m in (src_node.get("messages") or [])[-8:]:
                    haystack += "\n" + str(m.get("text") or "").lower()
                for ae in att_edges:
                    tid = ae["to_node"]
                    tn = nodes_by_id.get(tid)
                    if not tn:
                        continue
                    keywords = [str(k).strip().lower() for k in (tn.get("tool_match") or []) if str(k).strip()]
                    keywords.append(tid.lower())
                    title_clean = str(tn.get("title") or "").strip().lower()
                    if title_clean:
                        keywords.append(title_clean)
                    hits = []
                    seen_k: set[str] = set()
                    for kw in keywords:
                        if kw and kw not in seen_k and kw in haystack:
                            seen_k.add(kw)
                            hits.append(kw)
                    if hits:
                        hit_str = ", ".join(hits[:5])
                        self._set_node_status(tid, "done", f"Đã dùng bởi {src_node['title']} ({len(hits)} dấu vết)", wf=wf)
                        self._append_node_msg(
                            tid,
                            "system",
                            f"Xác nhận `{src_node['title']}` ĐÃ SỬ DỤNG công cụ này (khớp dấu vết: {hit_str}).",
                            wf=wf,
                        )
                    else:
                        self._set_node_status(tid, "idle", f"Chưa thấy gọi bởi {src_node['title']}", wf=wf)
                        self._append_node_msg(
                            tid,
                            "system",
                            f"Đã gắn cho `{src_node['title']}` nhưng chưa phát hiện dấu vết gọi trực tiếp trong kết quả.",
                            wf=wf,
                        )

            def _ensure_runtime_output_edge(src_node: dict[str, Any]) -> list[dict[str, str]]:
                """Dynamically ensure an image-producing node has an edge to an Output node during execution."""
                with self._lock:
                    new_edge = self._ensure_image_output_wire_locked(wf, src_node)
                    if new_edge is not None:
                        wf["updated_ts"] = round(time.time(), 3)
                        self._save_workflows()
                        out_n = self._find_node(new_edge["to_node"], wf)
                        if out_n:
                            nodes_by_id[out_n["id"]] = out_n
                        edges_list.append(new_edge)
                        forward_edges.append(new_edge)
                if new_edge is not None:
                    self._bump()
                    return [new_edge]
                return []

            def _ensure_runtime_review_reject_edges(rev_node: dict[str, Any]) -> list[dict[str, str]]:
                """Dynamically auto-wire a review node's `reject` loopback edge if missing during execution."""
                added: list[dict[str, str]] = []
                with self._lock:
                    changed = self._ensure_review_reject_wire_locked(wf, rev_node)
                    if changed:
                        wf["updated_ts"] = round(time.time(), 3)
                        self._save_workflows()
                        seen_eids = {e["id"] for e in edges_list}
                        for ce in changed:
                            if ce["id"] not in seen_eids and ce["from_node"] in nodes_by_id and ce["to_node"] in nodes_by_id:
                                edges_list.append(ce)
                                seen_eids.add(ce["id"])
                                if ce.get("from_port") == "reject":
                                    reject_edges.append(ce)
                                else:
                                    forward_edges.append(ce)
                    added = [e for e in edges_list if e["from_node"] == rev_node["id"] and e.get("from_port") == "reject"]
                if changed:
                    self._bump()
                return added

            # Event-Driven Rolling DAG executor:
            # Each branch advances Lead -> Specialist -> QA -> Build -> Publish immediately upon completing its own
            # direct active upstream dependencies; only convergence/join nodes wait for all active upstream branches.
            def _run_rolling_dag(initial_edges: list[dict[str, str]], initial_force_ready: bool = False) -> None:
                if not initial_edges or _is_cancelled():
                    return

                def _active_forward_parents(nid: str) -> set[str]:
                    return {
                        e["from_node"]
                        for e in forward_edges
                        if e["to_node"] == nid and nodes_by_id.get(e["from_node"], {}).get("type") != "tool"
                    }

                def _downstream_non_tool_nodes(start_nid: str) -> set[str]:
                    out_set: set[str] = set()
                    dq = collections.deque([start_nid])
                    while dq:
                        cur_n = dq.popleft()
                        for fe in forward_edges:
                            if fe["from_node"] == cur_n:
                                nxt_n = fe["to_node"]
                                if nxt_n not in out_set and nodes_by_id.get(nxt_n, {}).get("type") != "tool":
                                    out_set.add(nxt_n)
                                    dq.append(nxt_n)
                    return out_set

                def _nodes_between_for_reject(target_ids: list[str], review_nid: str) -> set[str]:
                    fwd_reach: set[str] = set(target_ids)
                    fq = collections.deque(target_ids)
                    while fq:
                        c = fq.popleft()
                        for fe in forward_edges:
                            if fe["from_node"] == c and fe["to_node"] not in fwd_reach:
                                fwd_reach.add(fe["to_node"])
                                fq.append(fe["to_node"])
                    bwd_reach: set[str] = {review_nid}
                    bq = collections.deque([review_nid])
                    while bq:
                        c = bq.popleft()
                        for fe in forward_edges:
                            if fe["to_node"] == c and fe["from_node"] not in bwd_reach:
                                bwd_reach.add(fe["from_node"])
                                bq.append(fe["from_node"])
                    return (fwd_reach & bwd_reach) | set(target_ids) | {review_nid}

                def _maybe_flush_completed_branch_learnings(force_completed_reviews: bool = False) -> None:
                    to_flush: list[tuple[str, list[str]]] = []
                    with exec_lock:
                        resolved_snap = set(completed_nodes) | set(skipped_nodes)
                        for rev_id in list(pending_learned_rules.keys()):
                            if rev_id not in completed_nodes:
                                continue
                            if not force_completed_reviews:
                                ds_nodes = _downstream_non_tool_nodes(rev_id)
                                if ds_nodes and not ds_nodes.issubset(resolved_snap):
                                    continue
                            rules_buf = pending_learned_rules.pop(rev_id, [])
                            if rules_buf:
                                to_flush.append((rev_id, rules_buf))
                    for rev_id, rules_buf in to_flush:
                        rev_node_obj = nodes_by_id.get(rev_id) or all_enabled_by_id.get(rev_id)
                        if rev_node_obj is not None:
                            self._flush_qa_learned_rules(rev_node_obj, rules_buf)

                def _exec_single(
                    nid: str,
                    trigger_edges: list[dict[str, str]],
                    loop_feedback: str = "",
                    loop_num: int = 1,
                    reject_round: int = 0,
                ) -> dict[str, Any]:
                    sub_tok = ACP_REQ_WORKFLOW_ID.set(wf["id"])
                    sub_rid_tok = ACP_REQ_RUN_ID.set(eff_run_id)
                    sub_ce_tok = ACP_REQ_CANCEL_EVT.set(cancel_evt)
                    exec_result: dict[str, Any] = {
                        "nid": nid,
                        "next_edges": [],
                        "reject_jobs": [],
                        "branch_loop": max(1, int(loop_num or 1)),
                    }
                    try:
                        node = nodes_by_id.get(nid)
                        if not node or _is_cancelled() or node.get("type") == "tool":
                            return exec_result
                        if not loop_feedback:
                            with exec_lock:
                                if nid in skipped_nodes:
                                    return exec_result
                        with exec_lock:
                            executed_nodes.add(nid)
                            rev_seen_loops = loop_count_by_review.get(nid, 0)
                        eff_cwd = self._resolve_node_cwd(node, wf)
                        base_tool_id = str(node.get("tool_id") or "").strip()
                        base_model_id, _ts_routed = self._resolve_effective_model(node, wf)
                        ntype_eff = str(node.get("type") or "agent").strip().lower()
                        if ntype_eff == "review":
                            cur_node_loop = rev_seen_loops + 1
                        elif loop_feedback:
                            cur_node_loop = max(2, int(loop_num or 2))
                        else:
                            cur_node_loop = max(1, int(loop_num or 1))
                        cur_reject_round = (
                            max(1, int(reject_round or (cur_node_loop - 1)))
                            if loop_feedback
                            else 0
                        )
                        exec_result["branch_loop"] = cur_node_loop
                        esc_info = resolve_escalated_model(
                            node,
                            wf,
                            base_tool_id=base_tool_id,
                            base_model_id=base_model_id,
                            loop_num=cur_node_loop,
                        )
                        eff_tool_id = str(esc_info.get("tool_id") or base_tool_id)
                        eff_model_id = str(esc_info.get("model_id") or base_model_id)
                        if esc_info.get("escalated"):
                            self._append_timeline(
                                "system",
                                f"Auto-Escalate · {node['title']}",
                                f"Loop {cur_node_loop}: escalated {esc_info.get('from_model') or 'default'} -> {eff_model_id} (step {esc_info.get('step')}/{esc_info.get('chain_len')}).",
                            )
                        att_tool_edges = _attached_tool_edges(nid)
                        att_tool_ids = [ae["to_node"] for ae in att_tool_edges]
                        att_edge_ids = [ae["id"] for ae in att_tool_edges]
                        edge_ids = [e["id"] for e in trigger_edges]
                        with self._lock:
                            self._mark_active_locked(nid, edge_ids=edge_ids + att_edge_ids, wf=wf, run_id=eff_run_id)
                            for tid_a in att_tool_ids:
                                self._mark_active_locked(tid_a, wf=wf, run_id=eff_run_id)
                        for tid_a in att_tool_ids:
                            self._set_node_status(tid_a, "running", f"Đang cung cấp cho {node['title']}", wf=wf)
                        self._bump()

                        try:
                            # Assemble compact Handoff Pack + Media Attachments from all available incoming nodes
                            in_parts: list[str] = []
                            in_media_lists: list[list[dict[str, str]]] = []
                            in_edges = _incoming_forward(nid) or trigger_edges
                            if nid in eff_resume_ids and not loop_feedback:
                                # Include cached outputs from ALL enabled upstream parents even when resumed mid-graph
                                seen_src = {ie["from_node"] for ie in in_edges}
                                in_edges = list(in_edges)
                                for we in wf.get("edges") or []:
                                    if (
                                        we.get("to_node") == nid
                                        and we.get("from_port") != "reject"
                                        and we["from_node"] not in seen_src
                                        and we["from_node"] in all_enabled_by_id
                                    ):
                                        in_edges.append(we)
                                        seen_src.add(we["from_node"])
                            per_src_cap = ACP_HANDOFF_MULTI_CAP if len(in_edges) > 1 else ACP_HANDOFF_SINGLE_CAP
                            wf_proto = normalize_internal_protocol(wf.get("internal_protocol"), DEFAULT_INTERNAL_PROTOCOL)
                            ntype_cur = str(node.get("type") or "agent").strip().lower()
                            in_parts_by_src: dict[str, str] = {}
                            with exec_lock:
                                for ie in in_edges:
                                    src_id = ie["from_node"]
                                    if src_id in node_outputs and node_outputs[src_id]:
                                        src_node_obj = nodes_by_id.get(src_id) or all_enabled_by_id.get(src_id) or {}
                                        src_title = src_node_obj.get("title", src_id)
                                        src_type = str(src_node_obj.get("type") or "agent").strip().lower()
                                        compact_out = _extract_compact_handoff(node_outputs[src_id], per_src_cap)
                                        if ntype_cur in ("trigger", "output") or src_type == "trigger" or wf_proto == "standard":
                                            part_txt = f"[{src_title} (`{src_id}`)]:\n{compact_out}"
                                        else:
                                            part_txt = encode_internal_handoff(
                                                {
                                                    "src": src_id,
                                                    "src_title": src_title,
                                                    "dst": nid,
                                                    "loop": cur_node_loop,
                                                    "files": extract_changed_files_from_text(compact_out),
                                                    "body": compact_out,
                                                },
                                                protocol=wf_proto,
                                                source_node_type=src_type,
                                                target_node_type=ntype_cur,
                                            )
                                        in_parts.append(part_txt)
                                        in_parts_by_src[src_id] = part_txt
                                    if src_id in node_media and node_media[src_id]:
                                        in_media_lists.append(node_media[src_id])
                            combined_media = _merge_media_lists(*in_media_lists)[-ACP_MAX_FORWARD_MEDIA:]
                            combined_in = "\n\n---\n\n".join(in_parts) if in_parts else task_brief
                            if node.get("cwd") or node.get("branch_tag"):
                                scope_lbl = str(node.get("branch_tag") or node["title"]).strip()
                                combined_in = (
                                    f"[NHÁNH MÃ NGUỒN]: {scope_lbl}\n"
                                    f"[THƯ MỤC LÀM VIỆC CỦA NODE]: {eff_cwd}\n\n"
                                    + combined_in
                                )
                            if extra_note and nid in eff_resume_ids and not loop_feedback:
                                combined_in = f"=== YÊU CẦU CHẠY TIẾP ===\n{extra_note}\n\n=== NGỮ CẢNH PHÍA TRƯỚC ===\n{combined_in}"
                            node_will_compact = int(node.get("tokens_used", 0)) >= ACP_COMPACT_TOKEN_THRESHOLD
                            node_is_warm = self._is_warm_seeded_client(nid) and not node_will_compact
                            lane_id = self._lane_cache.resolve_lane_id(wf, nid, eff_cwd)
                            if loop_feedback:
                                delta_loop_diff = ""
                                if wf.get("git_checkpoint") and cur_node_loop >= 2:
                                    _, delta_loop_diff = collect_git_diff_bundle(eff_cwd)
                                delta_handoff_txt = build_delta_diff_handoff(
                                    loop_feedback[:4200],
                                    loop_num=cur_node_loop,
                                    git_diff=delta_loop_diff,
                                    protocol=wf_proto,
                                )
                                if node_is_warm:
                                    combined_in = (
                                        f"=== YÊU CẦU VÁ LỖI TỪ BƯỚC KIỂM DUYỆT (VÒNG {cur_reject_round}/{loop_cap_lbl}) ===\n"
                                        f"{delta_handoff_txt}\n\n"
                                        f"(Phiên làm việc vẫn giữ ngữ cảnh dự án tại `{eff_cwd}`. Tập trung sửa dứt điểm các lỗi trên; "
                                        f"kết thúc bằng khối `=== HANDOFF ===` gồm FILES_CHANGED, SUMMARY, TESTS_RUN, SHOTS <= 1200 ký tự.)"
                                    )
                                else:
                                    combined_in = (
                                        f"=== YÊU CẦU VÁ LỖI TỪ BƯỚC KIỂM DUYỆT (VÒNG {cur_reject_round}/{loop_cap_lbl}) ===\n"
                                        f"{delta_handoff_txt}\n\n"
                                        f"=== NGỮ CẢNH ĐẦU VÀO ===\n{combined_in[:2200]}\n\n"
                                        "(Kết thúc bằng khối `=== HANDOFF ===` gồm FILES_CHANGED, SUMMARY, TESTS_RUN, SHOTS <= 1200 ký tự.)"
                                    )

                            ntype = node["type"]
                            handoff_lbl = f"Hồ sơ bàn giao -> {node['title']}"

                            # Handle Node Types
                            if ntype == "timer":
                                self._execute_timer_node(
                                    nid=nid,
                                    node=node,
                                    wf=wf,
                                    eff_run_id=eff_run_id,
                                    combined_in=combined_in,
                                    combined_media=combined_media,
                                    handoff_lbl=handoff_lbl,
                                    cancel_evt=cancel_evt,
                                    is_cancelled=_is_cancelled,
                                    exec_lock=exec_lock,
                                    executed_timer_ids=executed_timer_ids,
                                    node_outputs=node_outputs,
                                    node_media=node_media,
                                    completed_nodes=completed_nodes,
                                    final_outputs=final_outputs,
                                    outgoing_for_port=_outgoing_for_port,
                                    save_node_checkpoint=_save_node_checkpoint,
                                    exec_result=exec_result,
                                )

                            elif ntype == "gate":
                                self._append_node_msg(nid, "handoff", _short_preview(combined_in, 500), media=combined_media, meta={"handoff_label": handoff_lbl}, wf=wf)
                                ok_gate, user_note = self._wait_human_gate(
                                    node,
                                    combined_in,
                                    wf=wf,
                                    media=combined_media,
                                    run_id=eff_run_id,
                                )
                                if not ok_gate:
                                    if user_note:
                                        self._append_node_msg(nid, "system", f"Chốt duyệt bị từ chối: {user_note}", wf=wf)
                                    parallel_gates = [
                                        tid_g for tid_g, n_g in nodes_by_id.items()
                                        if n_g.get("type") == "gate" and tid_g not in skipped_nodes
                                    ]
                                    if len(parallel_gates) > 1 and not _is_cancelled():
                                        self._set_node_status(nid, "stopped", "Đã bỏ qua nhánh này", wf=wf)
                                        with exec_lock:
                                            cascaded = _cascade_skip_locked([nid])
                                        for c_sk in cascaded:
                                            if c_sk != nid:
                                                self._set_node_status(c_sk, "idle", "Bỏ qua (nhánh duyệt tay không chọn)", wf=wf)
                                        self._append_timeline("handoff", f"Bỏ qua nhánh · {node['title']}", "Người dùng không duyệt nhánh này; các nhánh được duyệt khác vẫn tiếp tục.")
                                        return exec_result
                                    raise InterruptedError(f"Đã dừng tại chốt duyệt {node['title']}.")
                                out_txt = combined_in + (f"\n\n[Ghi chú duyệt]: {user_note}" if user_note else "")
                                self._set_node_status(nid, "done", "Đã duyệt tiếp tục", wf=wf)
                                with exec_lock:
                                    node_outputs[nid] = out_txt
                                    completed_nodes.add(nid)
                                    if combined_media:
                                        node_media[nid] = combined_media
                                exec_result["next_edges"].extend(_outgoing_for_port(nid, "out"))

                            elif ntype == "output":
                                self._append_node_msg(nid, "handoff", combined_in, media=combined_media, meta={"handoff_label": "Gom kết quả cuối"}, wf=wf)
                                out_status = f"Đã tổng hợp ({len(combined_media)} ảnh)" if combined_media else "Đã tổng hợp đầu ra"
                                self._set_node_status(nid, "done", out_status, wf=wf)
                                with exec_lock:
                                    node_outputs[nid] = combined_in
                                    completed_nodes.add(nid)
                                    if combined_media:
                                        node_media[nid] = combined_media
                                        final_media[:] = _merge_media_lists(final_media, combined_media)[-ACP_MAX_FINAL_MEDIA:]
                                    final_outputs.append(combined_in)
                                self._emit_supervisor_event(
                                    "on_output",
                                    wf,
                                    {
                                        "run_id": eff_run_id,
                                        "node_id": nid,
                                        "node": node,
                                        "summary": combined_in,
                                        "media": list(combined_media),
                                        "extra_note": out_status,
                                    },
                                    run_id=eff_run_id,
                                )

                            elif ntype == "review":
                                stat_txt, raw_diff_txt = collect_git_diff_bundle(eff_cwd) if wf.get("git_checkpoint") else ("", "")
                                diff_cap = 4000 if (node_is_warm and loop_count_by_review.get(nid, 0) >= 1) else 8000
                                diff_txt = (raw_diff_txt[:diff_cap] + "\n... [cắt gọn diff để tiết kiệm token — dùng read_file nếu cần xem chi tiết]") if len(raw_diff_txt) > diff_cap else raw_diff_txt
                                upstream_media_paths = [
                                    str(m.get("local_path") or "").strip()
                                    for m in combined_media[-ACP_MAX_FORWARD_MEDIA:]
                                    if str(m.get("local_path") or "").strip()
                                ]
                                media_block = ""
                                if upstream_media_paths:
                                    media_lines = "\n".join(f"- {p}" for p in upstream_media_paths)
                                    media_block = (
                                        "Ảnh / tài nguyên đồ họa đầu vào BẮT BUỘC mở xem trực tiếp bằng `read_file`:\n"
                                        f"{media_lines}\n\n"
                                    )
                                qa_shot_dir = os.path.join(eff_cwd, "qa_screenshots")
                                cand_rej_edges = _outgoing_for_port(nid, "reject")
                                with exec_lock:
                                    skip_snap_rev = set(skipped_nodes)
                                cand_ids_ordered: list[str] = []
                                for ce in cand_rej_edges:
                                    cid_r = ce["to_node"]
                                    if cid_r not in skip_snap_rev and cid_r not in cand_ids_ordered:
                                        cand_ids_ordered.append(cid_r)
                                if not cand_ids_ordered:
                                    for ie in in_edges:
                                        cid_r = ie["from_node"]
                                        if cid_r not in skip_snap_rev and cid_r not in cand_ids_ordered:
                                            cand_ids_ordered.append(cid_r)
                                rej_candidates_block = ""
                                if cand_ids_ordered:
                                    cand_lines = [
                                        f"- `{cid_r}` ({(nodes_by_id.get(cid_r) or all_enabled_by_id.get(cid_r) or {}).get('title', cid_r)})"
                                        for cid_r in cand_ids_ordered
                                    ]
                                    rej_candidates_block = (
                                        "Danh sách Node thực thi đầu vào (dùng ID chính xác cho dòng `REJECT_TARGETS:` khi đánh rớt):\n"
                                        + "\n".join(cand_lines)
                                        + "\n\n"
                                    )
                                with exec_lock:
                                    prev_rev_loops = loop_count_by_review.get(nid, 0)
                                    prev_changed_ids = list(last_round_changed_by_review.get(nid) or [])
                                    locked_r1_checklist = round1_checklist_by_review.get(nid, "")
                                delta_parts = [in_parts_by_src[cid_c] for cid_c in prev_changed_ids if cid_c in in_parts_by_src]
                                delta_body = "\n\n---\n\n".join(delta_parts) if delta_parts else combined_in
                                rev_prompt_final, qa_is_delta = self._build_qa_review_prompt(
                                    task_brief=task_brief,
                                    combined_in=combined_in,
                                    delta_body=delta_body,
                                    media_block=media_block,
                                    stat_txt=stat_txt,
                                    diff_txt=diff_txt,
                                    qa_shot_dir=qa_shot_dir,
                                    rej_candidates_block=rej_candidates_block,
                                    attached_tools_block=_build_attached_tools_block(att_tool_edges),
                                    prev_rev_loops=prev_rev_loops,
                                    max_loops=max_loops,
                                    node_is_warm=node_is_warm,
                                    round1_checklist=locked_r1_checklist,
                                )
                                rev_mode = str(node.get("acp_mode") or "default").strip()
                                if rev_mode == "plan":
                                    # Visual verification requires executing preview server & screenshot capture commands
                                    rev_mode = "default"
                                # QA stays 100% independent of Specialist self-reports: receives Tier 1 (disk Repo Map) + Tier 2 (Lead Contract) ONLY!
                                qa_shared_prefix = (
                                    ""
                                    if node_is_warm
                                    else self._lane_cache.render_shared_prefix(
                                        lane_id,
                                        eff_cwd,
                                        include_contract=True,
                                        include_handoffs=False,
                                        exclude_node_id=nid,
                                    )
                                )
                                # Pre-Flight Script Gate (0 AI tokens, 2-5s deterministic checks before invoking QA AI)
                                pf_checks = normalize_preflight_checks(node.get("preflight_checks") or wf.get("preflight_checks") or [])
                                pf_short_circuit = False
                                rev_txt = ""
                                rev_own_media: list[dict[str, str]] = []
                                if pf_checks:
                                    self._set_node_status(nid, "running", "Running Pre-Flight Gate (0 tokens)...", wf=wf)
                                    pf_changed = extract_changed_files_from_text(combined_in, git_diff=raw_diff_txt)
                                    pf_res = run_preflight_checks(
                                        pf_checks,
                                        eff_cwd,
                                        changed_files=pf_changed or None,
                                        cancel_evt=cancel_evt,
                                    )
                                    if pf_res.get("ran") and not pf_res.get("passed"):
                                        pf_short_circuit = True
                                        rev_txt = str(pf_res.get("verdict_text") or "VERDICT: NEEDS_FIX")
                                        self._append_node_msg(
                                            nid,
                                            "assistant",
                                            rev_txt,
                                            meta={"tool_id": SCRIPT_TOOL_ID, "preflight_gate": True, "tokens_used": 0},
                                            wf=wf,
                                        )
                                        self._append_timeline(
                                            "system",
                                            f"Pre-Flight Gate · {node['title']}",
                                            f"Failed {len(pf_res.get('failures') or [])} deterministic check(s) in {pf_res.get('duration_sec')}s (0 AI tokens).",
                                        )

                                if not pf_short_circuit:
                                    res = self._execute_tool_for_node(
                                        nid,
                                        eff_tool_id,
                                        eff_model_id,
                                        rev_prompt_final,
                                        system_prompt=node.get("system_prompt") or "",
                                        acp_mode=rev_mode,
                                        user_visible_prompt=(
                                            f"Tái kiểm duyệt khóa phạm vi (vòng {prev_rev_loops + 1}/{loop_cap_lbl}) cho: {_short_preview(task_brief, 160)}"
                                            if (prev_rev_loops >= 1 and max_loops > 0)
                                            else (
                                                f"Tái kiểm duyệt Delta (vòng {prev_rev_loops + 1}) cho: {_short_preview(task_brief, 160)}"
                                                if qa_is_delta
                                                else f"Kiểm duyệt nghiêm ngặt logic & ảnh thực tế cho: {_short_preview(task_brief, 180)}"
                                            )
                                        ),
                                        handoff_label=handoff_lbl,
                                        cwd=eff_cwd,
                                        shared_prefix=qa_shared_prefix,
                                        wf=wf,
                                    )
                                    rev_txt = res.get("text") or ""
                                    rev_own_media = (res.get("media") or [])[-ACP_MAX_FORWARD_MEDIA:]
                                    # Guard against early-turn exit when QA's background test command hasn't finished yet:
                                    # wait briefly and nudge the SAME warm QA session instead of falsely rejecting back to Dev!
                                    cur_rev_round = prev_rev_loops + 1
                                    for _cont_try in range(2):
                                        if _is_cancelled() or not self._is_qa_early_turn_exit(rev_txt):
                                            break
                                        self._set_node_status(nid, "running", f"Đang chờ lệnh kiểm thử hoàn tất (vòng {cur_rev_round})...", wf=wf)
                                        if cancel_evt.wait(10.0) or _is_cancelled():
                                            break
                                        nudge_prompt = (
                                            f"Lệnh kiểm thử nền ở Vòng {cur_rev_round}/{loop_cap_lbl} đã chạy xong chưa? "
                                            "Hãy chờ hoàn tất (KHÔNG kết thúc lượt sớm khi chưa có kết quả), rồi xuất DUY NHẤT 1 bản báo cáo kiểm duyệt "
                                            "chuẩn Fail-Only cho vòng hiện tại kết thúc bằng `VERDICT: APPROVED` hoặc `VERDICT: NEEDS_FIX` "
                                            "(TUYỆT ĐỐI KHÔNG in lặp lại báo cáo của vòng cũ)."
                                        )
                                        cont_res = self._execute_tool_for_node(
                                            nid,
                                            eff_tool_id,
                                            eff_model_id,
                                            nudge_prompt,
                                            system_prompt=node.get("system_prompt") or "",
                                            acp_mode=rev_mode,
                                            user_visible_prompt=f"Chờ hoàn tất kiểm thử & chốt VERDICT (vòng {cur_rev_round}/{loop_cap_lbl})",
                                            handoff_label=handoff_lbl,
                                            cwd=eff_cwd,
                                            shared_prefix="",
                                            wf=wf,
                                        )
                                        cont_txt = str(cont_res.get("text") or "").strip()
                                        if cont_txt:
                                            rev_txt = cont_txt
                                        cont_media = cont_res.get("media") or []
                                        if cont_media:
                                            rev_own_media = _merge_media_lists(rev_own_media, cont_media)[-ACP_MAX_FORWARD_MEDIA:]
                                deduped_rev_txt = self._dedupe_repeated_qa_report(rev_txt)
                                if deduped_rev_txt != rev_txt:
                                    rev_txt = deduped_rev_txt
                                    with self._lock:
                                        n_msgs = node.get("messages") or []
                                        for m_item in reversed(n_msgs):
                                            if isinstance(m_item, dict) and m_item.get("role") == "assistant":
                                                m_item["text"] = rev_txt
                                                break
                                _audit_attached_tools(node, att_tool_edges, rev_txt)
                                # Defer QA_LEARN persistence: buffer during reject rounds and flush ONLY when the whole branch finishes!
                                buffered_learn = _extract_qa_learn_rules(rev_txt)
                                if buffered_learn:
                                    with exec_lock:
                                        pending_learned_rules[nid].extend(buffered_learn)
                                rev_media = (
                                    _merge_media_lists(rev_own_media, combined_media[-4:])[-ACP_MAX_FORWARD_MEDIA:]
                                    if rev_own_media
                                    else combined_media[-ACP_MAX_FORWARD_MEDIA:]
                                )
                                approved, gate_reason = self._evaluate_review_gate(rev_txt)
                                with exec_lock:
                                    node_outputs[nid] = rev_txt
                                    if rev_media:
                                        node_media[nid] = rev_media
                                    cur_c = loop_count_by_review.get(nid, 0) + 1
                                    loop_count_by_review[nid] = cur_c
                                    with self._lock:
                                        if eff_run_id in self._active_runs_by_id:
                                            self._active_runs_by_id[eff_run_id]["current_loop"] = max(
                                                int(self._active_runs_by_id[eff_run_id].get("current_loop") or 0),
                                                cur_c,
                                            )
                                        elif wf["id"] in self._active_runs:
                                            self._active_runs[wf["id"]]["current_loop"] = max(
                                                int(self._active_runs[wf["id"]].get("current_loop") or 0),
                                                cur_c,
                                            )
                                        if wf["id"] == self._active_workflow_id:
                                            self._current_loop = max(
                                                (
                                                    int(r.get("current_loop") or 0)
                                                    for r in self._active_runs_by_id.values()
                                                    if str(r.get("workflow_id") or "") == self._active_workflow_id
                                                ),
                                                default=cur_c,
                                            )
                                    if not approved:
                                        if prev_rev_loops == 0:
                                            round1_checklist_by_review[nid] = _extract_qa_issue_checklist(rev_txt)
                                        else:
                                            round1_checklist_by_review[nid] = _compact_qa_remaining_issues(
                                                round1_checklist_by_review.get(nid, ""),
                                                rev_txt,
                                            )
                                _save_node_checkpoint(node, rev_txt, rev_media)

                                shot_badge = f" · {len(rev_own_media)} ảnh kiểm chứng" if rev_own_media else ""
                                if approved:
                                    self._set_node_status(nid, "done", f"ĐẠT (vòng {cur_c}{shot_badge})", wf=wf)
                                    self._append_timeline(
                                        "handoff",
                                        f"{node['title']} · ĐẠT (vòng {cur_c}{shot_badge})",
                                        _short_preview(rev_txt, 400),
                                        media=rev_own_media,
                                    )
                                    self._emit_supervisor_event(
                                        "on_qa_pass",
                                        wf,
                                        {
                                            "run_id": eff_run_id,
                                            "node_id": nid,
                                            "node": node,
                                            "round": cur_c,
                                            "max_loops": max_loops,
                                            "summary": rev_txt,
                                            "media": list(rev_media),
                                            "extra_note": f"Đạt ở vòng {cur_c}/{loop_cap_lbl}{shot_badge}",
                                        },
                                        run_id=eff_run_id,
                                    )
                                    # Compact & flush QA node + completed, idle upstream nodes on APPROVED
                                    # (never close warm clients that are in-flight, pending, active in another run,
                                    # or still feeding an unresolved parallel/sibling branch)
                                    with exec_lock:
                                        _completed_snap = set(completed_nodes)
                                        _skipped_snap = set(skipped_nodes)
                                        _in_flight_snap = set(in_flight)
                                        _pending_snap = set(pending_nodes.keys())
                                        _qa_out_snap = dict(node_outputs)
                                    with self._lock:
                                        _cur_active_snap = set(self._active_nodes)
                                        _other_protected_snap: set[str] = set()
                                        for _orid, _orec in self._active_runs_by_id.items():
                                            if _orid == eff_run_id:
                                                continue
                                            _other_protected_snap.update(
                                                str(x) for x in (_orec.get("active_nodes") or ()) if x
                                            )
                                            if (
                                                str(_orec.get("workflow_id") or "") == str(wf.get("id") or "")
                                                and not _orec.get("timer_sleeping", False)
                                            ):
                                                _other_protected_snap.update(
                                                    str(x) for x in (_orec.get("visited_nodes") or ()) if x
                                                )
                                    _resolved_snap = _completed_snap | _skipped_snap | {nid}
                                    _qa_exec_pool = (
                                        _completed_snap
                                        - _skipped_snap
                                        - _in_flight_snap
                                        - _pending_snap
                                        - _cur_active_snap
                                        - _other_protected_snap
                                        - {root_node["id"], nid}
                                    )
                                    _up_flush_ids: list[str] = []
                                    _up_seen: set[str] = {nid, root_node["id"]}
                                    _up_q: collections.deque[str] = collections.deque([nid])
                                    while _up_q:
                                        _cur_u = _up_q.popleft()
                                        for _ie in _incoming_forward(_cur_u):
                                            _src_u = str(_ie.get("from_node") or "")
                                            if not _src_u or _src_u in _up_seen:
                                                continue
                                            _up_seen.add(_src_u)
                                            _src_node = nodes_by_id.get(_src_u)
                                            if not _src_node or _src_u not in _qa_exec_pool:
                                                continue
                                            _src_fwd_targets = {
                                                str(fe.get("to_node") or "")
                                                for fe in forward_edges
                                                if fe.get("from_node") == _src_u
                                                and fe.get("from_port") != "tool"
                                                and str(fe.get("to_node") or "") in nodes_by_id
                                                and nodes_by_id[str(fe.get("to_node") or "")].get("type") != "tool"
                                            }
                                            if _src_fwd_targets and not _src_fwd_targets.issubset(_resolved_snap):
                                                continue
                                            if _src_node.get("type") in ("agent", "lead", "custom", "build", "image", "api", "review"):
                                                _up_flush_ids.append(_src_u)
                                            _up_q.append(_src_u)
                                    if nid not in _other_protected_snap:
                                        self.flush_and_compact_node(
                                            nid,
                                            wf=wf,
                                            summary_hint=rev_txt,
                                            reason="qa_pass",
                                            ignore_active_run_id=eff_run_id,
                                        )
                                    for _uid in _up_flush_ids:
                                        self.flush_and_compact_node(
                                            _uid,
                                            wf=wf,
                                            summary_hint=str(_qa_out_snap.get(_uid) or ""),
                                            reason="qa_pass",
                                        )
                                    out_edges = _outgoing_for_port(nid, "approved")
                                    with exec_lock:
                                        completed_nodes.add(nid)
                                        last_round_changed_by_review.pop(nid, None)
                                        round1_checklist_by_review.pop(nid, None)
                                        if not out_edges:
                                            if rev_media:
                                                final_media[:] = _merge_media_lists(final_media, rev_media)[-ACP_MAX_FINAL_MEDIA:]
                                            final_outputs.append(rev_txt)
                                    if out_edges:
                                        exec_result["branch_loop"] = 1
                                        exec_result["next_edges"].extend(out_edges)
                                else:
                                    rej_edges = _outgoing_for_port(nid, "reject")
                                    if not rej_edges:
                                        rej_edges = _ensure_runtime_review_reject_edges(node)
                                    # Narrow reject loop strictly to branches that actually executed (never wake skipped branches)
                                    if rej_edges:
                                        with exec_lock:
                                            executed_pool = (completed_nodes | executed_nodes) - skipped_nodes - {root_node["id"]}
                                            skipped_snap = set(skipped_nodes)
                                        narrowed_rej = [
                                            e for e in rej_edges
                                            if e["to_node"] in executed_pool and e["to_node"] not in skipped_snap
                                        ]
                                        if not narrowed_rej:
                                            narrowed_rej = [e for e in rej_edges if e["to_node"] not in skipped_snap]
                                        if narrowed_rej and len(narrowed_rej) < len(rej_edges):
                                            skipped_rej_titles = [
                                                nodes_by_id[e["to_node"]]["title"]
                                                for e in rej_edges
                                                if e not in narrowed_rej and e["to_node"] in nodes_by_id
                                            ]
                                            rej_edges = narrowed_rej
                                            self._append_timeline(
                                                "system",
                                                f"{node['title']} · Thu hẹp vòng lặp reject",
                                                f"Chỉ chạy lại {len(rej_edges)} nhánh đã chạy trước đó; bỏ qua: {', '.join(skipped_rej_titles)}",
                                            )
                                        elif narrowed_rej:
                                            rej_edges = narrowed_rej
                                    # Targeted QA Reject Routing (`REJECT_TARGETS: id1, id2`) — wake ONLY faulty node(s)!
                                    if rej_edges and len(rej_edges) > 1:
                                        valid_rej_ids = {e["to_node"] for e in rej_edges}
                                        targeted_ids = _parse_reject_targets(rev_txt, valid_rej_ids)
                                        if targeted_ids:
                                            targeted_set = set(targeted_ids)
                                            skipped_siblings = [
                                                (nodes_by_id.get(e["to_node"]) or {}).get("title", e["to_node"])
                                                for e in rej_edges
                                                if e["to_node"] not in targeted_set
                                            ]
                                            rej_edges = [e for e in rej_edges if e["to_node"] in targeted_set]
                                            self._append_timeline(
                                                "system",
                                                f"{node['title']} · Nhắm đích sửa ({len(rej_edges)} Node lỗi)",
                                                f"Chỉ chạy lại: {', '.join(targeted_ids)}; giữ nguyên kết quả đã đạt của: {', '.join(skipped_siblings)}",
                                            )
                                    if not rej_edges:
                                        self._set_node_status(nid, "done", f"Chưa đạt (không có Node phía trước để lặp{shot_badge})", wf=wf)
                                        with exec_lock:
                                            completed_nodes.add(nid)
                                            round1_checklist_by_review.pop(nid, None)
                                            if rev_media:
                                                final_media[:] = _merge_media_lists(final_media, rev_media)[-ACP_MAX_FINAL_MEDIA:]
                                            final_outputs.append(rev_txt)
                                        self._emit_supervisor_event(
                                            "on_qa_stuck",
                                            wf,
                                            {
                                                "run_id": eff_run_id,
                                                "node_id": nid,
                                                "node": node,
                                                "sub_kind": "qa_stuck",
                                                "reason": "no_reject_edge",
                                                "round": cur_c,
                                                "max_loops": max_loops,
                                                "gate_reason": gate_reason,
                                                "summary": rev_txt,
                                                "media": list(rev_media),
                                                "extra_note": f"Vòng {cur_c}/{loop_cap_lbl} — không có Node phía trước để lặp{shot_badge}",
                                            },
                                            run_id=eff_run_id,
                                        )
                                    elif max_loops > 0 and cur_c >= max_loops:
                                        self._set_node_status(nid, "done", f"Chạm giới hạn {cur_c}/{max_loops} vòng{shot_badge}", wf=wf)
                                        with exec_lock:
                                            completed_nodes.add(nid)
                                            round1_checklist_by_review.pop(nid, None)
                                            if rev_media:
                                                final_media[:] = _merge_media_lists(final_media, rev_media)[-ACP_MAX_FINAL_MEDIA:]
                                            final_outputs.append(f"Đã dừng tại giới hạn {cur_c}/{max_loops} vòng:\n\n{rev_txt}")
                                        self._emit_supervisor_event(
                                            "on_qa_stuck",
                                            wf,
                                            {
                                                "run_id": eff_run_id,
                                                "node_id": nid,
                                                "node": node,
                                                "sub_kind": "qa_stuck",
                                                "reason": "max_loops",
                                                "round": cur_c,
                                                "max_loops": max_loops,
                                                "gate_reason": gate_reason,
                                                "summary": rev_txt,
                                                "media": list(rev_media),
                                                "extra_note": f"Chạm giới hạn {cur_c}/{max_loops} vòng{shot_badge}",
                                            },
                                            run_id=eff_run_id,
                                        )
                                    else:
                                        sig = f"{stat_txt}\n{diff_txt[:2000]}\n{_short_preview(rev_txt, 200)}"
                                        if max_loops == 0 and cur_c >= 2 and last_review_sig.get(nid) == sig:
                                            self._set_node_status(nid, "done", f"Dừng an toàn (vòng {cur_c}, không đổi)", wf=wf)
                                            with exec_lock:
                                                completed_nodes.add(nid)
                                                if rev_media:
                                                    final_media[:] = _merge_media_lists(final_media, rev_media)[-ACP_MAX_FINAL_MEDIA:]
                                                final_outputs.append(f"Dừng an toàn ở vòng {cur_c} vì kết quả không đổi:\n\n{rev_txt}")
                                            self._emit_supervisor_event(
                                                "on_qa_stuck",
                                                wf,
                                                {
                                                    "run_id": eff_run_id,
                                                    "node_id": nid,
                                                    "node": node,
                                                    "sub_kind": "qa_stuck",
                                                    "reason": "stagnant",
                                                    "round": cur_c,
                                                    "max_loops": max_loops,
                                                    "gate_reason": gate_reason,
                                                    "summary": rev_txt,
                                                    "media": list(rev_media),
                                                    "extra_note": f"Dừng an toàn ở vòng {cur_c} (kết quả không đổi){shot_badge}",
                                                },
                                                run_id=eff_run_id,
                                            )
                                        else:
                                            last_review_sig[nid] = sig
                                            self._set_node_status(nid, "idle", f"Chuyển lặp vòng {cur_c + 1}/{loop_cap_lbl}{shot_badge}", wf=wf)
                                            self._append_timeline(
                                                "handoff",
                                                f"{node['title']} -> Vòng lặp {cur_c + 1}/{loop_cap_lbl}{shot_badge}",
                                                f"[{gate_reason}]\n{_short_preview(rev_txt, 360)}" if gate_reason else _short_preview(rev_txt, 400),
                                                media=rev_own_media,
                                            )
                                            self._emit_supervisor_event(
                                                "on_qa_stuck",
                                                wf,
                                                {
                                                    "run_id": eff_run_id,
                                                    "node_id": nid,
                                                    "node": node,
                                                    "sub_kind": "qa_loop" if cur_c == 1 else "qa_stuck",
                                                    "reason": "retry_round_1" if cur_c == 1 else "repeated_reject",
                                                    "round": cur_c,
                                                    "next_round": cur_c + 1,
                                                    "max_loops": max_loops,
                                                    "gate_reason": gate_reason,
                                                    "summary": rev_txt,
                                                    "media": list(rev_media),
                                                    "extra_note": f"Vòng {cur_c}/{loop_cap_lbl} -> lặp sửa vòng {cur_c + 1}{shot_badge}",
                                                },
                                                run_id=eff_run_id,
                                            )
                                            self._speak(f"Kiểm duyệt chưa đạt, đang chuyển vòng lặp {cur_c + 1}.", True)
                                            with exec_lock:
                                                rem_for_fb = round1_checklist_by_review.get(nid, "")
                                            fb_txt = _compact_qa_feedback_fail_only(rev_txt, rem_for_fb)
                                            if gate_reason:
                                                fb_txt = f"[Cổng kiểm duyệt Zero-Mercy]: {gate_reason}\n\n{fb_txt}".strip()
                                            if rev_own_media:
                                                shot_lines = "\n".join(
                                                    f"- Ảnh chụp kiểm thử thực tế: {m.get('local_path') or m.get('filename')}"
                                                    for m in rev_own_media
                                                )
                                                fb_txt = (
                                                    f"{fb_txt}\n\n"
                                                    "[Ảnh chụp thực tế từ bước Kiểm thử — hãy mở xem trực tiếp bằng read_file khi sửa lỗi]:\n"
                                                    f"{shot_lines}"
                                                ).strip()
                                            with exec_lock:
                                                targeted_for_delta = [re_e["to_node"] for re_e in rej_edges]
                                                last_round_changed_by_review[nid] = targeted_for_delta
                                            exec_result["reject_jobs"].append((rej_edges, fb_txt, nid, cur_c))

                            elif ntype == "image":
                                _is_vi_img = self._get_lang() == "vi"
                                img_prompt = (
                                    (
                                        "Bạn là Node chuyên Sinh Ảnh (Image Generation / Storyboard).\n"
                                        + (f"Rule riêng của Node: {node.get('system_prompt')}\n" if node.get("system_prompt") else "")
                                        + "YÊU CẦU BẮT BUỘC: Nếu đang chạy qua Antigravity (`agy acp` / IDE), hãy gọi trực tiếp subagent `image-generator` "
                                        "để tạo tệp ảnh sắc nét đúng theo mô tả bên dưới và lưu ra đĩa, sau đó ghi rõ đường dẫn tuyệt đối tệp ảnh vừa lưu.\n\n"
                                        f"Mô tả / Đầu vào:\n{combined_in}"
                                    )
                                    if _is_vi_img
                                    else (
                                        "You are the Image Generation & Storyboard Node.\n"
                                        + (f"Node guidelines: {node.get('system_prompt')}\n" if node.get("system_prompt") else "")
                                        + "REQUIREMENT: When running via Antigravity (`agy acp` / IDE), invoke the `image-generator` subagent directly "
                                        "to produce crisp image assets matching the specification below, save them to disk, and return their exact saved paths.\n\n"
                                        f"Specification / Input:\n{combined_in}"
                                    )
                                )
                                tools_blk_img = "" if node_is_warm else _build_attached_tools_block(att_tool_edges)
                                res = self._execute_tool_for_node(
                                    nid,
                                    node["tool_id"],
                                    node["model_id"],
                                    (img_prompt if not node["tool_id"].startswith("api:") else combined_in) + tools_blk_img,
                                    system_prompt=node.get("system_prompt") or "",
                                    acp_mode="default",
                                    user_visible_prompt=_short_preview(combined_in, 420),
                                    handoff_label=handoff_lbl,
                                    cwd=eff_cwd,
                                    wf=wf,
                                )
                                out_txt = res.get("text") or ""
                                _audit_attached_tools(node, att_tool_edges, out_txt)
                                own_img_med = (res.get("media") or [])[-ACP_MAX_FORWARD_MEDIA:]
                                med_list = own_img_med if own_img_med else combined_media[-4:]
                                if med_list:
                                    img_lbl = "Ảnh đã tạo" if _is_vi_img else "Generated image"
                                    paths_str = "\n".join(f"- {img_lbl}: {m.get('local_path') or m.get('filename')}" for m in med_list)
                                    out_txt = (out_txt + "\n\n" + paths_str).strip()
                                done_st = (
                                    (f"Đã sinh {len(med_list)} ảnh" if med_list else "Hoàn tất sinh ảnh")
                                    if _is_vi_img
                                    else (f"Generated {len(med_list)} image(s)" if med_list else "Image generation complete")
                                )
                                self._set_node_status(nid, "done", done_st, wf=wf)
                                done_tl = f"Hoàn tất {node['title']}" if _is_vi_img else f"Completed {node['title']}"
                                self._append_timeline("handoff", done_tl, _short_preview(out_txt, 360), media=med_list)
                                auto_out_edges = _ensure_runtime_output_edge(node)
                                out_edges = _outgoing_for_port(nid, "out")
                                if auto_out_edges:
                                    seen_oe = {e["id"] for e in out_edges}
                                    for ae in auto_out_edges:
                                        if ae["id"] not in seen_oe:
                                            out_edges.append(ae)
                                with exec_lock:
                                    node_outputs[nid] = out_txt
                                    completed_nodes.add(nid)
                                    if med_list:
                                        node_media[nid] = med_list
                                        final_media[:] = _merge_media_lists(final_media, med_list)[-ACP_MAX_FINAL_MEDIA:]
                                    if not out_edges:
                                        final_outputs.append(out_txt)
                                if out_edges:
                                    exec_result["next_edges"].extend(out_edges)
                                _save_node_checkpoint(node, out_txt, med_list)

                            else:
                                # Standard `agent`, `lead`, `build`, `api`, or `custom` Node
                                is_lead = self._is_lead_node(node)
                                out_edges_preview = _outgoing_for_port(nid, "out")
                                exec_prompt = combined_in
                                if is_lead and out_edges_preview:
                                    child_lines = []
                                    for oe in out_edges_preview:
                                        cn = nodes_by_id.get(oe["to_node"])
                                        if cn:
                                            child_lines.append(f"- `{cn['id']}` ({cn['title']})")
                                    if child_lines:
                                        exec_prompt = (
                                            combined_in
                                            + "\n\n=== CÁC NHÁNH CON TRỰC THUỘC ĐANG HOẠT ĐỘNG ===\n"
                                            + "\n".join(child_lines)
                                            + "\n\n=== QUY TẮC ĐIỀU PHỐI NHANH 1 LƯỢT & TẠO SHARED LANE CACHE (TIẾT KIỆM TOKEN) ===\n"
                                            "- KHÔNG chạy lệnh quét cây thư mục đệ quy (`Get-ChildItem -Recurse`, `find`, `grep` diện rộng) trong Node Lead; "
                                            "bản đồ tệp & số dòng mới nhất đã được nạp sẵn ở `[SHARED LANE CACHE]` phía trên.\n"
                                            "- Chỉ đọc tệp đặc tả/hợp đồng được chỉ đích danh (nếu có), chốt hợp đồng giao diện dùng chung cho toàn bộ Node con & QA trong nhánh "
                                            "bằng khối `=== LANE_CONTRACT ===` (<= 1000 ký tự: endpoint/chữ ký hàm chung, mã lỗi HTTP, phiên bản đích, phân công rõ file cho từng Node con), "
                                            "rồi kết thúc ngay trong 1 LƯỢT bằng dòng `ROUTE_CHILDREN: <id các nhánh con cần chạy, hoặc ALL, hoặc NONE>`."
                                        )
                                elif ntype in ("agent", "build") and eff_tool_id != SCRIPT_TOOL_ID and not eff_tool_id.startswith("api:") and not loop_feedback:
                                    exec_prompt = (
                                        combined_in
                                        + "\n\n=== ĐỊNH DẠNG BÀN GIAO GỌN (TIẾT KIỆM TOKEN · ĐƯỜNG DẪN TƯƠNG ĐỐI) ===\n"
                                        f"Kết thúc báo cáo bằng khối ngắn gọn (tối đa 1000 ký tự, đường dẫn tương đối tính từ `ROOT={eff_cwd}`) để QA kiểm đúng dòng đã đổi mà không quét lại toàn bộ repo:\n"
                                        "=== HANDOFF ===\n"
                                        "FILES_CHANGED: <đường_dẫn_tương_đối:L10-L45; ... hoặc NONE>\n"
                                        "SUMMARY: <tối đa 3 gạch đầu dòng>\n"
                                        "TESTS_RUN: <lệnh test & kết quả PASS/FAIL>\n"
                                        "SHOTS: <đường dẫn tương đối ảnh .png nếu có, hoặc NONE>"
                                    )
                                if ntype == "build" and eff_tool_id != SCRIPT_TOOL_ID and not eff_tool_id.startswith("api:") and not node_is_warm:
                                    exec_prompt = exec_prompt + ACP_CI_POLLING_GUIDANCE
                                tools_blk = "" if (node_is_warm or eff_tool_id == SCRIPT_TOOL_ID) else _build_attached_tools_block(att_tool_edges)
                                node_shared_prefix = ""
                                _skip_shared_prefix = node_is_warm or eff_tool_id == SCRIPT_TOOL_ID
                                if not _skip_shared_prefix and eff_tool_id.startswith("api:"):
                                    _conn_sp = self._get_connector_raw(eff_tool_id.split(":", 1)[1])
                                    _ck_sp = str((_conn_sp or {}).get("kind") or "").strip().lower()
                                    _skip_shared_prefix = _ck_sp not in ("native_api", "local_llm", "openai_llm", "gemini_api", "anthropic_api")
                                if not _skip_shared_prefix:
                                    node_shared_prefix = self._lane_cache.render_shared_prefix(
                                        lane_id,
                                        eff_cwd,
                                        include_contract=not is_lead,
                                        include_handoffs=not is_lead,
                                        exclude_node_id=nid,
                                    )
                                res = self._execute_tool_for_node(
                                    nid,
                                    eff_tool_id,
                                    eff_model_id,
                                    exec_prompt + tools_blk,
                                    system_prompt=node.get("system_prompt") or "",
                                    acp_mode=node.get("acp_mode") or "default",
                                    user_visible_prompt=_short_preview(combined_in, 420),
                                    handoff_label=handoff_lbl,
                                    cwd=eff_cwd,
                                    shared_prefix=node_shared_prefix,
                                    wf=wf,
                                )
                                out_txt = res.get("text") or ""
                                if is_lead:
                                    saved_c = self._lane_cache.set_lane_contract(lane_id, eff_cwd, out_txt, clear_handoffs=True)
                                    if saved_c:
                                        self._append_timeline(
                                            "system",
                                            f"Shared Lane Cache · {node['title']}",
                                            f"Đã lưu hợp đồng nhánh `{lane_id}` ({len(saved_c)} ký tự) dùng chung cho các Node con & QA.",
                                        )
                                elif ntype in ("agent", "build"):
                                    self._lane_cache.record_node_handoff(lane_id, eff_cwd, nid, node["title"], out_txt)
                                _audit_attached_tools(node, att_tool_edges, out_txt)
                                own_med = (res.get("media") or [])[-ACP_MAX_FORWARD_MEDIA:]
                                med_list = own_med if own_med else combined_media[-4:]
                                out_edges = _outgoing_for_port(nid, "out")
                                # Dynamic Domain Lead child routing (`ROUTE_CHILDREN: id1, id2` | `ALL` | `NONE`)
                                routed_child_note = ""
                                if is_lead and out_edges:
                                    rc_tokens = self._parse_route_children(out_txt)
                                    if rc_tokens:
                                        rc_upper = {t.upper() for t in rc_tokens}
                                        valid_cids = {e["to_node"] for e in out_edges}
                                        chosen_cids = {t for t in rc_tokens if t in valid_cids}
                                        if not chosen_cids and ("NONE" in rc_upper or "SKIP" in rc_upper):
                                            skipped_cids = [e["to_node"] for e in out_edges]
                                            out_edges = []
                                            with exec_lock:
                                                cascaded = _cascade_skip_locked(skipped_cids)
                                            for sk_id in cascaded:
                                                self._set_node_status(sk_id, "idle", "Bỏ qua (Trưởng nhánh không giao)", wf=wf)
                                            routed_child_note = " (không có việc nhánh này)"
                                        elif "ALL" not in rc_upper and len(out_edges) > 1:
                                            if chosen_cids and len(chosen_cids) < len(out_edges):
                                                skipped_cids = [e["to_node"] for e in out_edges if e["to_node"] not in chosen_cids]
                                                out_edges = [e for e in out_edges if e["to_node"] in chosen_cids]
                                                with exec_lock:
                                                    cascaded = _cascade_skip_locked(skipped_cids)
                                                for sk_id in cascaded:
                                                    self._set_node_status(sk_id, "idle", "Bỏ qua (Trưởng nhánh không giao)", wf=wf)
                                                routed_child_note = f" -> {len(chosen_cids)} nhánh con"
                                self._set_node_status(
                                    nid,
                                    "done",
                                    (f"Đã điều phối{routed_child_note}" if routed_child_note else (f"Hoàn tất ({len(own_med)} ảnh)" if own_med else "Hoàn tất")),
                                    wf=wf,
                                )
                                self._append_timeline("handoff", f"Hoàn tất {node['title']}{routed_child_note}", _short_preview(out_txt, 360), media=own_med)
                                if own_med:
                                    auto_out_edges = _ensure_runtime_output_edge(node)
                                    seen_oe = {e["id"] for e in out_edges}
                                    for ae in auto_out_edges:
                                        if ae["id"] not in seen_oe:
                                            out_edges.append(ae)
                                with exec_lock:
                                    node_outputs[nid] = out_txt
                                    completed_nodes.add(nid)
                                    if med_list:
                                        node_media[nid] = med_list
                                        final_media[:] = _merge_media_lists(final_media, med_list)[-ACP_MAX_FINAL_MEDIA:]
                                    if not out_edges:
                                        final_outputs.append(out_txt)
                                if out_edges:
                                    exec_result["next_edges"].extend(out_edges)
                                _save_node_checkpoint(node, out_txt, med_list)
                        except InterruptedError:
                            stop_txt = (
                                self._t("timer_status_stopped")
                                if node.get("type") == "timer"
                                else "Đã dừng"
                            )
                            self._set_node_status(nid, "stopped", stop_txt, wf=wf)
                            raise
                        except Exception as exc:
                            err_s = str(exc)
                            self._set_node_status(nid, "error", _short_preview(err_s, 55), wf=wf)
                            with exec_lock:
                                run_errors.append(f"{node['title']}: {err_s}")
                                error_supervisor_emitted_ids.add(nid)
                            self._emit_supervisor_event(
                                "on_error",
                                wf,
                                {
                                    "run_id": eff_run_id,
                                    "node_id": nid,
                                    "node": node,
                                    "summary": err_s,
                                    "error": err_s,
                                    "extra_note": f"Lỗi tại {node['title']}",
                                },
                                run_id=eff_run_id,
                            )
                        finally:
                            with self._lock:
                                self._unmark_active_locked(nid, edge_ids=edge_ids + att_edge_ids, wf=wf, run_id=eff_run_id)
                                for tid_a in att_tool_ids:
                                    self._unmark_active_locked(tid_a, wf=wf, run_id=eff_run_id)
                            self._bump()
                        return exec_result
                    finally:
                        ACP_REQ_CANCEL_EVT.reset(sub_ce_tok)
                        ACP_REQ_RUN_ID.reset(sub_rid_tok)
                        ACP_REQ_WORKFLOW_ID.reset(sub_tok)

                # Dynamic Ready Queue + FIRST_COMPLETED Rolling DAG Loop
                pending_nodes: dict[str, dict[str, Any]] = {}
                in_flight: set[str] = set()
                active_futures: dict[concurrent.futures.Future, str] = {}

                def _enqueue_edges(
                    edges_in: list[dict[str, str]],
                    loop_fb: str = "",
                    force_ready: bool = False,
                    loop_num: int = 1,
                    reject_round: int = 0,
                ) -> None:
                    eff_ln = max(2, int(loop_num or 2)) if loop_fb else max(1, int(loop_num or 1))
                    eff_rr = max(1, int(reject_round or (eff_ln - 1))) if loop_fb else max(0, int(reject_round or 0))
                    for edge_item in edges_in:
                        tgt = str(edge_item.get("to_node") or "").strip()
                        if not tgt or tgt not in nodes_by_id or nodes_by_id[tgt].get("type") == "tool":
                            continue
                        with exec_lock:
                            if not loop_fb and tgt in skipped_nodes:
                                continue
                            slot = pending_nodes.get(tgt)
                            if slot is None:
                                pending_nodes[tgt] = {
                                    "edges": [edge_item],
                                    "loop_feedback": loop_fb,
                                    "force_ready": bool(force_ready or loop_fb),
                                    "loop_num": eff_ln,
                                    "reject_round": eff_rr,
                                }
                            else:
                                if not any(x["id"] == edge_item["id"] for x in slot["edges"]):
                                    slot["edges"].append(edge_item)
                                slot["loop_num"] = max(int(slot.get("loop_num") or 1), eff_ln)
                                if loop_fb:
                                    slot["loop_feedback"] = loop_fb
                                    slot["reject_round"] = max(int(slot.get("reject_round") or 0), eff_rr)
                                    slot["force_ready"] = True
                                elif force_ready:
                                    slot["force_ready"] = True

                max_workers = max(4, min(16, max(1, len(nodes_by_id))))
                interrupted_exc: InterruptedError | None = None
                with concurrent.futures.ThreadPoolExecutor(
                    max_workers=max_workers,
                    thread_name_prefix=f"acp-dag-{eff_run_id}",
                ) as pool:

                    def _dispatch_ready(allow_deadlock_fallback: bool = False) -> int:
                        dispatched = 0
                        with exec_lock:
                            resolved_snap = set(completed_nodes) | set(skipped_nodes)
                            skip_snap = set(skipped_nodes)
                        for tgt_id in list(pending_nodes.keys()):
                            if _is_cancelled() or run_errors:
                                break
                            if tgt_id in in_flight:
                                continue
                            slot = pending_nodes[tgt_id]
                            lfb = str(slot.get("loop_feedback") or "")
                            if not lfb and tgt_id in skip_snap:
                                with exec_lock:
                                    pending_nodes.pop(tgt_id, None)
                                continue
                            is_ready = bool(slot.get("force_ready") or lfb)
                            if not is_ready:
                                req_parents = _active_forward_parents(tgt_id)
                                if not req_parents:
                                    is_ready = True
                                elif req_parents.issubset(skip_snap):
                                    with exec_lock:
                                        _cascade_skip_locked([tgt_id])
                                        pending_nodes.pop(tgt_id, None)
                                    continue
                                elif req_parents.issubset(resolved_snap):
                                    is_ready = True
                                elif allow_deadlock_fallback:
                                    is_ready = True
                            if is_ready:
                                with exec_lock:
                                    pending_nodes.pop(tgt_id, None)
                                    in_flight.add(tgt_id)
                                slot_ln = max(1, int(slot.get("loop_num") or 1))
                                slot_rr = max(0, int(slot.get("reject_round") or 0))
                                fut = pool.submit(_exec_single, tgt_id, list(slot["edges"]), lfb, slot_ln, slot_rr)
                                active_futures[fut] = tgt_id
                                dispatched += 1
                        return dispatched

                    _enqueue_edges(initial_edges, force_ready=initial_force_ready)
                    _dispatch_ready()

                    while active_futures:
                        done_futs, _ = concurrent.futures.wait(
                            list(active_futures.keys()),
                            return_when=concurrent.futures.FIRST_COMPLETED,
                        )
                        for fut in done_futs:
                            done_nid = active_futures.pop(fut, "")
                            if done_nid:
                                with exec_lock:
                                    in_flight.discard(done_nid)
                            try:
                                res_obj = fut.result()
                            except InterruptedError as ie:
                                interrupted_exc = ie
                                cancel_evt.set()
                                continue
                            except Exception as exc:
                                with exec_lock:
                                    run_errors.append(f"{done_nid}: {exc}")
                                continue

                            if _is_cancelled() or run_errors:
                                continue

                            if isinstance(res_obj, dict):
                                nxt_edges = res_obj.get("next_edges") or []
                                if nxt_edges:
                                    _enqueue_edges(
                                        nxt_edges,
                                        loop_num=max(1, int(res_obj.get("branch_loop") or 1)),
                                    )
                                rej_jobs = res_obj.get("reject_jobs") or []
                                for rej_item in rej_jobs:
                                    if len(rej_item) >= 4:
                                        r_edges, r_fb, rev_nid, r_round = rej_item[0], rej_item[1], rej_item[2], int(rej_item[3] or 1)
                                    else:
                                        r_edges, r_fb, rev_nid = rej_item[0], rej_item[1], rej_item[2]
                                        r_round = max(1, int(loop_count_by_review.get(rev_nid, 1)))
                                    targeted_ids = [re_e["to_node"] for re_e in r_edges]
                                    reset_branch_ids = _nodes_between_for_reject(targeted_ids, rev_nid)
                                    with exec_lock:
                                        for rb_id in reset_branch_ids:
                                            completed_nodes.discard(rb_id)
                                    _enqueue_edges(
                                        r_edges,
                                        loop_fb=r_fb,
                                        force_ready=True,
                                        loop_num=r_round + 1,
                                        reject_round=r_round,
                                    )

                            _maybe_flush_completed_branch_learnings(force_completed_reviews=False)

                        if not _is_cancelled() and not run_errors:
                            _dispatch_ready()
                            if not active_futures and pending_nodes:
                                _dispatch_ready(allow_deadlock_fallback=True)

                if interrupted_exc is not None:
                    raise interrupted_exc
                if not _is_cancelled():
                    _maybe_flush_completed_branch_learnings(force_completed_reviews=True)

            # Fire Rolling DAG (either resuming directly at checkpoint frontier / chosen Node, or starting from Root Node!)
            if eff_resume_ids:
                resume_edges = [
                    {"id": f"e_res_{i}", "from_node": root_node["id"], "from_port": "out", "to_node": sid, "to_port": "in"}
                    for i, sid in enumerate(eff_resume_ids)
                    if sid in nodes_by_id
                ]
                _run_rolling_dag(resume_edges, initial_force_ready=True)
            else:
                first_edges = _outgoing_for_port(root_node["id"], "out")
                _run_rolling_dag(first_edges, initial_force_ready=False)

            if _is_cancelled():
                user_stopped = True
                self._finish_run("stopped", "Đã dừng Workflow theo yêu cầu.", "Tôi đã dừng Workflow rồi.", wf=wf, run_id=eff_run_id)
                return
            if run_errors:
                had_error = True
                err_all = "\n".join(run_errors)
                final_error_msg = err_all
                with self._lock:
                    self._last_error = err_all
                with exec_lock:
                    already_notified_err = bool(error_supervisor_emitted_ids)
                self._finish_run(
                    "error",
                    err_all,
                    f"Workflow gặp lỗi: {_short_preview(err_all, 120)}",
                    wf=wf,
                    run_id=eff_run_id,
                    emit_error_supervisor=not already_notified_err,
                )
                return

            summary = "\n\n---\n\n".join(final_outputs).strip() or "Workflow đã chạy xong toàn bộ các Node nối."
            with exec_lock:
                _finished_nids = set(completed_nodes | executed_nodes)
            self._finish_run(
                "completed",
                summary,
                f"Workflow {wf['name']} đã hoàn tất.",
                wf=wf,
                run_id=eff_run_id,
                media=list(final_media),
                executed_node_ids=_finished_nids,
            )

        except InterruptedError as ie:
            user_stopped = True
            self._finish_run("stopped", str(ie), "Đã dừng Workflow theo yêu cầu của bạn.", wf=wf, run_id=eff_run_id)
        except Exception as exc:
            had_error = True
            err_msg = str(exc) or repr(exc)
            final_error_msg = err_msg
            with self._lock:
                self._last_error = err_msg
            self._finish_run(
                "error",
                err_msg,
                f"Workflow gặp lỗi: {_short_preview(err_msg, 120)}",
                wf=wf,
                run_id=eff_run_id,
                emit_error_supervisor=True,
            )
        finally:
            # Ensure this run entry is always cleaned up even on early returns (chat / undo / build_graph)
            rearm_targets: list[tuple[str, str, float, bool]] = []
            with self._lock:
                self._active_runs_by_id.pop(eff_run_id, None)
                self._sync_global_status_locked("idle")
                # Unless-stopped auto-restart + Error/Crash Watchdog (delegated to `timers.py`):
                rearm_targets = self._collect_rearm_targets_locked(
                    wf,
                    executed_timer_ids,
                    user_stopped=user_stopped,
                    cancelled=_is_cancelled(),
                    had_error=had_error,
                )
            ACP_REQ_CANCEL_EVT.reset(ctx_ce_tok)
            ACP_REQ_RUN_ID.reset(ctx_rid_tok)
            ACP_REQ_WORKFLOW_ID.reset(ctx_tok)
            self._dispatch_rearm_targets(rearm_targets, final_error_msg=final_error_msg)

    def _finish_run(
        self,
        final_status: str,
        summary: str,
        voice_note: str,
        wf: dict[str, Any] | None = None,
        run_id: str = "",
        *,
        media: list[dict[str, Any]] | None = None,
        emit_error_supervisor: bool = True,
        executed_node_ids: set[str] | list[str] | None = None,
    ) -> None:
        was_timer_sleeping = False
        with self._lock:
            target_wf = wf or self._active_wf()
            twid = str(target_wf.get("id") or "")
            rid = str(run_id or "").strip()
            popped_rec = self._active_runs_by_id.pop(rid, None) if rid else None
            if popped_rec is None and not rid:
                for k_rid, r_val in list(self._active_runs_by_id.items()):
                    if str(r_val.get("workflow_id") or "") == twid:
                        popped_rec = self._active_runs_by_id.pop(k_rid, None)
                        break
            was_timer_sleeping = bool(isinstance(popped_rec, dict) and popped_rec.get("timer_sleeping", False))
            other_runs_same_wf = [
                r for r in self._active_runs_by_id.values() if str(r.get("workflow_id") or "") == twid
            ]
            other_active_nodes: set[str] = set()
            other_active_edges: set[str] = set()
            for ar in self._active_runs_by_id.values():
                other_active_nodes.update(ar.get("active_nodes") or ())
                other_active_edges.update(ar.get("active_edges") or ())

            if other_runs_same_wf and popped_rec is not None:
                run_nids = set(popped_rec.get("active_nodes") or ())
                if popped_rec.get("timer_node_id"):
                    run_nids.add(str(popped_rec["timer_node_id"]))
                run_eids = set(popped_rec.get("active_edges") or ())
            else:
                run_nids = {str(n.get("id") or "") for n in (target_wf.get("nodes") or []) if isinstance(n, dict)}
                run_eids = {str(e.get("id") or "") for e in (target_wf.get("edges") or []) if isinstance(e, dict)}

            for nid_rm in run_nids:
                if nid_rm not in other_active_nodes:
                    self._active_nodes.discard(nid_rm)
            for eid_rm in run_eids:
                if eid_rm not in other_active_edges:
                    self._active_edges.discard(eid_rm)

            other_protected_nodes: set[str] = set(other_active_nodes)
            for ar in other_runs_same_wf:
                _ar_tid = str(ar.get("timer_node_id") or "").strip()
                if _ar_tid:
                    other_protected_nodes.add(_ar_tid)
                if not ar.get("timer_sleeping", False):
                    other_protected_nodes.update(str(x) for x in (ar.get("visited_nodes") or ()) if x)
            _tracked_flush_nids: set[str] = {str(x) for x in (executed_node_ids or ()) if x}
            if isinstance(popped_rec, dict):
                _tracked_flush_nids.update(str(x) for x in (popped_rec.get("visited_nodes") or ()) if x)
                _tracked_flush_nids.update(str(x) for x in (popped_rec.get("active_nodes") or ()) if x)
            if not other_runs_same_wf:
                flush_candidate_nids = {
                    str(n.get("id") or "")
                    for n in (target_wf.get("nodes") or [])
                    if isinstance(n, dict) and n.get("id")
                }
            elif _tracked_flush_nids:
                flush_candidate_nids = _tracked_flush_nids
            else:
                flush_candidate_nids = {
                    str(n.get("id") or "")
                    for n in (target_wf.get("nodes") or [])
                    if isinstance(n, dict) and n.get("id") and n.get("status") == "done"
                }
            flush_candidate_nids -= other_protected_nodes

            self._last_summary = summary
            target_wf["last_run_status"] = final_status
            if final_status == "stopped":
                timer_stop_lbl = self._t("timer_status_stopped")
                if other_runs_same_wf and popped_rec is not None:
                    # Only stop/disarm nodes owned by THIS stopped run; leave sibling sleeping timers intact!
                    for n in target_wf["nodes"]:
                        nid_n = str(n.get("id") or "")
                        if nid_n in run_nids and nid_n not in other_active_nodes:
                            if n.get("status") in ("running", "waiting_permission", "waiting_gate", "waiting_timer"):
                                n["status"] = "stopped"
                                n["status_text"] = timer_stop_lbl if n.get("type") == "timer" else "Đã dừng"
                            if n.get("type") == "timer":
                                self._disarm_workflow_timers_locked(target_wf, node_id=nid_n)
                else:
                    for n in target_wf["nodes"]:
                        if n.get("status") in ("running", "waiting_permission", "waiting_gate", "waiting_timer"):
                            n["status"] = "stopped"
                            n["status_text"] = timer_stop_lbl if n.get("type") == "timer" else "Đã dừng"
                    self._disarm_workflow_timers_locked(target_wf)
            self._current_loop = max(
                (
                    int(r.get("current_loop") or 0)
                    for r in self._active_runs_by_id.values()
                    if str(r.get("workflow_id") or "") == self._active_workflow_id
                ),
                default=0,
            )
            self._sync_global_status_locked(fallback_status=final_status)
            self._save_workflows()
        title = "Hoàn tất Workflow" if final_status == "completed" else ("Đã dừng Workflow" if final_status == "stopped" else "Lỗi Workflow")
        self._append_timeline(final_status, title, summary)
        self._hooks.emit(
            "on_workflow_event",
            "run_finished",
            {"run_id": str(run_id or ""), "workflow_id": str(target_wf.get("id") or ""), "status": final_status},
        )
        if not was_timer_sleeping:
            if final_status == "completed":
                # Compact & flush any remaining completed nodes from this run
                _done_flush_ids: list[tuple[str, str]] = []
                with self._lock:
                    for _n_done in (target_wf.get("nodes") or []):
                        if not isinstance(_n_done, dict):
                            continue
                        _dnid = str(_n_done.get("id") or "")
                        if not _dnid or _dnid not in flush_candidate_nids or _dnid in other_protected_nodes:
                            continue
                        if _n_done.get("status") in ("running", "waiting_permission", "waiting_gate", "waiting_timer"):
                            continue
                        if _n_done.get("status") == "done" or _dnid in self._clients or int(_n_done.get("tokens_used", 0)) > 0:
                            _dhint = summary if (_n_done.get("type") == "output" and not str(_n_done.get("last_output") or "").strip()) else ""
                            _done_flush_ids.append((_dnid, _dhint))
                for _dnid, _dhint in _done_flush_ids:
                    self.flush_and_compact_node(_dnid, wf=target_wf, summary_hint=_dhint, reason="run_completed")
                self._emit_supervisor_event(
                    "on_complete",
                    target_wf,
                    {
                        "run_id": str(run_id or ""),
                        "node_id": "",
                        "node": None,
                        "status": final_status,
                        "summary": summary,
                        "media": list(media or []),
                        "extra_note": f"Hoàn tất {target_wf.get('name') or target_wf.get('id') or 'Workflow'}",
                    },
                    run_id=str(run_id or ""),
                )
            elif final_status == "error" and emit_error_supervisor:
                self._emit_supervisor_event(
                    "on_error",
                    target_wf,
                    {
                        "run_id": str(run_id or ""),
                        "node_id": "",
                        "node": None,
                        "status": final_status,
                        "summary": summary,
                        "error": summary,
                        "extra_note": "Lỗi Workflow",
                    },
                    run_id=str(run_id or ""),
                )
        self._bump()
        if voice_note:
            self._speak(voice_note, True)

    def send_node_message(
        self,
        node_id: str,
        text: str,
        override_tool_id: str = "",
        override_model_id: str = "",
        workflow_id: str = "",
    ) -> dict[str, Any]:
        self.maybe_reload_workflows()
        nid = str(node_id or "").strip()
        clean = str(text or "").strip()
        req_wid = str(workflow_id or "").strip()
        if not clean:
            return {"ok": False, "error": self._t("message_empty")}
        if nid != "direct":
            if req_wid and req_wid not in self._workflows:
                return {"ok": False, "error": f"workflow_not_found:{req_wid}"}
            target_wf = self._active_wf(req_wid)
            node = self._find_node(nid, target_wf)
            if not node:
                return {"ok": False, "error": self._t("node_not_found", node_id=nid)}
            nid = node["id"]
            req_wid = target_wf["id"]
            if node["type"] == "trigger":
                return self.start_run(clean, force_dispatch=False, workflow_id=req_wid)

        def _worker():
            wf_tok = ACP_REQ_WORKFLOW_ID.set(req_wid) if req_wid else None
            wf_cur: dict[str, Any] | None = None
            node_cur: dict[str, Any] | None = None
            try:
                if nid == "direct":
                    eff_d_tool = str(override_tool_id or self._direct_tool_id or "").strip()
                    eff_d_model = str(override_model_id or self._direct_model_id or "").strip()
                    if eff_d_model.lower().startswith("leader:"):
                        parsed_dt, parsed_dm = parse_leader_model_spec(eff_d_model, eff_d_tool)
                        if parsed_dt.strip().lower() != SCRIPT_TOOL_ID:
                            eff_d_tool = parsed_dt
                        eff_d_model = parsed_dm
                    res = self._execute_tool_for_node(
                        "direct",
                        eff_d_tool,
                        eff_d_model,
                        clean,
                        user_visible_prompt=clean,
                    )
                    if res.get("text"):
                        self._speak(_short_preview(res["text"], 260), True)
                else:
                    wf = self._active_wf(req_wid)
                    wf_cur = wf
                    node_obj = self._find_node(nid, wf)
                    node_cur = node_obj
                    if not node_obj:
                        return
                    with self._lock:
                        prev_st = self._status
                        self._active_nodes.add(nid)
                        if self._status == "idle":
                            self._status = "running"
                    self._bump()
                    eff_node_cwd = self._resolve_node_cwd(node_obj, wf)
                    direct_prompt = clean
                    if node_obj.get("cwd") or node_obj.get("branch_tag"):
                        scope_lbl = str(node_obj.get("branch_tag") or node_obj["title"]).strip()
                        direct_prompt = f"[NHÁNH MÃ NGUỒN]: {scope_lbl} · Thư mục: {eff_node_cwd}\n\n{clean}"
                    # Inject attached Tool/MCP capabilities into 1-1 node chat as well!
                    att_tools = []
                    for e_t in (wf.get("edges") or []):
                        if e_t.get("from_node") == nid:
                            t_node = self._find_node(str(e_t.get("to_node") or ""), wf)
                            if t_node and t_node.get("type") == "tool" and t_node.get("enabled", True):
                                att_tools.append(t_node)
                    if att_tools:
                        t_lines = [
                            f"- [{str(tn.get('branch_tag') or 'TOOL').strip()}] {tn['title']} (`{tn['id']}`): {str(tn.get('system_prompt') or '').strip()}"
                            for tn in att_tools
                        ]
                        direct_prompt += (
                            "\n\n=== CÔNG CỤ & MCP ĐƯỢC GẮN TRỰC TIẾP CHO NODE NÀY ===\n"
                            + "\n".join(t_lines)
                        )
                    eff_tool_id = str(override_tool_id or node_obj["tool_id"] or "").strip()
                    eff_model_id = str(override_model_id or node_obj["model_id"] or "").strip()
                    if eff_model_id.lower().startswith("leader:"):
                        parsed_t, parsed_m = parse_leader_model_spec(eff_model_id, eff_tool_id)
                        if parsed_t.strip().lower() != SCRIPT_TOOL_ID:
                            eff_tool_id = parsed_t
                        eff_model_id = parsed_m
                    res = self._execute_tool_for_node(
                        nid,
                        eff_tool_id,
                        eff_model_id,
                        direct_prompt,
                        system_prompt=node_obj.get("system_prompt") or "",
                        acp_mode=node_obj.get("acp_mode") or "default",
                        user_visible_prompt=clean,
                        cwd=eff_node_cwd,
                        wf=wf,
                    )
                    if att_tools:
                        hay = str(res.get("text") or "").lower()
                        for tn in att_tools:
                            kws = [str(k).strip().lower() for k in (tn.get("tool_match") or []) if str(k).strip()]
                            kws.append(tn["id"].lower())
                            t_title = str(tn.get("title") or "").strip().lower()
                            if t_title:
                                kws.append(t_title)
                            hits = []
                            seen_k: set[str] = set()
                            for k in kws:
                                if k and k not in seen_k and k in hay:
                                    seen_k.add(k)
                                    hits.append(k)
                            if hits:
                                self._set_node_status(tn["id"], "done", f"Đã dùng bởi {node_obj['title']} ({len(hits)} dấu vết)", wf=wf)
                                self._append_node_msg(
                                    tn["id"],
                                    "system",
                                    f"Xác nhận `{node_obj['title']}` ĐÃ SỬ DỤNG công cụ này (khớp dấu vết: {', '.join(hits[:5])}).",
                                    wf=wf,
                                )
                            else:
                                self._set_node_status(tn["id"], "idle", f"Chưa thấy gọi bởi {node_obj['title']}", wf=wf)
                    self._set_node_status(nid, "done", "Đã trả lời", wf=wf)
                    with self._lock:
                        self._active_nodes.discard(nid)
                        if prev_st == "idle" and self._status == "running" and not self._active_nodes:
                            self._status = "idle"
                    self._bump()
                    if res.get("text"):
                        self._speak(_short_preview(res["text"], 260), True)
            except Exception as exc:
                err_str = str(exc) or repr(exc)
                self._append_node_msg(nid, "system", f"Lỗi: {err_str}", wf=wf_cur)
                if nid != "direct":
                    self._set_node_status(nid, "error", _short_preview(err_str, 50), wf=wf_cur)
                    with self._lock:
                        self._active_nodes.discard(nid)
                        if self._status == "running" and not self._active_nodes:
                            self._status = "idle"
                    eff_wf_err = wf_cur if isinstance(wf_cur, dict) else (self._workflows.get(req_wid) if req_wid else None)
                    if isinstance(eff_wf_err, dict):
                        err_node = node_cur or self._find_node(nid, eff_wf_err)
                        self._emit_supervisor_event(
                            "on_error",
                            eff_wf_err,
                            {
                                "run_id": "",
                                "node_id": nid,
                                "node": err_node,
                                "error": err_str,
                                "summary": err_str,
                                "extra_note": f"Lỗi khi gửi lệnh trực tiếp vào Node {(err_node or {}).get('title') or nid}",
                            },
                        )
                    self._bump()
            finally:
                if wf_tok is not None:
                    ACP_REQ_WORKFLOW_ID.reset(wf_tok)

        threading.Thread(target=_worker, daemon=True, name=f"acp-msg-{nid}").start()
        return {"ok": True, "node_id": nid, "workflow_id": req_wid, "state": self.snapshot(workflow_id=req_wid) if req_wid else self.snapshot()}

    def apply_team_member_result(
        self,
        node_id: str,
        actor_name: str,
        output_text: str,
        status: str = "done",
        model_label: str = "",
        provider_label: str = "member_local",
        prompt_preview: str = "",
        tokens_used: int = 0,
        media: list[dict[str, str]] | None = None,
    ) -> dict[str, Any]:
        """Apply a result computed locally on a Team Member PC (`member_local`) to the Leader's graph."""
        nid = str(node_id or "").strip()
        clean_out = str(output_text or "").strip()
        norm_status = str(status or "done").strip().lower()
        if norm_status not in ("done", "error", "idle"):
            norm_status = "done"
        clean_actor = str(actor_name or "Member").strip()[:80]
        clean_model = str(model_label or "").strip()[:80]
        clean_provider = str(provider_label or "member_local").strip()[:60]
        clean_prompt = str(prompt_preview or "").strip()[:2000]
        eff_tokens = max(0, int(tokens_used or 0))
        safe_media: list[dict[str, str]] = []
        for m_item in (media or [])[:ACP_MAX_FORWARD_MEDIA]:
            if isinstance(m_item, dict):
                fn = str(m_item.get("filename") or "").strip()
                url = str(m_item.get("url") or "").strip()
                if fn or url:
                    safe_media.append({"filename": fn, "url": url})

        with self._lock:
            wf = self._active_wf()
            node = self._find_node(nid, wf)
            if not node:
                return {"ok": False, "error": "NODE_NOT_FOUND", "node_id": nid}
            nid = node["id"]
            node_title = str(node.get("title") or nid)
            eff_cwd = self._resolve_node_cwd(node, wf)
            lane_id = self._lane_cache.resolve_lane_id(wf, nid, eff_cwd)

        if clean_prompt:
            self._append_node_msg(
                nid,
                "user",
                clean_prompt,
                meta={
                    "execution_mode": "member_local",
                    "member_name": clean_actor,
                    "provider": clean_provider,
                },
            )
        self._append_node_msg(
            nid,
            "assistant",
            clean_out,
            media=safe_media,
            meta={
                "execution_mode": "member_local",
                "member_name": clean_actor,
                "model_label": clean_model,
                "provider": clean_provider,
            },
        )
        with self._lock:
            wf2 = self._active_wf()
            node2 = self._find_node(nid, wf2)
            if node2 is not None:
                node2["last_output"] = clean_out[:6000]
                node2["last_preview"] = _short_preview(clean_out, 160)
                if eff_tokens > 0:
                    node2["tokens_used"] = int(node2.get("tokens_used") or 0) + eff_tokens
                node2["status"] = norm_status
                lbl_suffix = f"{clean_model} · {clean_actor}" if clean_model else clean_actor
                node2["status_text"] = f"Member Local ({lbl_suffix})"[:80]
                node2["updated_ts"] = round(time.time(), 3)
                self._save_workflows()
        if clean_out:
            try:
                self._lane_cache.record_node_handoff(lane_id, eff_cwd, nid, node_title, clean_out)
            except Exception:
                pass
        self._append_timeline(
            "handoff",
            f"{node_title} · Member Local ({clean_actor})",
            _short_preview(clean_out, 360),
            meta={
                "node_id": nid,
                "execution_mode": "member_local",
                "member_name": clean_actor,
                "model_label": clean_model,
                "provider": clean_provider,
            },
            media=safe_media,
        )
        self._bump()
        return {
            "ok": True,
            "node_id": nid,
            "node_title": node_title,
            "status": norm_status,
            "output_preview": _short_preview(clean_out, 240),
        }

    def _reset_runtime_only_locked(self) -> None:
        for c in list(self._clients.values()):
            try:
                c.close()
            except Exception:
                pass
        self._clients.clear()
        self._client_keys.clear()
        self._ide_node_cids.clear()
        self._status = "idle"
        self._active_nodes.clear()
        self._active_edges.clear()
        self._task_text = ""
        self._run_id = ""
        self._current_loop = 0
        self._checkpoint = {}
        self._master_timeline.clear()
        self._last_summary = ""
        self._last_error = ""
        self._pending_gates.clear()
        self._pending_perms.clear()
        wf = self._active_wf()
        loc_map = _localized_node_type_map(self._get_lang())
        for n in wf["nodes"]:
            n["status"] = "idle"
            n["status_text"] = loc_map.get(n["type"], loc_map["agent"])["description"]
            n["tokens_used"] = 0
            n["tokens_compacted"] = 0
            n["tokens_total"] = 0
            n["context_size"] = 0
            n["last_preview"] = ""
            n["messages"] = []

    def stop_run(self, run_id: str = "", workflow_id: str = "") -> dict[str, Any]:
        req_rid = str(run_id or "").strip()
        req_wid = str(workflow_id or "").strip()
        target_wids: list[str] = []
        target_rids: list[str] = []
        target_edge_ids: set[str] = set()
        stop_all_global = False
        legacy_single_stop = False
        is_target_timer_run = False
        owned_timer_node_ids: set[str] = set()
        sibling_protected_nodes: set[str] = set()
        old_global_cancel_evt: threading.Event | None = None
        with self._lock:
            is_active = (
                bool(self._active_runs_by_id)
                or bool(self._active_runs)
                or self._status in ("running", "awaiting_gate", "awaiting_permission")
                or bool(self._active_nodes)
            )
            cur_rid = str(self._run_id or "")
            cur_wid = str(self._running_workflow_id or self._active_workflow_id or "")

            # Check if requested workflow has an armed timer even when no active run entry is present
            req_wf_has_armed_timer = False
            if req_wid and req_wid in self._workflows:
                req_wf_has_armed_timer = any(
                    isinstance(n, dict) and n.get("type") == "timer" and bool(n.get("timer_armed", False))
                    for n in (self._workflows[req_wid].get("nodes") or [])
                )

            if req_rid:
                matched_rec = self._active_runs_by_id.get(req_rid)
                matched_wid = str((matched_rec or {}).get("workflow_id") or (matched_rec or {}).get("wf_id") or "")
                if matched_rec is not None:
                    if req_wid and matched_wid and req_wid != matched_wid:
                        return {
                            "ok": False,
                            "stopped": False,
                            "error": "workflow_id_mismatch",
                            "requested_workflow_id": req_wid,
                            "active_run_id": req_rid,
                            "running_workflow_id": matched_wid,
                        }
                    target_rids = [req_rid]
                    eff_twid = matched_wid or req_wid or cur_wid
                    target_wids = [eff_twid] if eff_twid else []
                elif self._active_runs_by_id:
                    # Other runs (e.g. sibling sleeping timers `tmr_*`) are active: NEVER fall back to global stop!
                    return {
                        "ok": False,
                        "stopped": False,
                        "error": "run_id_mismatch",
                        "requested_run_id": req_rid,
                        "active_run_id": cur_rid,
                        "running_workflow_id": cur_wid,
                    }
                elif cur_rid and req_rid != cur_rid:
                    return {
                        "ok": False,
                        "stopped": False,
                        "error": "run_id_mismatch",
                        "requested_run_id": req_rid,
                        "active_run_id": cur_rid,
                        "running_workflow_id": cur_wid,
                    }
                elif is_active and cur_rid and req_rid == cur_rid:
                    # Legacy single-run state without `_active_runs_by_id` entry: stop ONLY this run (never global _cancel_evt or armed timers)
                    if req_wid and cur_wid and req_wid != cur_wid:
                        return {
                            "ok": False,
                            "stopped": False,
                            "error": "workflow_id_mismatch",
                            "requested_workflow_id": req_wid,
                            "active_run_id": cur_rid,
                            "running_workflow_id": cur_wid,
                        }
                    target_wids = [req_wid or cur_wid]
                    legacy_single_stop = True
                else:
                    return {
                        "ok": True,
                        "stopped": False,
                        "already_idle": True,
                        "active_run_id": cur_rid,
                        "running_workflow_id": cur_wid,
                        "state": self.snapshot(req_wid),
                    }
            elif req_wid:
                wf_rids = [
                    rid_k
                    for rid_k, r_val in self._active_runs_by_id.items()
                    if str(r_val.get("workflow_id") or r_val.get("wf_id") or "") == req_wid
                ]
                if wf_rids:
                    target_rids = wf_rids
                    target_wids = [req_wid]
                elif req_wf_has_armed_timer:
                    target_wids = [req_wid]
                elif is_active and cur_wid and req_wid != cur_wid:
                    return {
                        "ok": False,
                        "stopped": False,
                        "error": "workflow_id_mismatch",
                        "requested_workflow_id": req_wid,
                        "active_run_id": cur_rid,
                        "running_workflow_id": cur_wid,
                    }
                elif is_active:
                    target_wids = [req_wid]
                    stop_all_global = not bool(self._active_runs_by_id)
            else:
                stop_all_global = True
                target_rids = list(self._active_runs_by_id.keys())
                target_wids = list({
                    str(r_val.get("workflow_id") or r_val.get("wf_id") or "")
                    for r_val in self._active_runs_by_id.values()
                    if (r_val.get("workflow_id") or r_val.get("wf_id"))
                })
                if not target_wids and cur_wid:
                    target_wids = [cur_wid]
                for wid_k, wf_k in self._workflows.items():
                    if wid_k not in target_wids and any(
                        isinstance(n, dict) and n.get("type") == "timer" and bool(n.get("timer_armed", False))
                        for n in (wf_k.get("nodes") or [])
                    ):
                        target_wids.append(wid_k)

            if (req_rid or req_wid) and not is_active and not req_wf_has_armed_timer:
                return {
                    "ok": True,
                    "stopped": False,
                    "already_idle": True,
                    "active_run_id": cur_rid,
                    "running_workflow_id": cur_wid,
                    "state": self.snapshot(req_wid),
                }

            target_node_ids: set[str] = set()
            is_single_run_stop = bool(req_rid and not stop_all_global and (len(target_rids) == 1 or legacy_single_stop))

            # Collect nodes owned by OTHER active runs (including sibling `tmr_*` timers) so single-run stop NEVER touches them!
            if is_single_run_stop:
                for other_rid, other_rec in self._active_runs_by_id.items():
                    if other_rid in target_rids or not isinstance(other_rec, dict):
                        continue
                    if other_rec.get("timer_node_id"):
                        sibling_protected_nodes.add(str(other_rec["timer_node_id"]).strip())
                    for k_o in ("timer_node_ids", "active_nodes", "resume_start_ids"):
                        vo = other_rec.get(k_o)
                        if isinstance(vo, (set, list, tuple)):
                            sibling_protected_nodes.update(str(x).strip() for x in vo if str(x).strip())

            for rid_t in target_rids:
                r_rec = self._active_runs_by_id.get(rid_t)
                if r_rec and isinstance(r_rec.get("cancel_evt"), threading.Event):
                    r_rec["cancel_evt"].set()
                if is_single_run_stop and isinstance(r_rec, dict):
                    is_target_timer_run = bool(
                        rid_t.startswith("tmr_")
                        or bool(r_rec.get("timer_sleeping", False))
                        or bool(r_rec.get("is_timer_run", False))
                        or bool(r_rec.get("timer_node_id"))
                        or bool(r_rec.get("timer_node_ids"))
                    )
                    target_node_ids.update(str(x) for x in (r_rec.get("active_nodes") or ()) if x)
                    target_edge_ids.update(str(x) for x in (r_rec.get("active_edges") or ()) if x)
                    if is_target_timer_run:
                        if r_rec.get("timer_node_id"):
                            tid_own = str(r_rec["timer_node_id"]).strip()
                            target_node_ids.add(tid_own)
                            owned_timer_node_ids.add(tid_own)
                        for tk in ("timer_node_ids", "resume_start_ids"):
                            tv = r_rec.get(tk)
                            if isinstance(tv, (set, list, tuple)):
                                for x in tv:
                                    sx = str(x).strip()
                                    if sx:
                                        target_node_ids.add(sx)
                                        owned_timer_node_ids.add(sx)

            if is_single_run_stop:
                if not is_target_timer_run:
                    # Stopping a normal run MUST NEVER disarm or touch ANY sibling timer node!
                    for tw in target_wids:
                        wf_t = self._workflows.get(tw)
                        if wf_t:
                            for n in (wf_t.get("nodes") or []):
                                if isinstance(n, dict) and n.get("type") == "timer" and n.get("id"):
                                    sibling_protected_nodes.add(str(n["id"]))
                    target_node_ids -= sibling_protected_nodes
                    if legacy_single_stop:
                        target_node_ids.update(nid_a for nid_a in self._active_nodes if nid_a not in sibling_protected_nodes)
                else:
                    owned_timer_node_ids -= sibling_protected_nodes
                    target_node_ids -= sibling_protected_nodes
                    for tw in target_wids:
                        wf_t = self._workflows.get(tw)
                        if wf_t:
                            for nid_t in owned_timer_node_ids:
                                self._disarm_workflow_timers_locked(wf_t, node_id=nid_t)
            else:
                for tw in target_wids:
                    wf_t = self._workflows.get(tw)
                    if wf_t:
                        for n in (wf_t.get("nodes") or []):
                            if isinstance(n, dict) and n.get("id"):
                                target_node_ids.add(str(n["id"]))
                        self._disarm_workflow_timers_locked(wf_t)

            if stop_all_global:
                # Rotate global fallback event atomically ONLY for explicit global stop_run() (NEVER for single run_id stop!)
                old_global_cancel_evt = self._cancel_evt
                self._cancel_evt = threading.Event()

        if old_global_cancel_evt is not None:
            old_global_cancel_evt.set()
        with self._lock:
            for gid, (evt, box) in list(self._gate_events.items()):
                g_rec = self._pending_gates.get(gid) or {}
                g_rid = str(g_rec.get("run_id") or "")
                match_gate = (
                    stop_all_global
                    or (is_single_run_stop and g_rid and g_rid == req_rid)
                    or (
                        (not is_single_run_stop or not g_rid)
                        and (
                            (g_rec.get("node_id") in target_node_ids)
                            or (not is_single_run_stop and not g_rec.get("node_id"))
                        )
                    )
                )
                if match_gate:
                    box["approved"] = False
                    evt.set()
            for pid, (evt, box) in list(self._perm_events.items()):
                p_rec = self._pending_perms.get(pid) or {}
                p_rid = str(p_rec.get("run_id") or "")
                match_perm = (
                    stop_all_global
                    or (is_single_run_stop and p_rid and p_rid == req_rid)
                    or (
                        (not is_single_run_stop or not p_rid)
                        and (
                            (p_rec.get("node_id") in target_node_ids)
                            or (not is_single_run_stop and not p_rec.get("node_id"))
                        )
                    )
                )
                if match_perm:
                    box["allow"] = False
                    evt.set()
            clients = [
                cli for nid_c, cli in list(self._clients.items())
                if stop_all_global or nid_c in target_node_ids
            ]
            ide_cids = list(self._ide_waiters.keys()) if stop_all_global else [
                cid_i for nid_i, cid_i in self._ide_node_cids.items() if nid_i in target_node_ids
            ]
            for cid_w, (evt, _) in list(self._ide_waiters.items()):
                if stop_all_global or cid_w in ide_cids:
                    evt.set()
        for c in clients:
            try:
                c.cancel()
            except Exception:
                pass
        if self._ag_bridge is not None and hasattr(self._ag_bridge, "cancel_active_tasks"):
            for cid in ide_cids:
                try:
                    self._ag_bridge.cancel_active_tasks(target_cid=cid)
                except Exception:
                    pass
        with self._lock:
            prev_rid = str(req_rid or self._run_id or "")
            prev_wid = str(req_wid or (target_wids[0] if target_wids else "") or self._running_workflow_id or self._active_workflow_id or "")
            timer_stop_lbl = self._t("timer_status_stopped")
            for rid_t in target_rids:
                self._active_runs_by_id.pop(rid_t, None)
            remaining_active_nodes: set[str] = set()
            remaining_active_edges: set[str] = set()
            for ar in self._active_runs_by_id.values():
                remaining_active_nodes.update(ar.get("active_nodes") or ())
                remaining_active_edges.update(ar.get("active_edges") or ())
                if ar.get("timer_node_id"):
                    remaining_active_nodes.add(str(ar["timer_node_id"]))
            for tw in target_wids:
                wf_t = self._workflows.get(tw)
                if wf_t:
                    if is_single_run_stop:
                        if is_target_timer_run:
                            for nid_t in owned_timer_node_ids:
                                self._disarm_workflow_timers_locked(wf_t, node_id=nid_t)
                    else:
                        self._disarm_workflow_timers_locked(wf_t)
                    for n in (wf_t.get("nodes") or []):
                        if isinstance(n, dict):
                            nid_n = str(n.get("id") or "")
                            if is_single_run_stop and (nid_n not in target_node_ids or nid_n in sibling_protected_nodes):
                                continue
                            if is_single_run_stop and not is_target_timer_run and n.get("type") == "timer":
                                continue
                            if nid_n not in remaining_active_nodes:
                                self._active_nodes.discard(nid_n)
                                if n.get("status") in ("running", "waiting_permission", "waiting_gate", "waiting_timer"):
                                    n["status"] = "stopped"
                                    n["status_text"] = timer_stop_lbl if n.get("type") == "timer" else "Đã dừng"
                    if is_single_run_stop:
                        for eid_t in target_edge_ids:
                            if eid_t not in remaining_active_edges:
                                self._active_edges.discard(eid_t)
                    else:
                        for e in (wf_t.get("edges") or []):
                            if isinstance(e, dict) and e.get("id") and str(e["id"]) not in remaining_active_edges:
                                self._active_edges.discard(str(e["id"]))
            if stop_all_global:
                self._active_runs_by_id.clear()
                self._active_runs.clear()
                self._active_nodes.clear()
                self._active_edges.clear()
                self._pending_gates.clear()
                self._pending_perms.clear()
                self._status = "stopped"
                self._running_workflow_id = ""
            else:
                if legacy_single_stop:
                    self._active_nodes.difference_update(target_node_ids)
                self._sync_global_status_locked("stopped")
            self._save_workflows()
        self._bump()
        return {"ok": True, "stopped": True, "run_id": prev_rid, "workflow_id": prev_wid, "state": self.snapshot(req_wid)}

    def rollback_last_checkpoint(self) -> dict[str, Any]:
        with self._lock:
            cp = dict(self._checkpoint)
            cwd = self._active_wf().get("cwd", self._default_cwd)
        ok, msg = rollback_git_checkpoint(cwd, cp)
        self._append_timeline("rollback", "Hoàn tác Git", msg, {"ok": ok})
        if ok:
            self._speak("Tôi đã hoàn tác mã nguồn về chốt Git an toàn.", True)
        return {"ok": ok, "msg": msg, "state": self.snapshot()}

    def reset_node_session(self, node_id: str) -> dict[str, Any]:
        """Reset a single Node's live ACP session, token usage, and message history back to 0 tok without wiping other nodes."""
        nid = str(node_id or "").strip()
        with self._lock:
            wf = self._active_wf()
            node = self._find_node(nid, wf)
            if not node:
                return {"ok": False, "error": f"Không tìm thấy Node: {nid}"}
            real_id = node["id"]
            old_cli = self._clients.pop(real_id, None)
            self._client_keys.pop(real_id, None)
            self._ide_node_cids.pop(real_id, None)
            self._active_nodes.discard(real_id)
            if old_cli is not None:
                try:
                    old_cli.close()
                except Exception:
                    pass
            node["tokens_used"] = 0
            node["tokens_compacted"] = 0
            node["tokens_total"] = 0
            node["context_size"] = 0
            loc_map = _localized_node_type_map(self._get_lang())
            node["status"] = "idle"
            node["status_text"] = loc_map.get(node["type"], loc_map["agent"])["description"]
            node["last_preview"] = ""
            node["last_output"] = ""
            node["last_media"] = []
            node["messages"] = []
            wf["updated_ts"] = round(time.time(), 3)
            self._save_workflows()
        self._append_timeline("system", f"Xả ngữ cảnh · {node['title']}", "Đã làm mới phiên ngữ cảnh của Node về 0 tok.")
        self._bump()
        return {"ok": True, "node_id": real_id, "state": self.snapshot()}

    def reset_session(self) -> dict[str, Any]:
        self.stop_run()
        with self._lock:
            self._reset_runtime_only_locked()
        self._bump()
        return {"ok": True, "state": self.snapshot()}

    def shutdown(self) -> None:
        self._watch_stop_evt.set()
        for thr in (self._watch_thread, getattr(self, "_idle_reaper_thread", None)):
            if thr is not None and thr.is_alive():
                try:
                    thr.join(timeout=1.5)
                except Exception:
                    pass
        self.stop_run()
        with self._lock:
            clients = list(self._clients.values())
            self._clients.clear()
        for c in clients:
            try:
                c.close()
            except Exception:
                pass


# 100% Backward-compatible class aliases
AcpOrchestrator = HeyDaniACPManager
HeyDaniAcpOrchestrator = HeyDaniACPManager
