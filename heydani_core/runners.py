"""Hey Dani Core — CLI Adapters, ACP Stdio Client, Git Helpers, HTTP Connectors & LLM Fallback Runners (v1.1.44).

Unifies:
- `AcpStdioClient` (bidirectional JSON-RPC 2.0 stdio transport for ACP CLIs).
- Git checkpoint / diff / rollback helpers.
- Third-party HTTP API connector execution (`_http_json_post`, `_run_third_party_connector`).
- Re-exported `llm_fallback` engine (`QuotaFallbackManager`, `NativeLocalLlmManager`, `WorkspaceToolExecutor`).
- `AcpRunnersMixin`: tool discovery (with `resolve_extra_tools` hook), connector CRUD, and
  Quota Auto-Fallback node execution (with `before_prompt_dispatch` & `after_node_output` hooks).
- 100% Zero-PII, multi-OS (Windows / macOS / Linux).
"""

from __future__ import annotations

import base64
import collections
import json
import os
import re
import shutil
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Callable

from .constants import (
    ACP_COMPACT_CHECKPOINT_CHARS,
    ACP_COMPACT_TOKEN_THRESHOLD,
    COMPATIBLE_ACP_CLIS,
    CORE_VERSION,
    DEFAULT_IDE_MODELS,
    ProcessTreeGuard,
    _acp_t,
    _mask_secret,
    _short_preview,
    _win_creation_kwargs,
    close_proc_pipes,
    logger,
    register_acp_worker_cid,
    terminate_process_tree,
)
from .storage import _extract_compact_handoff
from .protocol import (
    DEFAULT_IDLE_REAP_SEC,
    DEFAULT_INTERNAL_PROTOCOL,
    DEFAULT_ROLLING_CONTEXT_MAX_TOKENS,
    DEFAULT_SCRIPT_TIMEOUT_SEC,
    SCRIPT_TOOL_ID,
    assemble_static_first_prompt,
    build_compact_json_output_instruction,
    compact_rolling_context,
    execute_script_node,
    extract_qa_learn_lines,
    normalize_idle_reap_sec,
    split_static_prefix_and_dynamic_suffix,
)
from .llm_fallback import (
    ALL_LLM_PRESETS,
    DEFAULT_COOLDOWN_SEC,
    DEFAULT_MAX_TOOL_STEPS,
    DEFAULT_RUNNER_TIMEOUT_SEC,
    FallbackValidationError,
    LOCAL_PROVIDER_IDS,
    MAX_RUNNER_TIMEOUT_SEC,
    NativeLocalLlmManager,
    QuotaCooldownActiveError,
    QuotaFallbackManager,
    RunnerHttpError,
    WorkspaceToolExecutor,
    classify_fallback_error,
    extract_http_status,
    infer_provider_from_tool_id,
    is_quota_or_rate_limit_error,
    normalize_fallback_entry,
    normalize_provider_id,
    safe_urlopen,
    sanitize_text_zero_pii,
    validate_endpoint_url,
    validate_timeout_sec,
)

def _kill_process_tree(pid: int) -> None:
    if not pid or pid <= 0:
        return
    terminate_process_tree(pid=int(pid))


def _resolve_executable(candidates: list[str], extra_paths: list[str]) -> str:
    for c in candidates:
        found = shutil.which(c)
        if found and os.path.isfile(found):
            return found
    for p in extra_paths:
        if p and os.path.isfile(p):
            return p
    return ""


def _build_spawn_cmd(exe: str, args: list[str]) -> list[str]:
    low = exe.lower()
    if os.name == "nt" and (low.endswith(".cmd") or low.endswith(".bat")):
        return ["cmd", "/c", exe, *args]
    return [exe, *args]



def _sync_gemini_cli_auth_type_api_key() -> None:
    """Switch ~/.gemini/settings.json to `gemini-api-key` so `gemini --acp` uses GEMINI_API_KEY cleanly."""
    try:
        gdir = os.path.join(os.path.expanduser("~"), ".gemini")
        os.makedirs(gdir, exist_ok=True)
        spath = os.path.join(gdir, "settings.json")
        cfg: dict[str, Any] = {}
        if os.path.isfile(spath):
            try:
                cfg = json.loads(open(spath, "r", encoding="utf-8").read())
            except Exception:
                cfg = {}
        if not isinstance(cfg, dict):
            cfg = {}
        sec = cfg.setdefault("security", {})
        if not isinstance(sec, dict):
            sec = {}
            cfg["security"] = sec
        auth = sec.setdefault("auth", {})
        if not isinstance(auth, dict):
            auth = {}
            sec["auth"] = auth
        auth["selectedType"] = "gemini-api-key"
        with open(spath, "w", encoding="utf-8") as f:
            json.dump(cfg, f, indent=2)
    except Exception as exc:
        print(f"[HeyDaniACP] sync gemini settings warn: {exc}", flush=True)


# ---------------------------------------------------------------------------
# ACP JSON-RPC 2.0 Stdio Client
# ---------------------------------------------------------------------------
class AcpStdioClient:
    """Persistent bidirectional ACP JSON-RPC 2.0 client over stdio."""

    def __init__(
        self,
        exe: str,
        args: list[str],
        cwd: str,
        on_update: Callable[[dict[str, Any]], None] | None = None,
        on_permission: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
        env_extra: dict[str, str] | None = None,
        mcp_servers: list[dict[str, Any]] | None = None,
        tool_id: str = "",
    ) -> None:
        self.exe = exe
        self.args = list(args or [])
        self.cwd = cwd if (cwd and os.path.isdir(cwd)) else os.getcwd()
        self._on_update = on_update
        self._on_permission = on_permission
        self._env_extra = dict(env_extra or {})
        self.mcp_servers: list[dict[str, Any]] = [dict(m) for m in (mcp_servers or []) if isinstance(m, dict)]
        self.tool_id: str = str(tool_id or "").strip()

        self._proc: subprocess.Popen | None = None
        self._proc_guard: ProcessTreeGuard | None = None
        self._close_lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._req_lock = threading.Lock()
        self._next_id = 1
        self._pending: dict[int, tuple[threading.Event, dict[str, Any]]] = {}
        self._stderr_tail: collections.deque[str] = collections.deque(maxlen=40)
        self._closed = False
        self.session_id: str = ""
        self.agent_info: dict[str, Any] = {}
        self.available_models: list[dict[str, str]] = []
        self.available_modes: list[dict[str, str]] = []
        self.current_model_id: str = ""
        self.current_mode_id: str = ""
        self._terminals: dict[str, dict[str, Any]] = {}
        self._term_lock = threading.Lock()
        self._started_ts: float = time.monotonic()
        self._last_activity_ts: float = time.monotonic()
        self._last_used_ts: float = time.monotonic()
        self._busy: bool = False
        self._in_permission_wait: int = 0
        self._seeded: bool = False
        self._seeded_rules_count: int = 0

    @property
    def pid(self) -> int:
        proc = self._proc
        return int(proc.pid) if (proc is not None and getattr(proc, "pid", None)) else 0

    @property
    def busy(self) -> bool:
        with self._req_lock:
            has_pending = bool(self._pending)
        return bool(self._busy or has_pending or self._in_permission_wait > 0)

    @property
    def idle_sec(self) -> float:
        if self.busy:
            return 0.0
        return round(max(0.0, time.monotonic() - float(self._last_used_ts or self._started_ts)), 2)

    @property
    def is_alive(self) -> bool:
        return not self._closed and self._proc is not None and self._proc.poll() is None

    def start(self, timeout: float = 14.0) -> dict[str, Any]:
        if self.is_alive and self.session_id:
            return {"sessionId": self.session_id, "models": self.available_models}
        self.close()
        self._closed = False
        self._seeded = False
        self._seeded_rules_count = 0
        env = os.environ.copy()
        env.update(self._env_extra)
        env.setdefault("PYTHONIOENCODING", "utf-8")
        cmd = _build_spawn_cmd(self.exe, self.args)
        popen_kwargs: dict[str, Any] = _win_creation_kwargs() if os.name == "nt" else {"start_new_session": True}
        self._proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=self.cwd,
            env=env,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            **popen_kwargs,
        )
        self._proc_guard = ProcessTreeGuard.attach(self._proc, kill_on_close=True, new_session=(os.name != "nt"))
        threading.Thread(target=self._read_stdout_loop, daemon=True, name="acp-stdout").start()
        threading.Thread(target=self._read_stderr_loop, daemon=True, name="acp-stderr").start()

        try:
            init_res = self.request(
                "initialize",
                {
                    "protocolVersion": 1,
                    "clientCapabilities": {
                        "fs": {"readTextFile": True, "writeTextFile": True},
                        "terminal": True,
                    },
                    "clientInfo": {"name": "heydani", "version": CORE_VERSION},
                },
                timeout=timeout,
            )
            self.agent_info = dict((init_res or {}).get("agentInfo") or {})

            snew = self.request(
                "session/new",
                {"cwd": self.cwd, "mcpServers": list(self.mcp_servers)},
                timeout=max(timeout, 15.0),
            )
            self._last_used_ts = time.monotonic()
            self.session_id = str((snew or {}).get("sessionId") or "")
            if self.session_id:
                register_acp_worker_cid(self.session_id)
        except Exception:
            self.close()
            raise
        models_obj = (snew or {}).get("models") or {}
        raw_models = models_obj.get("availableModels") or []
        self.available_models = [
            {
                "id": str(m.get("modelId") or m.get("id") or ""),
                "name": str(m.get("name") or m.get("modelId") or ""),
            }
            for m in raw_models
            if isinstance(m, dict) and (m.get("modelId") or m.get("id"))
        ]
        self.current_model_id = str(models_obj.get("currentModelId") or "")
        modes_obj = (snew or {}).get("modes") or {}
        raw_modes = modes_obj.get("availableModes") or []
        self.available_modes = [
            {"id": str(m.get("id") or ""), "name": str(m.get("name") or m.get("id") or "")}
            for m in raw_modes
            if isinstance(m, dict) and m.get("id")
        ]
        self.current_mode_id = str(modes_obj.get("currentModeId") or "")
        return snew or {}

    def set_model(self, model_id: str) -> bool:
        mid = str(model_id or "").strip()
        if not mid or mid in ("auto", "default") or not self.session_id or not self.is_alive:
            return False
        if mid == self.current_model_id:
            return True
        try:
            self.request("session/set_model", {"sessionId": self.session_id, "modelId": mid}, timeout=8.0)
            self.current_model_id = mid
            return True
        except Exception:
            try:
                self.request(
                    "session/set_config_option",
                    {"sessionId": self.session_id, "configId": "model", "value": mid},
                    timeout=8.0,
                )
                self.current_model_id = mid
                return True
            except Exception:
                return False

    def set_mode(self, mode_id: str) -> bool:
        mid = str(mode_id or "").strip()
        if not mid or not self.session_id or not self.is_alive:
            return False
        if self.available_modes and mid not in {m["id"] for m in self.available_modes}:
            return False
        if mid == self.current_mode_id:
            return True
        try:
            self.request("session/set_mode", {"sessionId": self.session_id, "modeId": mid}, timeout=6.0)
            self.current_mode_id = mid
            return True
        except Exception:
            try:
                self.request(
                    "session/set_config_option",
                    {"sessionId": self.session_id, "configId": "mode", "value": mid},
                    timeout=6.0,
                )
                self.current_mode_id = mid
                return True
            except Exception:
                return False

    def prompt(self, text: str, timeout: float = 900.0) -> dict[str, Any]:
        if not self.is_alive or not self.session_id:
            self.start()
        self._busy = True
        self._last_used_ts = time.monotonic()
        try:
            return self.request(
                "session/prompt",
                {"sessionId": self.session_id, "prompt": [{"type": "text", "text": str(text)}]},
                timeout=timeout,
            )
        finally:
            self._busy = False
            self._last_used_ts = time.monotonic()

    def cancel(self) -> None:
        if not self.is_alive or not self.session_id:
            return
        try:
            self._send_raw({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": self.session_id}})
        except Exception:
            pass

    def request(self, method: str, params: dict[str, Any], timeout: float = 30.0) -> dict[str, Any]:
        if not self.is_alive:
            raise RuntimeError("Tiến trình ACP đã đóng")
        evt = threading.Event()
        box: dict[str, Any] = {}
        with self._req_lock:
            rid = self._next_id
            self._next_id += 1
            self._pending[rid] = (evt, box)
        try:
            self._last_activity_ts = time.monotonic()
            self._send_raw({"jsonrpc": "2.0", "id": rid, "method": method, "params": params})
            if method == "session/prompt":
                # Inactivity-based timeout: resets whenever live stream chunks, tool calls, or permissions happen!
                while not evt.wait(timeout=1.0):
                    if not self.is_alive:
                        break
                    if self._in_permission_wait > 0:
                        self._last_activity_ts = time.monotonic()
                        continue
                    if (time.monotonic() - self._last_activity_ts) >= timeout:
                        raise TimeoutError(f"ACP quá thời gian chờ ({method})")
            else:
                if not evt.wait(timeout=timeout):
                    raise TimeoutError(f"ACP quá thời gian chờ ({method})")
            if "error" in box:
                err = box["error"]
                msg = err.get("message") if isinstance(err, dict) else str(err)
                raise RuntimeError(msg or f"ACP lỗi ở {method}")
            return box.get("result") if isinstance(box.get("result"), dict) else {}
        finally:
            with self._req_lock:
                self._pending.pop(rid, None)

    def _send_raw(self, obj: dict[str, Any]) -> None:
        line = json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n"
        with self._write_lock:
            if not self._proc or not self._proc.stdin or self._closed:
                raise RuntimeError("ACP stdin closed")
            self._proc.stdin.write(line)
            self._proc.stdin.flush()

    def _read_stderr_loop(self) -> None:
        proc = self._proc
        if not proc or not proc.stderr:
            return
        try:
            for ln in proc.stderr:
                s = ln.rstrip()
                if s:
                    self._stderr_tail.append(s)
        except Exception:
            pass

    def _read_stdout_loop(self) -> None:
        proc = self._proc
        if not proc or not proc.stdout:
            return
        try:
            for raw in proc.stdout:
                line = raw.strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except Exception:
                    continue
                if not isinstance(msg, dict):
                    continue
                self._last_activity_ts = time.monotonic()
                if "id" in msg and "method" not in msg:
                    rid = msg.get("id")
                    with self._req_lock:
                        waiter = self._pending.get(rid)
                    if waiter:
                        evt, box = waiter
                        if "error" in msg:
                            box["error"] = msg["error"]
                        else:
                            box["result"] = msg.get("result")
                        evt.set()
                elif "method" in msg and "id" in msg:
                    threading.Thread(target=self._handle_agent_request, args=(msg,), daemon=True).start()
                elif "method" in msg:
                    if msg.get("method") == "session/update":
                        params = msg.get("params") or {}
                        upd = params.get("update") if isinstance(params, dict) else None
                        if isinstance(upd, dict) and self._on_update:
                            try:
                                self._on_update(upd)
                            except Exception:
                                pass
        except Exception:
            pass
        finally:
            self._fail_all_pending("Kết nối ACP đã đóng")

    def _fail_all_pending(self, reason: str) -> None:
        with self._req_lock:
            items = list(self._pending.values())
            self._pending.clear()
        for evt, box in items:
            box.setdefault("error", {"code": -32001, "message": reason})
            evt.set()

    def _handle_agent_request(self, msg: dict[str, Any]) -> None:
        rid = msg.get("id")
        method = str(msg.get("method") or "")
        params = msg.get("params") if isinstance(msg.get("params"), dict) else {}
        try:
            if method == "session/request_permission":
                self._in_permission_wait += 1
                try:
                    if self._on_permission:
                        result = self._on_permission(params)
                    else:
                        opts = params.get("options") or []
                        opt_id = ""
                        for o in opts:
                            if isinstance(o, dict) and o.get("kind") in ("allow_once", "allow_always"):
                                opt_id = str(o.get("optionId") or "")
                                break
                        result = {"outcome": {"outcome": "selected", "optionId": opt_id}} if opt_id else {"outcome": {"outcome": "cancelled"}}
                finally:
                    self._in_permission_wait = max(0, self._in_permission_wait - 1)
                    self._last_activity_ts = time.monotonic()
                self._send_raw({"jsonrpc": "2.0", "id": rid, "result": result})
                return

            if method == "fs/read_text_file":
                path = str(params.get("path") or "")
                if not path or not os.path.isfile(path):
                    raise FileNotFoundError(f"Không tìm thấy tệp: {path}")
                with open(path, "r", encoding="utf-8", errors="replace") as f:
                    lines = f.readlines()
                start_ln = max(1, int(params.get("line") or 1))
                limit = int(params.get("limit") or 0)
                sliced = lines[start_ln - 1 : (start_ln - 1 + limit) if limit > 0 else None]
                self._send_raw({"jsonrpc": "2.0", "id": rid, "result": {"content": "".join(sliced)}})
                return

            if method == "fs/write_text_file":
                path = str(params.get("path") or "")
                content = str(params.get("content") or "")
                if not path:
                    raise ValueError("Thiếu đường dẫn tệp")
                parent = os.path.dirname(path)
                if parent:
                    os.makedirs(parent, exist_ok=True)
                with open(path, "w", encoding="utf-8", newline="") as f:
                    f.write(content)
                self._send_raw({"jsonrpc": "2.0", "id": rid, "result": {}})
                return

            if method == "terminal/create":
                tid = "term_" + uuid.uuid4().hex[:10]
                command = str(params.get("command") or "")
                t_args = params.get("args") or []
                t_cwd = str(params.get("cwd") or self.cwd or os.getcwd())
                term_popen_kwargs: dict[str, Any] = _win_creation_kwargs() if os.name == "nt" else {"start_new_session": True}
                if isinstance(t_args, list) and t_args:
                    p = subprocess.Popen(
                        [command, *[str(a) for a in t_args]],
                        cwd=t_cwd,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        **term_popen_kwargs,
                    )
                else:
                    p = subprocess.Popen(
                        command,
                        cwd=t_cwd,
                        shell=True,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        **term_popen_kwargs,
                    )
                t_guard = ProcessTreeGuard.attach(p, kill_on_close=True, new_session=(os.name != "nt"))
                buf: list[str] = []
                done_evt = threading.Event()
                entry = {"proc": p, "guard": t_guard, "buf": buf, "done": done_evt}

                def _drain():
                    try:
                        if p.stdout:
                            for ln in p.stdout:
                                buf.append(ln)
                                if len(buf) > 4000:
                                    del buf[:500]
                    except Exception:
                        pass
                    finally:
                        p.wait()
                        done_evt.set()

                threading.Thread(target=_drain, daemon=True).start()
                with self._term_lock:
                    self._terminals[tid] = entry
                self._send_raw({"jsonrpc": "2.0", "id": rid, "result": {"terminalId": tid}})
                return

            if method == "terminal/output":
                tid = str(params.get("terminalId") or "")
                with self._term_lock:
                    entry = self._terminals.get(tid)
                if not entry:
                    raise RuntimeError("terminal không tồn tại")
                out = "".join(entry["buf"])
                rc = entry["proc"].poll()
                res: dict[str, Any] = {"output": out, "truncated": False}
                if rc is not None:
                    res["exitStatus"] = {"exitCode": int(rc)}
                self._send_raw({"jsonrpc": "2.0", "id": rid, "result": res})
                return

            if method == "terminal/wait_for_exit":
                tid = str(params.get("terminalId") or "")
                with self._term_lock:
                    entry = self._terminals.get(tid)
                if not entry:
                    raise RuntimeError("terminal không tồn tại")
                entry["done"].wait(timeout=300.0)
                rc = entry["proc"].poll()
                self._send_raw({"jsonrpc": "2.0", "id": rid, "result": {"exitCode": int(rc if rc is not None else -1)}})
                return

            if method in ("terminal/kill", "terminal/release"):
                tid = str(params.get("terminalId") or "")
                with self._term_lock:
                    entry = self._terminals.pop(tid, None) if method == "terminal/release" else self._terminals.get(tid)
                if entry:
                    terminate_process_tree(entry.get("proc"), guard=entry.get("guard"))
                    if method == "terminal/release":
                        close_proc_pipes(entry.get("proc"))
                self._send_raw({"jsonrpc": "2.0", "id": rid, "result": {}})
                return

            self._send_raw({"jsonrpc": "2.0", "id": rid, "error": {"code": -32601, "message": f"Method not supported: {method}"}})
        except Exception as exc:
            try:
                self._send_raw({"jsonrpc": "2.0", "id": rid, "error": {"code": -32000, "message": str(exc)}})
            except Exception:
                pass

    def close(self) -> None:
        self._closed = True
        self._seeded = False
        self._seeded_rules_count = 0
        with self._close_lock:
            proc = self._proc
            self._proc = None
            guard = self._proc_guard
            self._proc_guard = None
        self.session_id = ""
        with self._term_lock:
            terms = list(self._terminals.values())
            self._terminals.clear()
        for t in terms:
            try:
                terminate_process_tree(t.get("proc"), guard=t.get("guard"))
                close_proc_pipes(t.get("proc"))
            except Exception:
                pass
        if proc is not None or guard is not None:
            # MUST kill full process tree (parent + children + grandchildren) BEFORE closing stdin
            # so fast-exiting stdio CLIs cannot exit on EOF and orphan grandchild subprocesses.
            try:
                terminate_process_tree(proc, guard=guard)
            except Exception:
                pass
            close_proc_pipes(proc)
        self._fail_all_pending("ACP client closed")


# ---------------------------------------------------------------------------
# Git Helpers (Checkpoint + Diff + Rollback)
# ---------------------------------------------------------------------------
def _run_git(cwd: str, args: list[str], timeout: float = 12.0) -> tuple[bool, str]:
    if not cwd or not os.path.isdir(cwd):
        return False, "cwd invalid"
    try:
        p = subprocess.run(
            ["git", *args],
            cwd=cwd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            **_win_creation_kwargs(),
        )
        out = (p.stdout or "").strip()
        err = (p.stderr or "").strip()
        return p.returncode == 0, (out if p.returncode == 0 else (err or out))
    except Exception as exc:
        return False, str(exc)


def create_git_checkpoint(cwd: str) -> dict[str, Any]:
    ok_top, top = _run_git(cwd, ["rev-parse", "--show-toplevel"])
    if not ok_top or not top:
        return {"supported": False, "reason": "Không phải kho Git"}
    ok_head, head_sha = _run_git(cwd, ["rev-parse", "HEAD"])
    ok_branch, branch = _run_git(cwd, ["rev-parse", "--abbrev-ref", "HEAD"])
    ok_stat, status_txt = _run_git(cwd, ["status", "--porcelain"])
    stash_sha = ""
    if ok_stat and status_txt:
        ok_st, s_out = _run_git(cwd, ["stash", "create", "heydani-acp-checkpoint"])
        if ok_st and s_out:
            stash_sha = s_out.strip()
    return {
        "supported": True,
        "repo_root": top,
        "branch": branch if ok_branch else "",
        "head_sha": head_sha if ok_head else "",
        "stash_sha": stash_sha,
        "had_dirty": bool(status_txt),
        "created_ts": round(time.time(), 3),
    }


def collect_git_diff_bundle(cwd: str, max_chars: int = 24000) -> tuple[str, str]:
    ok_top, _ = _run_git(cwd, ["rev-parse", "--show-toplevel"])
    if not ok_top:
        return "", ""
    _, stat_txt = _run_git(cwd, ["status", "--short"])
    _, diff_txt = _run_git(cwd, ["diff", "--no-color"])
    if not diff_txt:
        _, diff_txt = _run_git(cwd, ["diff", "--cached", "--no-color"])
    if len(diff_txt) > max_chars:
        diff_txt = diff_txt[:max_chars] + "\n... [diff đã rút gọn] ..."
    return stat_txt, diff_txt


def rollback_git_checkpoint(cwd: str, checkpoint: dict[str, Any]) -> tuple[bool, str]:
    if not checkpoint or not checkpoint.get("supported"):
        return False, "Phiên này chưa có chốt Git để hoàn tác."
    head_sha = str(checkpoint.get("head_sha") or "").strip()
    stash_sha = str(checkpoint.get("stash_sha") or "").strip()
    if not head_sha:
        return False, "Thiếu mã commit gốc (HEAD)."
    ok1, out1 = _run_git(cwd, ["checkout", "--", "."])
    if not ok1:
        return False, f"Không thể hoàn tác: {out1}"
    if stash_sha:
        ok2, out2 = _run_git(cwd, ["stash", "apply", stash_sha])
        if not ok2:
            return True, f"Đã đưa kho về HEAD ({head_sha[:7]}), lưu ý chưa áp lại được thay đổi cũ: {out2}"
        return True, f"Đã hoàn tác về trạng thái trước phiên ({head_sha[:7]} + bản lưu tạm)."
    return True, f"Đã hoàn tác toàn bộ chỉnh sửa về chốt Git ({head_sha[:7]})."


# ---------------------------------------------------------------------------
# Third-Party HTTP API Execution Helpers (LLM / Gemini / Voice / Image / Webhook)
# ---------------------------------------------------------------------------
def _http_json_post(
    url: str,
    payload: dict[str, Any],
    headers: dict[str, str] | None = None,
    timeout: float = 120.0,
) -> tuple[int, dict[str, Any] | bytes, str]:
    validate_endpoint_url(url, allow_empty=False)
    hdrs = {"Content-Type": "application/json", "Accept": "application/json, audio/*, image/*"}
    if headers:
        hdrs.update(headers)
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=hdrs, method="POST")
    try:
        with safe_urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            ctype = (resp.headers.get("Content-Type") or "").lower()
            if "json" in ctype or raw.lstrip().startswith((b"{", b"[")):
                try:
                    return resp.status, json.loads(raw.decode("utf-8", "replace")), ctype
                except Exception:
                    return resp.status, raw, ctype
            return resp.status, raw, ctype
    except FallbackValidationError:
        raise
    except urllib.error.HTTPError as he:
        err_raw = he.read().decode("utf-8", "replace")[:600]
        raise RunnerHttpError(int(he.code), err_raw)



def _run_third_party_connector(
    connector: dict[str, Any],
    model_override: str,
    system_prompt: str,
    user_prompt: str,
    media_dir: str,
    local_speaker: Any = None,
) -> dict[str, Any]:
    """
    Executes a configured third-party API connector.
    Returns: {"text": str, "tokens_used": int, "context_size": int, "media": [{kind, filename, url}]}
    """
    kind = str(connector.get("kind") or "openai_llm").strip().lower()
    provider = normalize_provider_id(str(connector.get("provider") or ""))
    base_url = str(connector.get("base_url") or "").strip().rstrip("/")
    api_key = str(connector.get("api_key") or "").strip()
    model = str(model_override or connector.get("model") or "").strip()
    extra_headers = connector.get("headers") if isinstance(connector.get("headers"), dict) else {}

    # 1. Google Gemini Direct REST API (key sent via x-goog-api-key header to prevent URL leakage)
    if kind == "gemini_api" or provider == "gemini":
        if not api_key:
            raise RuntimeError("Chưa nhập GEMINI_API_KEY trong mục API & Khóa.")
        eff_model = model or "gemini-2.5-flash"
        ep_base = validate_endpoint_url(base_url or "https://generativelanguage.googleapis.com/v1beta", allow_empty=False)
        if ep_base.endswith(":generateContent"):
            url = ep_base
        else:
            url = f"{ep_base}/models/{urllib.parse.quote(eff_model, safe='')}:generateContent"
        body: dict[str, Any] = {
            "contents": [{"role": "user", "parts": [{"text": user_prompt}]}],
        }
        if system_prompt:
            body["systemInstruction"] = {"parts": [{"text": system_prompt}]}
        hdrs_gem = {**extra_headers, "x-goog-api-key": api_key}
        _, data, _ = _http_json_post(url, body, headers=hdrs_gem, timeout=120.0)
        if not isinstance(data, dict):
            raise RuntimeError("Phản hồi Gemini API không phải JSON.")
        cands = data.get("candidates") or []
        parts_txt: list[str] = []
        media_items: list[dict[str, str]] = []
        if cands and isinstance(cands[0], dict):
            parts = ((cands[0].get("content") or {}).get("parts") or [])
            for p in parts:
                if not isinstance(p, dict):
                    continue
                if p.get("text"):
                    parts_txt.append(str(p["text"]))
                inline = p.get("inlineData") or p.get("inline_data")
                if isinstance(inline, dict) and inline.get("data"):
                    mime = str(inline.get("mimeType") or inline.get("mime_type") or "image/png")
                    ext = ".jpg" if "jpeg" in mime or "jpg" in mime else (".wav" if "wav" in mime else ".png")
                    fname = f"media_{uuid.uuid4().hex[:10]}{ext}"
                    fpath = os.path.join(media_dir, fname)
                    with open(fpath, "wb") as f:
                        f.write(base64.b64decode(inline["data"]))
                    media_items.append({"kind": "audio" if "audio" in mime else "image", "filename": fname, "url": f"/api/acp/media/{fname}"})
        usage = data.get("usageMetadata") if isinstance(data.get("usageMetadata"), dict) else {}
        toks = int(usage.get("totalTokenCount") or 0)
        return {"text": "\n".join(parts_txt).strip(), "tokens_used": toks, "context_size": 1048576, "media": media_items}

    # 1b. Anthropic Official Messages API
    if kind == "anthropic_api" or provider == "anthropic":
        if not api_key:
            raise RuntimeError("Missing API key for Anthropic API.")
        ep = validate_endpoint_url(base_url or "https://api.anthropic.com/v1")
        if not ep.endswith("/messages"):
            ep = ep + "/messages"
        hdrs_ant = {
            **extra_headers,
            "x-api-key": api_key,
            "anthropic-version": "2023-06-01",
        }
        payload_ant: dict[str, Any] = {
            "model": model or "claude-3-7-sonnet-latest",
            "max_tokens": 4096,
            "messages": [{"role": "user", "content": user_prompt}],
        }
        if system_prompt:
            payload_ant["system"] = system_prompt
        _, data, _ = _http_json_post(ep, payload_ant, headers=hdrs_ant, timeout=120.0)
        if not isinstance(data, dict):
            raise RuntimeError("Invalid JSON response from Anthropic API.")
        blocks = data.get("content") or []
        parts_txt = [str(b.get("text") or "") for b in blocks if isinstance(b, dict) and b.get("type") == "text" and b.get("text")]
        usage = data.get("usage") if isinstance(data.get("usage"), dict) else {}
        toks = int(usage.get("input_tokens") or 0) + int(usage.get("output_tokens") or 0)
        return {"text": "\n".join(parts_txt).strip(), "tokens_used": toks, "context_size": 200000, "media": []}

    # 1c. Official Ollama Local API (/api/chat) — when base_url ends with /v1 or /chat/completions, use OpenAI-compatible branch below
    if provider == "ollama" and not base_url.endswith(("/v1", "/chat/completions")):
        ep = validate_endpoint_url(base_url or "http://127.0.0.1:11434")
        if ep.endswith("/v1"):
            ep = ep[:-3].rstrip("/")
        if not ep.endswith("/api/chat"):
            ep = ep + "/api/chat"
        msgs_ol = []
        if system_prompt:
            msgs_ol.append({"role": "system", "content": system_prompt})
        msgs_ol.append({"role": "user", "content": user_prompt})
        _, data, _ = _http_json_post(ep, {"model": model or "llama3.2", "messages": msgs_ol, "stream": False}, headers=extra_headers, timeout=120.0)
        if not isinstance(data, dict):
            raise RuntimeError("Invalid JSON response from Ollama.")
        msg_obj = data.get("message") if isinstance(data.get("message"), dict) else {}
        txt = str(msg_obj.get("content") or data.get("response") or "").strip()
        toks = int(data.get("prompt_eval_count") or 0) + int(data.get("eval_count") or 0)
        return {"text": txt, "tokens_used": toks, "context_size": 32768, "media": []}

    # 2. OpenAI-Compatible LLM (OpenAI, OpenRouter, DeepSeek, Groq, Ollama, LM Studio, llama.cpp, vLLM, Native API)
    if kind in ("openai_llm", "local_llm", "native_api"):
        ep = validate_endpoint_url(base_url or "https://api.openai.com/v1")
        if not ep.endswith("/chat/completions"):
            ep = ep + "/chat/completions"
        hdrs = dict(extra_headers)
        if api_key:
            hdrs["Authorization"] = f"Bearer {api_key}"
        msgs = []
        if system_prompt:
            msgs.append({"role": "system", "content": system_prompt})
        msgs.append({"role": "user", "content": user_prompt})
        payload = {"model": model or "gpt-4o-mini", "messages": msgs}
        _, data, _ = _http_json_post(ep, payload, headers=hdrs, timeout=120.0)
        if not isinstance(data, dict):
            raise RuntimeError("Phản hồi LLM không hợp lệ.")
        choices = data.get("choices") or []
        txt = ""
        if choices and isinstance(choices[0], dict):
            msg_o = choices[0].get("message") or {}
            txt = str(msg_o.get("content") or "").strip()
        usage = data.get("usage") if isinstance(data.get("usage"), dict) else {}
        toks = int(usage.get("total_tokens") or 0)
        return {"text": txt, "tokens_used": toks, "context_size": 128000, "media": []}

    # 3. Voice / TTS API (ElevenLabs or OpenAI-compatible /audio/speech)
    if kind == "voice_tts":
        os.makedirs(media_dir, exist_ok=True)
        if provider == "elevenlabs":
            if not api_key:
                raise RuntimeError("Thiếu API Key cho ElevenLabs.")
            voice_id = str(connector.get("voice_id") or "pNInz6obpgDQGcFmaJgB").strip()
            ep = (base_url or "https://api.elevenlabs.io/v1") + f"/text-to-speech/{urllib.parse.quote(voice_id)}"
            hdrs = {"xi-api-key": api_key, "Accept": "audio/mpeg", **extra_headers}
            _, raw, _ = _http_json_post(
                ep,
                {"text": user_prompt[:4000], "model_id": model or "eleven_multilingual_v2"},
                headers=hdrs,
                timeout=120.0,
            )
            if not isinstance(raw, (bytes, bytearray)):
                raise RuntimeError("ElevenLabs không trả dữ liệu âm thanh.")
            fname = f"voice_{uuid.uuid4().hex[:10]}.mp3"
            with open(os.path.join(media_dir, fname), "wb") as f:
                f.write(raw)
            return {
                "text": f"Đã tạo giọng nói ElevenLabs ({len(raw):,} bytes): `{fname}`",
                "tokens_used": 0,
                "context_size": 0,
                "media": [{"kind": "audio", "filename": fname, "url": f"/api/acp/media/{fname}"}],
            }
        # OpenAI-compatible /audio/speech
        ep = base_url or "https://api.openai.com/v1"
        if not ep.endswith("/audio/speech"):
            ep = ep + "/audio/speech"
        hdrs = dict(extra_headers)
        if api_key:
            hdrs["Authorization"] = f"Bearer {api_key}"
        _, raw, _ = _http_json_post(
            ep,
            {"model": model or "tts-1", "voice": str(connector.get("voice_id") or "alloy"), "input": user_prompt[:4000]},
            headers=hdrs,
            timeout=120.0,
        )
        if not isinstance(raw, (bytes, bytearray)):
            raise RuntimeError("Voice API không trả dữ liệu âm thanh.")
        fname = f"voice_{uuid.uuid4().hex[:10]}.mp3"
        with open(os.path.join(media_dir, fname), "wb") as f:
            f.write(raw)
        return {
            "text": f"Đã xuất âm thanh TTS ({len(raw):,} bytes): `{fname}`",
            "tokens_used": 0,
            "tokens_compacted": 0,
            "tokens_total": 0,
            "context_size": 0,
            "media": [{"kind": "audio", "filename": fname, "url": f"/api/acp/media/{fname}"}],
        }

    # 4. Image / Media Generation API (OpenAI /images/generations or Gemini Imagen)
    if kind == "image_gen":
        os.makedirs(media_dir, exist_ok=True)
        ep = base_url or "https://api.openai.com/v1"
        if not ep.endswith("/images/generations"):
            ep = ep + "/images/generations"
        hdrs = dict(extra_headers)
        if api_key:
            hdrs["Authorization"] = f"Bearer {api_key}"
        _, data, _ = _http_json_post(
            ep,
            {"model": model or "gpt-image-1", "prompt": user_prompt[:2000], "n": 1, "size": "1024x1024"},
            headers=hdrs,
            timeout=180.0,
        )
        media_items = []
        txt_lines = []
        if isinstance(data, dict):
            arr = data.get("data") or []
            if arr and isinstance(arr[0], dict):
                item = arr[0]
                if item.get("b64_json"):
                    fname = f"img_{uuid.uuid4().hex[:10]}.png"
                    with open(os.path.join(media_dir, fname), "wb") as f:
                        f.write(base64.b64decode(item["b64_json"]))
                    media_items.append({"kind": "image", "filename": fname, "url": f"/api/acp/media/{fname}"})
                    txt_lines.append(f"Đã tạo ảnh: `{fname}`")
                elif item.get("url"):
                    img_url = str(item["url"])
                    try:
                        with urllib.request.urlopen(img_url, timeout=45.0) as ir:
                            img_b = ir.read()
                        fname = f"img_{uuid.uuid4().hex[:10]}.png"
                        with open(os.path.join(media_dir, fname), "wb") as f:
                            f.write(img_b)
                        media_items.append({"kind": "image", "filename": fname, "url": f"/api/acp/media/{fname}"})
                        txt_lines.append(f"Đã tạo ảnh: `{fname}`")
                    except Exception:
                        txt_lines.append(f"Ảnh đã tạo tại: {img_url}")
        return {
            "text": "\n".join(txt_lines) or "Đã gọi Image API hoàn tất.",
            "tokens_used": 0,
            "tokens_compacted": 0,
            "tokens_total": 0,
            "context_size": 0,
            "media": media_items,
        }

    # 5. Custom HTTP Webhook / Bot
    if kind == "webhook":
        if not base_url:
            raise RuntimeError("Thiếu đường dẫn Endpoint URL cho Webhook.")
        hdrs = dict(extra_headers)
        if api_key:
            hdrs["Authorization"] = f"Bearer {api_key}"
        st_code, data, _ = _http_json_post(
            base_url,
            {"text": user_prompt, "system_prompt": system_prompt, "model": model, "source": "heydani_acp"},
            headers=hdrs,
            timeout=60.0,
        )
        body_preview = json.dumps(data, ensure_ascii=False)[:800] if isinstance(data, dict) else (
            data.decode("utf-8", "replace")[:800] if isinstance(data, (bytes, bytearray)) else str(data)[:800]
        )
        return {"text": f"Webhook HTTP {st_code}:\n{body_preview}", "tokens_used": 0, "context_size": 0, "media": []}

    raise RuntimeError(f"Loại connector không hỗ trợ: {kind}")



class AcpRunnersMixin:
    """Mixin implementing tool discovery, connectors, ACP CLI stdio sessions, and Quota Auto-Fallback execution."""

    def _handle_fallback_changed(self, snap: dict[str, Any]) -> None:
        self._bump()
        self._hooks.emit("on_workflow_event", "fallback_updated", dict(snap or {}))
        cb = self._on_fallback_updated
        if cb is not None:
            try:
                cb(dict(snap or {}))
            except Exception:
                pass

    def _handle_llm_runners_changed(self, snap: dict[str, Any]) -> None:
        with self._lock:
            self._sync_llm_tools_in_cache_locked()
        self._bump()
        self._hooks.emit("on_workflow_event", "llm_updated", dict(snap or {}))
        cb = self._on_llm_updated
        if cb is not None:
            try:
                cb(dict(snap or {}))
            except Exception:
                pass

    def _sync_llm_tools_in_cache_locked(self) -> None:
        """Update native:/local: tool entries in _tools_cache in-place without blocking on CLI PATH scans."""
        if not self._tools_cache:
            self._tools_cache_ts = 0.0
            return
        base_tools = [t for t in self._tools_cache if not str(t.get("id") or "").startswith(("native:", "local:"))]
        existing_ids = {t["id"] for t in base_tools}
        for rt in self._llm_mgr.build_acp_tools():
            if rt["id"] not in existing_ids:
                base_tools.append(rt)
                existing_ids.add(rt["id"])
        self._tools_cache = base_tools
        self._tools_cache_ts = time.monotonic()
        if not self._tools_cache_lang:
            self._tools_cache_lang = self._get_lang()

    def _refresh_tools_bg(self) -> None:
        try:
            self.discover_tools(force=True)
        except Exception:
            pass

    def get_fallback_config(self) -> dict[str, Any]:
        return self._fallback_mgr.get_config()

    def get_fallback_cooldowns(self) -> dict[str, Any]:
        return self._fallback_mgr.get_cooldowns_snapshot()

    def update_fallback_config(self, payload: dict[str, Any]) -> dict[str, Any]:
        res = self._fallback_mgr.update_config(payload)
        return {**res, "seq": self._seq}

    def clear_fallback_cooldown(self, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        if payload is not None and not isinstance(payload, dict):
            raise FallbackValidationError("clear_cooldown payload must be a JSON object.", code="INVALID_PAYLOAD")
        body = payload or {}
        res = self._fallback_mgr.clear_cooldown(
            provider=str(body.get("provider") or ""),
            model=str(body.get("model") or ""),
            key=str(body.get("key") or ""),
            tool_id=str(body.get("tool_id") or ""),
            clear_all=bool(body.get("all", body.get("clear_all", False))),
        )
        return {**res, "seq": self._seq}

    def list_llm_runners_masked(self, include_presets: bool = True) -> dict[str, Any]:
        return self._llm_mgr.list_runners_masked(include_presets=include_presets)

    def save_llm_runner(self, payload: dict[str, Any]) -> dict[str, Any]:
        res = self._llm_mgr.save_runner(payload)
        with self._lock:
            self._sync_llm_tools_in_cache_locked()
        return {**res, "seq": self._seq}

    def delete_llm_runner(self, runner_id: str) -> dict[str, Any]:
        res = self._llm_mgr.delete_runner(runner_id)
        with self._lock:
            self._sync_llm_tools_in_cache_locked()
        return {**res, "seq": self._seq}

    def probe_llm_runner(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise FallbackValidationError("Probe payload must be a JSON object.", code="INVALID_PAYLOAD")
        eff_timeout = validate_timeout_sec(
            payload.get("timeout_sec"),
            default=5.0,
            min_sec=0.2,
            max_sec=60.0,
        )
        return self._llm_mgr.probe_runner(
            runner_id=str(payload.get("runner_id") or payload.get("id") or ""),
            provider=str(payload.get("provider") or ""),
            base_url=str(payload.get("base_url") or ""),
            protocol=str(payload.get("protocol") or ""),
            api_key=str(payload.get("api_key") or ""),
            timeout=eff_timeout,
        )

    def scan_local_models(self, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        if payload is not None and not isinstance(payload, dict):
            raise FallbackValidationError("Local model scan payload must be a JSON object.", code="INVALID_PAYLOAD")
        body = payload or {}
        eff_timeout = validate_timeout_sec(
            body.get("timeout_sec"),
            default=1.5,
            min_sec=0.2,
            max_sec=30.0,
        )
        return self._llm_mgr.scan_local_models(
            provider=str(body.get("provider") or ""),
            base_url=str(body.get("base_url") or ""),
            timeout_sec=eff_timeout,
        )

    def run_llm_runner(self, payload: dict[str, Any], *, is_test: bool = False) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise FallbackValidationError("LLM run payload must be a JSON object.", code="INVALID_PAYLOAD")
        t0 = time.monotonic()
        prompt = str(payload.get("prompt") or payload.get("text") or "").strip()
        if not prompt and is_test:
            prompt = "Reply with OK to confirm connectivity."
        if not prompt:
            raise FallbackValidationError("'prompt' is required.", code="MISSING_PROMPT")
        sys_prompt = str(payload.get("system_prompt") or ("Reply concisely with OK." if is_test else "")).strip()
        runner_id = str(payload.get("runner_id") or payload.get("id") or payload.get("tool_id") or "").strip()
        provider = normalize_provider_id(str(payload.get("provider") or ""))
        model = str(payload.get("model") or payload.get("model_id") or "").strip()
        mode = str(payload.get("mode") or "").strip().lower()
        kind = str(payload.get("kind") or "").strip().lower()
        use_fallback = False if is_test else bool(payload.get("use_fallback", True))
        timeout_f: float | None = None
        if "timeout_sec" in payload and payload.get("timeout_sec") is not None:
            timeout_f = validate_timeout_sec(
                payload.get("timeout_sec"),
                default=DEFAULT_RUNNER_TIMEOUT_SEC,
                min_sec=0.5,
                max_sec=MAX_RUNNER_TIMEOUT_SEC,
            )

        if mode == "cli_acp" or kind == "cli_acp":
            target_cli = runner_id or provider or "agy_acp"
            tinfo = self._get_tool(target_cli)
            latency_ms = max(1, int(round((time.monotonic() - t0) * 1000.0)))
            if tinfo and tinfo.get("installed"):
                return {
                    "ok": True,
                    "mode": "cli_acp",
                    "provider": target_cli,
                    "model": model or str(tinfo.get("default_model_id") or ""),
                    "models": list(tinfo.get("models") or []),
                    "latency_ms": latency_ms,
                    "text": f"CLI ACP ready: {tinfo.get('name') or target_cli}",
                }
            return {
                "ok": False,
                "mode": "cli_acp",
                "provider": target_cli,
                "models": [],
                "latency_ms": latency_ms,
                "error": f"CLI ACP tool not installed: {target_cli}",
            }

        # Support testing/running unsaved inline runner config without HTTP 500
        inline_runner: dict[str, Any] | None = None
        if payload.get("base_url") or (not self._llm_mgr.get_runner_raw(runner_id or provider) and provider):
            inline_runner = self._llm_mgr.build_ephemeral_runner(payload)

        enable_tools = bool(payload.get("enable_tools", False)) and not is_test
        raw_steps = payload.get("max_tool_steps", DEFAULT_MAX_TOOL_STEPS)
        max_steps = int(raw_steps) if (isinstance(raw_steps, int) and not isinstance(raw_steps, bool)) else DEFAULT_MAX_TOOL_STEPS
        req_cwd = str(payload.get("cwd") or "").strip()
        if enable_tools and not req_cwd:
            req_cwd = str(self._active_wf().get("cwd") or self._default_cwd)

        try:
            res = self._llm_mgr.run_with_fallback(
                self._fallback_mgr,
                runner_id=runner_id,
                provider=provider,
                model=model,
                prompt=prompt,
                system_prompt=sys_prompt,
                use_fallback=use_fallback,
                is_test=is_test,
                timeout=timeout_f,
                inline_runner=inline_runner,
                cwd=req_cwd,
                enable_tools=enable_tools,
                max_tool_steps=max_steps,
            )
            if "latency_ms" not in res:
                res["latency_ms"] = max(1, int(round((time.monotonic() - t0) * 1000.0)))
            if is_test and "models" not in res:
                r_src = inline_runner or self._llm_mgr.get_runner_raw(runner_id or provider) or {}
                res["models"] = list(r_src.get("models") or [{"id": res.get("model") or model, "name": res.get("model") or model}])
            return res
        except (FallbackValidationError, QuotaCooldownActiveError):
            raise
        except Exception as exc:
            if is_test:
                return {
                    "ok": False,
                    "reachable": False,
                    "http_status": extract_http_status(exc),
                    "provider": provider or runner_id,
                    "model": model,
                    "models": [],
                    "latency_ms": max(1, int(round((time.monotonic() - t0) * 1000.0))),
                    "error": sanitize_text_zero_pii(str(exc), max_len=240),
                }
            if isinstance(exc, RunnerHttpError):
                raise
            raise RunnerHttpError(
                extract_http_status(exc) or 503,
                sanitize_text_zero_pii(str(exc), max_len=240),
                provider=provider or runner_id,
                model=model,
            )

    def _warm_agy_models_async(self) -> None:
        try:
            agy_spec = next((c for c in COMPATIBLE_ACP_CLIS if c["id"] == "agy_acp"), None)
            if not agy_spec:
                return
            exe = _resolve_executable(agy_spec["candidates"], agy_spec["extra_paths"])
            if not exe:
                return
            cli = AcpStdioClient(exe=exe, args=agy_spec["args"], cwd=self._default_cwd)
            try:
                cli.start(timeout=10.0)
                if cli.available_models:
                    with self._lock:
                        self._live_models_by_tool["agy_acp"] = list(cli.available_models)
                        self._tools_cache_ts = 0.0
                    self.discover_tools(force=True)
                    if not self._watch_stop_evt.is_set():
                        self._bump()
            finally:
                cli.close()
        except Exception as exc:
            print(f"[HeyDaniACP] warm agy models note: {exc}", flush=True)

    def _is_antigravity_ide_live(self) -> bool:
        try:
            if self._ag_bridge is not None:
                if hasattr(self._ag_bridge, "is_available") and self._ag_bridge.is_available():
                    return True
                if hasattr(self._ag_bridge, "get_live_ag_status"):
                    st = self._ag_bridge.get_live_ag_status()
                    if isinstance(st, dict) and (st.get("connected") or st.get("online") or st.get("active_cid")):
                        return True
            if os.name == "nt":
                out = subprocess.check_output(
                    ["tasklist", "/FI", "IMAGENAME eq Antigravity.exe", "/NH"],
                    text=True,
                    errors="replace",
                    timeout=2.5,
                    **_win_creation_kwargs(),
                )
                return "Antigravity.exe" in out
            out = subprocess.check_output(["pgrep", "-f", "Antigravity"], text=True, errors="replace", timeout=2.0)
            return bool((out or "").strip())
        except Exception:
            pass
        return False

    def discover_tools(self, force: bool = False) -> list[dict[str, Any]]:
        now = time.monotonic()
        lang = self._get_lang()
        with self._lock:
            if (
                not force
                and self._tools_cache
                and self._tools_cache_lang == lang
                and (now - self._tools_cache_ts) < 20.0
            ):
                return [dict(t) for t in self._tools_cache]
            has_gem_key = bool(self._gemini_api_key or os.environ.get("GEMINI_API_KEY"))
            connectors_snap = [dict(c) for c in self._connectors]

        tools: list[dict[str, Any]] = []

        # 1. IDE: Strictly Antigravity 2.0 IDE only
        if os.name == "nt":
            ide_exe = os.path.expanduser("~/AppData/Local/Programs/antigravity/Antigravity.exe")
        elif os.path.isdir("/Applications/Antigravity.app"):
            ide_exe = "/Applications/Antigravity.app/Contents/MacOS/Antigravity"
        else:
            ide_exe = shutil.which("antigravity") or "/usr/bin/antigravity"
        ide_live = self._is_antigravity_ide_live()
        ide_installed = ide_live or os.path.isfile(ide_exe)
        tools.append(
            {
                "id": "antigravity_ide",
                "name": "Antigravity 2.0",
                "short_name": "Antigravity IDE",
                "kind": "ide",
                "installed": ide_installed,
                "ready": ide_live,
                "auth_required": False,
                "status_label": (
                    _acp_t(lang, "status_connected", hooks=self._hooks)
                    if ide_live
                    else (_acp_t(lang, "status_installed_closed", hooks=self._hooks) if ide_installed else _acp_t(lang, "status_not_installed", hooks=self._hooks))
                ),
                "exe": ide_exe if os.path.isfile(ide_exe) else "",
                "args": [],
                "models": list(DEFAULT_IDE_MODELS),
                "default_model_id": "pro",
                "description": _acp_t(lang, "desc_ide", hooks=self._hooks),
            }
        )

        # 2. All compatible ACP CLIs
        cli_desc_keys = {
            "agy_acp": "desc_agy_acp",
            "gemini_acp": "desc_gemini_acp",
            "claude_acp": "desc_claude_acp",
            "codex_acp": "desc_codex_acp",
            "opencode_acp": "desc_opencode_acp",
            "goose_acp": "desc_goose_acp",
            "auggie_acp": "desc_auggie_acp",
        }
        for spec in COMPATIBLE_ACP_CLIS:
            tid = spec["id"]
            exe = _resolve_executable(spec["candidates"], spec["extra_paths"])
            installed = bool(exe)
            auth_req = False
            ready = installed
            if tid == "gemini_acp" and installed:
                if has_gem_key:
                    ready = True
                    auth_req = False
                    status_lbl = _acp_t(lang, "status_acp_ready_key", hooks=self._hooks)
                else:
                    ready = False
                    auth_req = True
                    status_lbl = _acp_t(lang, "status_need_gemini_key", hooks=self._hooks)
            elif ready:
                status_lbl = _acp_t(lang, "status_acp_ready", hooks=self._hooks)
            else:
                status_lbl = _acp_t(lang, "status_not_installed", hooks=self._hooks)

            with self._lock:
                models = list(self._live_models_by_tool.get(tid) or spec["default_models"])

            desc_key = cli_desc_keys.get(tid)
            tools.append(
                {
                    "id": tid,
                    "name": spec["name"],
                    "short_name": spec["short_name"],
                    "kind": "cli",
                    "installed": installed,
                    "ready": ready,
                    "auth_required": auth_req,
                    "status_label": status_lbl,
                    "exe": exe,
                    "args": list(spec["args"]),
                    "models": models,
                    "default_model_id": spec["default_model_id"],
                    "description": _acp_t(lang, desc_key, hooks=self._hooks) if desc_key else spec["description"],
                }
            )

        # 3. Direct Gemini API Key runner (only included in tools when GEMINI_API_KEY is configured)
        if has_gem_key:
            tools.append(
                {
                    "id": "api:gemini_direct",
                    "name": _acp_t(lang, "name_gemini_direct", hooks=self._hooks),
                    "short_name": "Gemini API",
                    "kind": "api",
                    "api_kind": "gemini_api",
                    "installed": True,
                    "ready": True,
                    "auth_required": False,
                    "status_label": _acp_t(lang, "status_api_key_ready", hooks=self._hooks),
                    "exe": "",
                    "args": [],
                    "models": [
                        {"id": "gemini-2.5-flash", "name": "Gemini 2.5 Flash"},
                        {"id": "gemini-2.5-pro", "name": "Gemini 2.5 Pro"},
                        {"id": "gemini-2.0-flash-exp-image-generation", "name": "Gemini Image Generation"},
                    ],
                    "default_model_id": "gemini-2.5-flash",
                    "description": _acp_t(lang, "desc_gemini_direct", hooks=self._hooks),
                }
            )

        # 4. User-configured Third-Party API Connectors
        for c in connectors_snap:
            cid = str(c["id"])
            c_kind = str(c.get("kind") or "openai_llm")
            c_prov = str(c.get("provider") or "").strip().lower()
            c_model = str(c.get("model") or "default")
            has_key = (
                bool(c.get("api_key"))
                or c_prov in LOCAL_PROVIDER_IDS
                or c_kind in ("webhook", "local_llm")
            )
            tools.append(
                {
                    "id": f"api:{cid}",
                    "name": str(c.get("name") or cid),
                    "short_name": str(c.get("name") or cid)[:22],
                    "kind": "api",
                    "api_kind": c_kind,
                    "connector_id": cid,
                    "installed": True,
                    "ready": has_key,
                    "auth_required": not has_key,
                    "status_label": _acp_t(lang, "status_api_ready", hooks=self._hooks) if has_key else _acp_t(lang, "status_api_key_missing", hooks=self._hooks),
                    "exe": "",
                    "args": [],
                    "models": [{"id": c_model, "name": c_model}],
                    "default_model_id": c_model,
                    "description": _acp_t(lang, "desc_third_party_api", kind=c_kind, hooks=self._hooks),
                }
            )

        # 5. Official Native API & Local LLM Runners (v1.1.37)
        existing_tool_ids = {t["id"] for t in tools}
        for runner_tool in self._llm_mgr.build_acp_tools():
            if runner_tool["id"] not in existing_tool_ids:
                tools.append(runner_tool)
                existing_tool_ids.add(runner_tool["id"])

        # 5b. Pure Deterministic Script Runner (`tool_id="script"`, 0 AI tokens)
        if SCRIPT_TOOL_ID not in existing_tool_ids:
            tools.append(
                {
                    "id": SCRIPT_TOOL_ID,
                    "name": "Deterministic Script (0-Token)",
                    "short_name": "Script",
                    "kind": "script",
                    "installed": True,
                    "ready": True,
                    "auth_required": False,
                    "status_label": "Ready (0-Token)",
                    "exe": "",
                    "args": [],
                    "models": [{"id": "deterministic", "name": "0-Token Script"}],
                    "default_model_id": "deterministic",
                    "description": "Execute deterministic shell/Python commands without calling an LLM (Leader/Local Owner only).",
                }
            )
            existing_tool_ids.add(SCRIPT_TOOL_ID)

        # 6. Host/Plugin Extra Tools via isolated `resolve_extra_tools` hook
        extra_ctx = {
            "lang": lang,
            "is_private": bool(getattr(self, "_is_private", False)),
            "default_cwd": self._default_cwd,
            "existing_tool_ids": set(existing_tool_ids),
        }
        for batch in self._hooks.emit("resolve_extra_tools", extra_ctx):
            if isinstance(batch, list):
                for extra_item in batch:
                    if isinstance(extra_item, dict) and extra_item.get("id"):
                        etid = str(extra_item["id"])
                        if etid not in existing_tool_ids:
                            tools.append(dict(extra_item))
                            existing_tool_ids.add(etid)

        with self._lock:
            self._tools_cache = tools
            self._tools_cache_ts = now
            self._tools_cache_lang = lang
        return [dict(t) for t in tools]

    def _get_tool(self, tool_id: str) -> dict[str, Any] | None:
        for t in self.discover_tools():
            if t["id"] == tool_id:
                return t
        return None

    def _get_connector_raw(self, connector_id: str) -> dict[str, Any] | None:
        cid = str(connector_id or "").strip()
        if cid == "gemini_direct":
            return {
                "id": "gemini_direct",
                "name": "Gemini API (Trực tiếp)",
                "kind": "gemini_api",
                "provider": "gemini",
                "api_key": self._gemini_api_key or os.environ.get("GEMINI_API_KEY", "").strip(),
                "model": "gemini-2.5-flash",
            }
        with self._lock:
            for c in self._connectors:
                if c.get("id") == cid:
                    return dict(c)
        return None

    def list_connectors_masked(self) -> dict[str, Any]:
        with self._lock:
            gk = self._gemini_api_key or os.environ.get("GEMINI_API_KEY", "").strip()
            items = []
            for c in self._connectors:
                items.append(
                    {
                        "id": c["id"],
                        "name": c.get("name") or c["id"],
                        "kind": c.get("kind") or "openai_llm",
                        "provider": c.get("provider") or "",
                        "base_url": c.get("base_url") or "",
                        "api_key_set": bool(c.get("api_key")),
                        "api_key_masked": _mask_secret(c.get("api_key") or ""),
                        "model": c.get("model") or "",
                        "voice_id": c.get("voice_id") or "",
                        "builtin": bool(c.get("builtin", False)),
                    }
                )
        return {
            "ok": True,
            "gemini_api_key_set": bool(gk),
            "gemini_api_key_masked": _mask_secret(gk),
            "items": items,
        }

    def save_connector(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            return {"ok": False, "error": self._t("invalid_payload")}
        with self._lock:
            if "gemini_api_key" in payload:
                gk = str(payload.get("gemini_api_key") or "").strip()
                if gk != "***":
                    self._gemini_api_key = gk
                    if gk:
                        _sync_gemini_cli_auth_type_api_key()
            conn = payload.get("connector")
            if isinstance(conn, dict):
                cid = str(conn.get("id") or "").strip() or ("conn_" + uuid.uuid4().hex[:8])
                existing = next((c for c in self._connectors if c["id"] == cid), None)
                raw_key = str(conn.get("api_key") or "").strip()
                if not raw_key or raw_key == "***":
                    eff_key = existing.get("api_key", "") if existing else ""
                else:
                    eff_key = raw_key
                raw_url = str(conn.get("base_url") or "").strip()
                safe_url = validate_endpoint_url(raw_url, allow_empty=True) if raw_url else ""
                entry = {
                    "id": cid,
                    "name": str(conn.get("name") or cid).strip(),
                    "kind": str(conn.get("kind") or "openai_llm").strip().lower(),
                    "provider": str(conn.get("provider") or "").strip().lower(),
                    "base_url": safe_url,
                    "api_key": eff_key,
                    "model": str(conn.get("model") or "").strip(),
                    "voice_id": str(conn.get("voice_id") or "").strip(),
                    "headers": conn.get("headers") if isinstance(conn.get("headers"), dict) else {},
                    "builtin": bool(existing.get("builtin", False)) if existing else False,
                }
                if existing is not None:
                    existing.update(entry)
                else:
                    self._connectors.append(entry)
            self._save_connectors()
            self._tools_cache_ts = 0.0
        self.discover_tools(force=True)
        self._bump()
        return {"ok": True, "connectors": self.list_connectors_masked(), "state": self.snapshot()}

    def delete_connector(self, connector_id: str) -> dict[str, Any]:
        cid = str(connector_id or "").strip()
        if not cid:
            return {"ok": False, "error": self._t("missing_connector_id")}
        with self._lock:
            target = next((c for c in self._connectors if c["id"] == cid), None)
            if not target:
                return {"ok": False, "error": self._t("connector_not_found")}
            if target.get("builtin"):
                return {"ok": False, "error": self._t("cannot_delete_builtin_connector")}
            self._connectors = [c for c in self._connectors if c["id"] != cid]
            self._save_connectors()
            self._tools_cache_ts = 0.0
        self.discover_tools(force=True)
        self._bump()
        return {"ok": True, "connectors": self.list_connectors_masked(), "state": self.snapshot()}

    def test_connector(self, connector_id: str) -> dict[str, Any]:
        cid = str(connector_id or "").strip() or "gemini_direct"
        conn = self._get_connector_raw(cid)
        if not conn:
            return {"ok": False, "error": self._t("connector_not_found_id", cid=cid), "latency_ms": 0, "models": []}
        t0 = time.monotonic()
        try:
            res = _run_third_party_connector(
                conn,
                model_override=str(conn.get("model") or ""),
                system_prompt="Trả lời đúng 2 từ: KET NOI OK",
                user_prompt="Kiểm tra kết nối API từ Hey Dani.",
                media_dir=self._media_dir,
                local_speaker=self._speaker,
            )
            latency_ms = max(1, int(round((time.monotonic() - t0) * 1000.0)))
            c_model = str(conn.get("model") or "").strip()
            models_out: list[dict[str, str]] = [{"id": c_model, "name": c_model}] if c_model else []
            c_kind = str(conn.get("kind") or "").strip().lower()
            c_prov = normalize_provider_id(str(conn.get("provider") or ""))
            if c_kind in ("openai_llm", "local_llm", "native_api", "gemini_api", "anthropic_api") and conn.get("base_url"):
                try:
                    probe = self._llm_mgr.probe_runner(
                        provider=c_prov or "openai",
                        base_url=str(conn.get("base_url") or ""),
                        protocol="ollama" if c_prov == "ollama" else ("anthropic" if c_prov == "anthropic" else ("gemini" if c_prov == "gemini" else "openai")),
                        api_key=str(conn.get("api_key") or ""),
                        timeout=3.0,
                    )
                    if probe.get("models"):
                        models_out = list(probe["models"])
                except Exception:
                    pass
            return {
                "ok": True,
                "preview": _short_preview(res.get("text") or "OK", 160),
                "tokens_used": res.get("tokens_used", 0),
                "latency_ms": latency_ms,
                "models": models_out,
            }
        except Exception as exc:
            latency_ms = max(1, int(round((time.monotonic() - t0) * 1000.0)))
            return {
                "ok": False,
                "error": sanitize_text_zero_pii(str(exc), max_len=240),
                "latency_ms": latency_ms,
                "models": [],
            }

    def _get_effective_idle_reap_sec(self) -> int:
        try:
            wf = self._active_wf()
            if isinstance(wf, dict) and "idle_reap_sec" in wf:
                return normalize_idle_reap_sec(wf.get("idle_reap_sec"), DEFAULT_IDLE_REAP_SEC)
        except Exception:
            pass
        return int(getattr(self, "_idle_reap_sec", DEFAULT_IDLE_REAP_SEC))

    def list_acp_processes(self) -> dict[str, Any]:
        """List tracked ACP CLI subprocesses with PID, tool_id, idle_sec, and busy status."""
        items: list[dict[str, Any]] = []
        reap_sec = self._get_effective_idle_reap_sec()
        with self._lock:
            active_nodes_snap = set(self._active_nodes)
            clients_snap = list(self._clients.items())
            keys_snap = dict(self._client_keys)
        for nid, cli in clients_snap:
            if cli is None:
                continue
            alive = bool(getattr(cli, "is_alive", False))
            if not alive:
                continue
            pid = int(getattr(cli, "pid", 0) or 0)
            key_t = keys_snap.get(nid)
            tid = str(getattr(cli, "tool_id", "") or (key_t[0] if isinstance(key_t, tuple) and key_t else "")).strip()
            node_lock = getattr(self, "_node_locks", {}).get(nid)
            lock_held = bool(node_lock is not None and node_lock.locked()) if node_lock is not None else False
            is_busy = bool(getattr(cli, "busy", False) or (nid in active_nodes_snap) or lock_held)
            idle_s = 0.0 if is_busy else float(getattr(cli, "idle_sec", 0.0) or 0.0)
            items.append(
                {
                    "pid": pid,
                    "node_id": nid,
                    "tool_id": tid,
                    "cwd": str(getattr(cli, "cwd", "") or ""),
                    "idle_sec": round(idle_s, 2),
                    "busy": is_busy,
                    "alive": alive,
                }
            )
        return {"ok": True, "items": items, "idle_reap_sec": reap_sec}

    def reap_idle_processes(self, *, force: bool = False, idle_reap_sec: int | None = None) -> dict[str, Any]:
        """Reap idle ACP CLI subprocesses (killing full process tree) while NEVER killing busy/locked ones."""
        threshold = (
            normalize_idle_reap_sec(idle_reap_sec, DEFAULT_IDLE_REAP_SEC)
            if idle_reap_sec is not None
            else self._get_effective_idle_reap_sec()
        )
        reaped: list[int] = []
        kept: list[int] = []
        to_close: list[tuple[str, Any, int]] = []
        dead_to_clean: list[Any] = []
        with self._lock:
            active_nodes_snap = set(self._active_nodes)
            node_locks_map = getattr(self, "_node_locks", {}) or {}
            for nid, cli in list(self._clients.items()):
                if cli is None:
                    self._clients.pop(nid, None)
                    self._client_keys.pop(nid, None)
                    continue
                pid = int(getattr(cli, "pid", 0) or 0)
                alive = bool(getattr(cli, "is_alive", False))
                if not alive:
                    self._clients.pop(nid, None)
                    self._client_keys.pop(nid, None)
                    dead_to_clean.append(cli)
                    continue
                nlock = node_locks_map.get(nid)
                lock_held = bool(nlock is not None and nlock.locked()) if nlock is not None else False
                is_busy = bool(getattr(cli, "busy", False) or (nid in active_nodes_snap) or lock_held)
                if is_busy:
                    kept.append(pid)
                    continue
                idle_s = float(getattr(cli, "idle_sec", 0.0) or 0.0)
                should_reap = bool(force) or (threshold > 0 and idle_s >= float(threshold))
                if should_reap:
                    self._clients.pop(nid, None)
                    self._client_keys.pop(nid, None)
                    to_close.append((nid, cli, pid))
                else:
                    kept.append(pid)
        for cli in dead_to_clean:
            try:
                cli.close()
            except Exception:
                pass
        for _nid, cli, pid in to_close:
            try:
                cli.close()
            except Exception:
                if pid > 0:
                    _kill_process_tree(pid)
            if pid > 0:
                reaped.append(pid)
        return {"ok": True, "reaped": reaped, "kept": kept, "idle_reap_sec": threshold}

    def _idle_reaper_loop(self) -> None:
        stop_evt = getattr(self, "_watch_stop_evt", None)
        while stop_evt is not None and not stop_evt.wait(15.0):
            try:
                if self._get_effective_idle_reap_sec() > 0:
                    self.reap_idle_processes(force=False)
            except Exception:
                pass

    def _ensure_acp_client(
        self,
        node_id: str,
        tool: dict[str, Any],
        cwd: str,
        wf: dict[str, Any] | None = None,
    ) -> AcpStdioClient:
        eff_wf = wf if isinstance(wf, dict) else None
        wf_id = str((eff_wf or {}).get("id") or "")
        env_extra: dict[str, str] = {}
        key_sig = ""
        if tool["id"] == "gemini_acp":
            gk = self._gemini_api_key or os.environ.get("GEMINI_API_KEY", "").strip()
            if not gk:
                raise RuntimeError("Gemini CLI cần gắn GEMINI_API_KEY trong mục API & Khóa.")
            _sync_gemini_cli_auth_type_api_key()
            env_extra["GEMINI_API_KEY"] = gk
            key_sig = gk[-6:]
        scoped_mcp_servers: list[dict[str, Any]] = []
        mcp_sig = ""
        resolver = getattr(self, "_resolve_node_mcp_servers_for_acp", None)
        if callable(resolver):
            try:
                try:
                    scoped_mcp_servers = list(resolver(node_id, wf=eff_wf) or [])
                except TypeError:
                    scoped_mcp_servers = list(resolver(node_id) or [])
                if scoped_mcp_servers:
                    mcp_sig = json.dumps(scoped_mcp_servers, sort_keys=True, ensure_ascii=False)
            except Exception:
                scoped_mcp_servers = []
        key = (tool["id"], cwd, key_sig, mcp_sig, wf_id)
        with self._lock:
            existing = self._clients.get(node_id)
            if existing is not None and existing.is_alive and self._client_keys.get(node_id) == key:
                return existing
            if existing is not None:
                existing.close()
                self._clients.pop(node_id, None)

        if not tool.get("installed") or not tool.get("exe"):
            raise RuntimeError(f"Công cụ {tool.get('name')} chưa được cài trên PC.")

        max_attempts = 3
        last_exc: Exception | None = None
        client: AcpStdioClient | None = None
        tool_label = str(tool.get("short_name") or tool.get("name") or tool["id"])
        cancel_evt = self._current_cancel_evt(wf_id)
        for attempt in range(1, max_attempts + 1):
            if cancel_evt.is_set():
                raise InterruptedError("Đã dừng Workflow.")
            cand = AcpStdioClient(
                exe=tool["exe"],
                args=list(tool.get("args") or []),
                cwd=cwd,
                on_permission=lambda params: self._request_user_permission(node_id, params),
                env_extra=env_extra,
                mcp_servers=scoped_mcp_servers,
                tool_id=str(tool.get("id") or ""),
            )
            try:
                cand.start(timeout=18.0)
                client = cand
                break
            except Exception as exc:
                last_exc = exc
                try:
                    cand.close()
                except Exception:
                    pass
                if attempt < max_attempts and not cancel_evt.is_set():
                    backoff_sec = 1.2 * attempt
                    logger.warning(
                        "ACP client init failed (node=%s, tool=%s, attempt=%d/%d): %s — retrying in %.1fs",
                        node_id,
                        tool["id"],
                        attempt,
                        max_attempts,
                        exc,
                        backoff_sec,
                    )
                    self._set_node_status(
                        node_id,
                        "running",
                        f"Thử khởi tạo lại {tool_label} ({attempt + 1}/{max_attempts})...",
                        wf=eff_wf,
                    )
                    if cancel_evt.wait(backoff_sec):
                        raise InterruptedError("Đã dừng Workflow.")
        if client is None:
            raise RuntimeError(
                f"Không khởi tạo được {tool_label} sau {max_attempts} lần thử: {last_exc}"
            ) from last_exc
        if client.session_id:
            self.register_worker_cid(client.session_id)
        if client.available_models:
            with self._lock:
                self._live_models_by_tool[tool["id"]] = list(client.available_models)
                self._tools_cache_ts = 0.0
        with self._lock:
            self._clients[node_id] = client
            self._client_keys[node_id] = key
            n_fresh = self._find_node(node_id, eff_wf)
            if n_fresh is not None:
                stale_toks = int(n_fresh.get("tokens_used", 0))
                if stale_toks > 0:
                    n_fresh["tokens_compacted"] = int(n_fresh.get("tokens_compacted", 0)) + stale_toks
                    n_fresh["tokens_used"] = 0
        return client

    def _run_on_antigravity_ide(
        self,
        node_id: str,
        model_id: str,
        prompt_text: str,
        timeout: float = 600.0,
        silent_stream: bool = False,
        cwd: str = "",
        wf: dict[str, Any] | None = None,
    ) -> tuple[str, int]:
        if self._ag_bridge is None:
            raise RuntimeError("Cầu nối Antigravity 2.0 IDE chưa sẵn sàng.")
        eff_wf = wf or self._active_wf()
        target_cid = self._ide_node_cids.get(node_id) or "new"
        node = self._find_node(node_id, eff_wf)
        lbl = node["title"] if node else "Direct"
        eff_cwd = cwd or eff_wf.get("cwd", self._default_cwd)
        self._set_node_status(node_id, "running", "Đang gửi sang Antigravity 2.0 IDE...", wf=eff_wf)
        msg_entry = self._append_node_msg(node_id, "assistant", "", streaming=True, meta={"tool": "antigravity_ide", "model": model_id}, wf=eff_wf)
        msg_id = int(msg_entry["id"])
        if hasattr(self._ag_bridge, "send_clean_text_to_antigravity"):
            ok, cid_or_err = self._ag_bridge.send_clean_text_to_antigravity(
                clean_text=prompt_text,
                status_subtitle=f"ACP · {lbl}",
                play_on_pc=False,
                speak_on_error=False,
                target_cid=target_cid,
            )
        elif hasattr(self._ag_bridge, "send_message"):
            ok, sent_cid, err_s = self._ag_bridge.send_message(
                prompt_text,
                cid=target_cid,
                title=f"ACP · {lbl}",
                workspace_dir=eff_cwd,
            )
            cid_or_err = sent_cid if ok else (err_s or "send_failed")
        else:
            ok, cid_or_err = False, "Cầu nối Antigravity 2.0 không hỗ trợ gửi tin nhắn."
        if not ok:
            self._replace_node_msg(node_id, msg_id, f"Không gửi được sang Antigravity 2.0 IDE: {cid_or_err}", wf=eff_wf)
            raise RuntimeError(f"Không gửi được sang Antigravity 2.0 IDE: {cid_or_err}")
        eff_cid = str(cid_or_err or "").strip()
        if eff_cid and eff_cid not in ("new", "ui_active"):
            self._ide_node_cids[node_id] = eff_cid
            self.register_worker_cid(eff_cid)
        evt = threading.Event()
        box: dict[str, Any] = {}
        if eff_cid:
            with self._lock:
                self._ide_waiters[eff_cid] = (evt, box)
        self._set_node_status(node_id, "running", "Antigravity 2.0 IDE đang xử lý...", wf=eff_wf)
        run_cancel_evt = self._current_cancel_evt(eff_wf["id"])
        try:
            deadline = time.monotonic() + timeout
            while not evt.is_set() and not run_cancel_evt.is_set():
                if time.monotonic() >= deadline:
                    self._finish_stream_msg(node_id, msg_id, wf=eff_wf)
                    raise TimeoutError("Antigravity 2.0 IDE quá thời gian chờ.")
                evt.wait(timeout=0.5)
            if run_cancel_evt.is_set():
                if eff_cid and hasattr(self._ag_bridge, "cancel_active_tasks"):
                    try:
                        self._ag_bridge.cancel_active_tasks(target_cid=eff_cid)
                    except Exception:
                        pass
                self._finish_stream_msg(node_id, msg_id, wf=eff_wf)
                raise InterruptedError("Đã dừng Workflow.")
            reply_txt = str(box.get("text") or "").strip()
            if not silent_stream:
                self._append_stream_chunk(node_id, msg_id, reply_txt, wf=eff_wf)
                self._finish_stream_msg(node_id, msg_id, wf=eff_wf)
            return reply_txt, msg_id
        finally:
            if eff_cid:
                with self._lock:
                    self._ide_waiters.pop(eff_cid, None)

    def _is_warm_seeded_client(self, node_id: str) -> bool:
        """Return True if this node already has a live ACP client whose `[VAI TRÒ NODE]` system prompt was seeded."""
        with self._lock:
            c = self._clients.get(node_id)
            return bool(c is not None and c.is_alive and getattr(c, "_seeded", False))

    def _maybe_compact_warm_client(
        self,
        node_id: str,
        node: dict[str, Any] | None,
        threshold: int = ACP_COMPACT_TOKEN_THRESHOLD,
    ) -> str:
        """Auto-flush a bloated warm/reaped ACP node (`tokens_used >= threshold`) and return a compact <=1500-char checkpoint."""
        if node is None or threshold <= 0:
            return ""
        old_client = None
        prev_toks = 0
        last_out = ""
        with self._lock:
            prev_toks = int(node.get("tokens_used", 0))
            if prev_toks < threshold:
                return ""
            cur_cli = self._clients.get(node_id)
            nlock = (getattr(self, "_node_locks", None) or {}).get(node_id)
            lock_held = bool(nlock is not None and nlock.locked()) if nlock is not None else False
            if (cur_cli is not None and getattr(cur_cli, "busy", False)) or lock_held:
                return ""
            old_client = self._clients.pop(node_id, None)
            self._client_keys.pop(node_id, None)
            node["tokens_compacted"] = int(node.get("tokens_compacted", 0)) + prev_toks
            node["tokens_used"] = 0
            node["context_size"] = 0
            last_out = str(node.get("last_output") or "")
        if old_client is not None:
            try:
                old_client.close()
            except Exception:
                pass
        checkpoint = _extract_compact_handoff(last_out, ACP_COMPACT_CHECKPOINT_CHARS)
        self._append_timeline(
            "system",
            f"Tự nén & xả ngữ cảnh (>{threshold // 1000}k tok) · {node.get('title', node_id)}",
            f"Đã xả phiên cũ ({prev_toks:,} tok) để mở phiên mới nhẹ token, giữ checkpoint ({len(checkpoint)} ký tự).",
        )
        self._bump()
        return checkpoint

    def flush_and_compact_node(
        self,
        node_id: str,
        wf: dict[str, Any] | None = None,
        summary_hint: str = "",
        reason: str = "qa_pass",
        *,
        ignore_active_run_id: str = "",
    ) -> bool:
        """Compact a node's state into `rolling_context` (<=500 tok) and flush its warm ACP client & token counters."""
        nid = str(node_id or "").strip()
        if not nid:
            return False
        old_client = None
        prev_toks = 0
        node_title = nid
        rolled = ""
        with self._lock:
            node = self._find_node(nid, wf)
            if not isinstance(node, dict):
                return False
            cur_cli = self._clients.get(nid)
            nlock = (getattr(self, "_node_locks", None) or {}).get(nid)
            lock_held = bool(nlock is not None and nlock.locked()) if nlock is not None else False
            cli_busy = bool(cur_cli is not None and getattr(cur_cli, "busy", False))
            node_status = str(node.get("status") or "").strip().lower()
            status_busy = node_status in ("running", "waiting_permission", "waiting_gate", "waiting_timer")
            ignore_rid = str(ignore_active_run_id or "").strip()
            active_runs_map = getattr(self, "_active_runs_by_id", None) or {}
            if ignore_rid:
                active_busy = any(
                    nid in (ar.get("active_nodes") or ())
                    for r_id, ar in active_runs_map.items()
                    if r_id != ignore_rid
                )
            else:
                active_busy = (nid in getattr(self, "_active_nodes", ())) or any(
                    nid in (ar.get("active_nodes") or ()) for ar in active_runs_map.values()
                )
            if cli_busy or lock_held or status_busy or active_busy:
                return False
            prev_toks = int(node.get("tokens_used", 0))
            hint_txt = str(summary_hint or "").strip()
            if cur_cli is None and prev_toks <= 0 and not hint_txt:
                return False
            old_client = self._clients.pop(nid, None)
            self._client_keys.pop(nid, None)
            last_out_txt = str(node.get("last_output") or "").strip()
            src_txt = hint_txt or last_out_txt
            extra_qa_rules: list[str] = []
            if hint_txt and last_out_txt and last_out_txt != hint_txt:
                extra_qa_rules.extend(extract_qa_learn_lines(last_out_txt, max_items=6))
            if src_txt or extra_qa_rules:
                rolled = compact_rolling_context(
                    str(node.get("rolling_context") or ""),
                    src_txt,
                    node_id=str(node.get("id") or nid),
                    qa_learn_rules=extra_qa_rules or None,
                    max_tokens=DEFAULT_ROLLING_CONTEXT_MAX_TOKENS,
                )
                node["rolling_context"] = rolled
            else:
                rolled = str(node.get("rolling_context") or "")
            if prev_toks > 0:
                node["tokens_compacted"] = int(node.get("tokens_compacted", 0)) + prev_toks
            node["tokens_used"] = 0
            node["context_size"] = 0
            node_title = str(node.get("title") or nid)
            if hasattr(self, "_save_workflows"):
                try:
                    self._save_workflows()
                except Exception:
                    pass
        if old_client is not None:
            try:
                old_client.close()
            except Exception:
                pass
        self._append_timeline(
            "system",
            f"Nén & xả ngữ cảnh ({reason}) · {node_title}",
            f"Đã xả phiên cũ ({prev_toks:,} tok), giữ rolling_context ({len(rolled)} ký tự).",
        )
        self._bump()
        return True

    def _build_failover_history_context(
        self,
        node_id: str,
        eff_wf: dict[str, Any],
        *,
        max_msgs: int = 8,
        max_chars: int = 4000,
    ) -> str:
        """Build compact, Zero-PII recent history from node['messages'] so Hot-Failover preserves conversation context."""
        with self._lock:
            if node_id == "direct":
                raw_msgs = list(self._direct_messages)
            else:
                nd = self._find_node(node_id, eff_wf)
                raw_msgs = list(nd.get("messages") or []) if isinstance(nd, dict) else []
        prior: list[tuple[str, str]] = []
        for m in raw_msgs:
            if not isinstance(m, dict):
                continue
            role = str(m.get("role") or "").strip().lower()
            if role not in ("user", "assistant", "handoff"):
                continue
            txt = str(m.get("text") or "").strip()
            if not txt:
                continue
            safe_txt = sanitize_text_zero_pii(txt, max_len=800)
            if safe_txt:
                prior.append((role.upper(), safe_txt))
        if not prior:
            return ""
        lines: list[str] = []
        used = 0
        for role_lbl, body in reversed(prior[-max_msgs:]):
            line = f"[{role_lbl}]: {body}"
            if used + len(line) > max_chars and lines:
                break
            lines.append(line)
            used += len(line) + 1
        lines.reverse()
        return "[RECENT NODE HISTORY (Hot-Failover Context)]\n" + "\n".join(lines) + "\n[/RECENT NODE HISTORY]"

    def _execute_tool_for_node(
        self,
        node_id: str,
        tool_id: str,
        model_id: str,
        prompt_text: str,
        system_prompt: str = "",
        acp_mode: str = "default",
        user_visible_prompt: str = "",
        handoff_label: str = "",
        cwd: str = "",
        silent_stream: bool = False,
        shared_prefix: str = "",
        wf: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        eff_wf = wf or self._active_wf()
        eff_cwd = cwd or eff_wf.get("cwd", self._default_cwd)
        prompt_text = str(
            self._hooks.apply_pipeline(
                "before_prompt_dispatch",
                prompt_text,
                node_id=node_id,
                tool_id=tool_id,
                model_id=model_id,
                cwd=eff_cwd,
                workflow_id=str(eff_wf.get("id") or ""),
            )
            or prompt_text
        )
        # Snapshot recent node history BEFORE appending this turn's prompt so Hot-Failover can preserve prior context cleanly
        prior_history_ctx = self._build_failover_history_context(node_id, eff_wf)
        if handoff_label:
            self._append_node_msg(node_id, "handoff", user_visible_prompt or prompt_text, meta={"handoff_label": handoff_label}, wf=eff_wf)
        elif user_visible_prompt:
            self._append_node_msg(node_id, "user", user_visible_prompt, wf=eff_wf)

        # Pure Deterministic Script Node (`tool_id == "script"`) MUST NEVER trigger Quota Auto-Fallback
        # to an AI LLM, NEVER check cooldowns, and NEVER pollute the global Quota Cooldown table even
        # when its stderr happens to contain "HTTP 429", "503", or rate-limit text.
        if str(tool_id or "").strip().lower() == SCRIPT_TOOL_ID:
            res = self._execute_single_tool_for_node(
                node_id=node_id,
                tool_id=SCRIPT_TOOL_ID,
                model_id="deterministic",
                prompt_text=prompt_text,
                system_prompt=system_prompt,
                acp_mode=acp_mode,
                eff_cwd=eff_cwd,
                silent_stream=silent_stream,
                shared_prefix="",
                eff_wf=eff_wf,
            )
            node_cur_upd = self._find_node(node_id, eff_wf)
            lbl_used = "script/deterministic"
            if isinstance(node_cur_upd, dict):
                with self._lock:
                    node_cur_upd["last_model_label"] = lbl_used
                    node_cur_upd["last_fallback_used"] = False
            out_payload = {
                **res,
                "fallback_used": False,
                "effective_provider": SCRIPT_TOOL_ID,
                "effective_model": "deterministic",
                "effective_tool_id": SCRIPT_TOOL_ID,
                "last_model_label": lbl_used,
                "attempts": [
                    {
                        "provider": SCRIPT_TOOL_ID,
                        "model": "deterministic",
                        "tool_id": SCRIPT_TOOL_ID,
                        "status": "ok",
                        "is_fallback": False,
                    }
                ],
            }
            self._emit_after_node_output(
                node_id=node_id,
                node_type=str((node_cur_upd or {}).get("type") or ""),
                text=str(out_payload.get("text") or ""),
                media=list(out_payload.get("media") or []),
                wf=eff_wf,
                extra={
                    "tool_id": SCRIPT_TOOL_ID,
                    "provider": SCRIPT_TOOL_ID,
                    "model_id": "deterministic",
                    "fallback_used": False,
                    "tokens_used": 0,
                },
            )
            return out_payload

        primary_provider = infer_provider_from_tool_id(tool_id)
        if tool_id.startswith("api:"):
            cid_p = tool_id.split(":", 1)[1]
            c_raw = self._get_connector_raw(cid_p)
            if isinstance(c_raw, dict) and c_raw.get("provider"):
                primary_provider = normalize_provider_id(str(c_raw.get("provider")))
        elif tool_id.startswith(("native:", "local:")):
            r_raw = self._llm_mgr.get_runner_raw(tool_id)
            if isinstance(r_raw, dict) and r_raw.get("provider"):
                primary_provider = normalize_provider_id(str(r_raw.get("provider")))

        node_obj_pre = self._find_node(node_id, eff_wf)
        wf_auto_fb = bool(eff_wf.get("auto_fallback", True))
        node_raw_fb = node_obj_pre.get("auto_fallback") if isinstance(node_obj_pre, dict) else None
        allow_fb = wf_auto_fb if node_raw_fb is None else bool(node_raw_fb)
        node_cd_sec = (
            int(node_obj_pre.get("cooldown_sec") or node_obj_pre.get("fallback_cooldown_sec") or 0)
            if isinstance(node_obj_pre, dict)
            else 0
        )
        wf_cd_sec = int(eff_wf.get("cooldown_sec") or eff_wf.get("fallback_cooldown_sec") or 0)
        eff_cd_sec = (
            node_cd_sec
            if node_cd_sec > 0
            else (wf_cd_sec if wf_cd_sec > 0 else self._fallback_mgr.cooldown_sec)
        )
        extra_chains: list[list[Any]] = []
        if isinstance(node_obj_pre, dict) and isinstance(node_obj_pre.get("fallback_chain"), list) and node_obj_pre["fallback_chain"]:
            extra_chains.append(list(node_obj_pre["fallback_chain"]))
        if isinstance(eff_wf.get("fallback_chain"), list) and eff_wf["fallback_chain"]:
            extra_chains.append(list(eff_wf["fallback_chain"]))

        candidates = self._fallback_mgr.build_execution_candidates(
            primary_provider=primary_provider,
            primary_model=str(model_id or ""),
            primary_tool_id=str(tool_id or ""),
            primary_connector_id=tool_id.split(":", 1)[1] if tool_id.startswith("api:") else "",
            extra_chains=extra_chains,
            allow_fallback=allow_fb,
        )

        attempts: list[dict[str, Any]] = []
        any_quota_block = False
        last_quota_reason = ""
        last_cat = "quota"

        for cand in candidates:
            c_tid = str(cand.get("tool_id") or tool_id).strip()
            c_mod = str(cand.get("model") or "").strip()
            c_prov = normalize_provider_id(str(cand.get("provider") or infer_provider_from_tool_id(c_tid)))
            is_fb = bool(cand.get("is_fallback", False))

            cd_hit = self._fallback_mgr.is_in_cooldown(c_prov, c_mod, tool_id=c_tid)
            if cd_hit is not None:
                any_quota_block = True
                last_quota_reason = str(cd_hit.get("reason") or "cooldown_active")
                last_cat = str(cd_hit.get("category") or "quota")
                attempts.append(
                    {
                        "provider": c_prov,
                        "model": c_mod,
                        "tool_id": c_tid,
                        "status": "skipped_cooldown",
                        "remaining_sec": int(cd_hit.get("remaining_sec") or 0),
                    }
                )
                continue

            if is_fb:
                self._set_node_status(
                    node_id,
                    "running",
                    f"Auto-Fallback -> {c_prov}/{c_mod or 'default'}...",
                    wf=eff_wf,
                )
                self._append_timeline(
                    "system",
                    f"Quota Auto-Fallback · {node_id}",
                    sanitize_text_zero_pii(f"Switched to {c_prov} ({c_mod or 'default'}) after {last_cat}.", max_len=200),
                )

            try:
                eff_prompt_text = (
                    f"{prior_history_ctx}\n\n[CURRENT REQUEST]\n{prompt_text}"
                    if (is_fb and prior_history_ctx)
                    else prompt_text
                )
                res = self._execute_single_tool_for_node(
                    node_id=node_id,
                    tool_id=c_tid,
                    model_id=c_mod,
                    prompt_text=eff_prompt_text,
                    system_prompt=system_prompt,
                    acp_mode=acp_mode,
                    eff_cwd=eff_cwd,
                    silent_stream=silent_stream,
                    shared_prefix=shared_prefix,
                    eff_wf=eff_wf,
                )
                eff_mod_used = str(res.get("model") or c_mod or "default")
                lbl_used = f"{c_prov}/{eff_mod_used}"
                node_cur_upd = self._find_node(node_id, eff_wf)
                if isinstance(node_cur_upd, dict):
                    with self._lock:
                        node_cur_upd["last_model_label"] = sanitize_text_zero_pii(lbl_used, max_len=96)
                        node_cur_upd["last_fallback_used"] = is_fb
                        if is_fb:
                            hist = node_cur_upd.setdefault("fallback_history", [])
                            hist.append(
                                {
                                    "ts": round(time.time(), 3),
                                    "from_provider": primary_provider,
                                    "from_model": str(model_id or ""),
                                    "to_provider": c_prov,
                                    "to_model": eff_mod_used,
                                    "category": last_cat,
                                    "reason": sanitize_text_zero_pii(last_quota_reason, max_len=160),
                                }
                            )
                            if len(hist) > 20:
                                del hist[:-20]
                if is_fb:
                    self._fallback_mgr.record_history(
                        event="node_fallback_success",
                        from_provider=primary_provider,
                        from_model=str(model_id or ""),
                        to_provider=c_prov,
                        to_model=eff_mod_used,
                        category=last_cat,
                        reason=last_quota_reason,
                        node_id=node_id,
                        workflow_id=str(eff_wf.get("id") or ""),
                    )
                attempts.append(
                    {
                        "provider": c_prov,
                        "model": eff_mod_used,
                        "tool_id": c_tid,
                        "status": "ok",
                        "is_fallback": is_fb,
                    }
                )
                out_payload = {
                    **res,
                    "fallback_used": is_fb,
                    "effective_provider": c_prov,
                    "effective_model": eff_mod_used,
                    "effective_tool_id": c_tid,
                    "last_model_label": lbl_used,
                    "attempts": attempts,
                }
                self._emit_after_node_output(
                    node_id=node_id,
                    node_type=str((node_cur_upd or {}).get("type") or ""),
                    text=str(out_payload.get("text") or ""),
                    media=list(out_payload.get("media") or []),
                    wf=eff_wf,
                    extra={
                        "tool_id": c_tid,
                        "provider": c_prov,
                        "model_id": eff_mod_used,
                        "fallback_used": is_fb,
                        "tokens_used": int(out_payload.get("tokens_used") or 0),
                    },
                )
                return out_payload
            except InterruptedError:
                raise
            except Exception as exc:
                should_fb, cat, clean_reason = classify_fallback_error(exc)
                if should_fb and allow_fb:
                    any_quota_block = any_quota_block or (cat == "quota")
                    last_quota_reason = clean_reason
                    last_cat = cat
                    st_code = extract_http_status(exc) or (429 if cat == "quota" else 503)
                    self._fallback_mgr.mark_cooldown(
                        c_prov,
                        c_mod,
                        reason=clean_reason,
                        tool_id=c_tid,
                        cooldown_sec=eff_cd_sec,
                        http_status=st_code,
                        category=cat,
                        node_id=node_id,
                        workflow_id=str(eff_wf.get("id") or ""),
                    )
                    attempts.append(
                        {
                            "provider": c_prov,
                            "model": c_mod,
                            "tool_id": c_tid,
                            "status": "quota_cooldown" if cat == "quota" else "unavailable_cooldown",
                            "category": cat,
                            "http_status": st_code,
                            "reason": clean_reason,
                        }
                    )
                    continue
                if is_fb:
                    attempts.append(
                        {
                            "provider": c_prov,
                            "model": c_mod,
                            "tool_id": c_tid,
                            "status": "error",
                            "reason": sanitize_text_zero_pii(str(exc), max_len=160),
                        }
                    )
                    continue
                raise

        if any_quota_block:
            cds = self._fallback_mgr.list_active_cooldowns()
            retry_after = min((int(c.get("remaining_sec") or 0) for c in cds), default=60)
            raise QuotaCooldownActiveError(
                sanitize_text_zero_pii(last_quota_reason or "Quota/rate-limit cooldown active for all fallback candidates.", max_len=240),
                provider=primary_provider,
                model=str(model_id or ""),
                retry_after_sec=retry_after,
                active_cooldowns=cds,
                attempts=attempts,
            )

        raise RuntimeError(f"Tool execution failed with no available candidate for: {tool_id}")

    def _execute_single_tool_for_node(
        self,
        *,
        node_id: str,
        tool_id: str,
        model_id: str,
        prompt_text: str,
        system_prompt: str = "",
        acp_mode: str = "default",
        eff_cwd: str = "",
        silent_stream: bool = False,
        shared_prefix: str = "",
        eff_wf: dict[str, Any],
    ) -> dict[str, Any]:
        # Path -1: Pure Deterministic Script Node (`tool_id == "script"`, 0 AI tokens)
        if str(tool_id or "").strip().lower() == SCRIPT_TOOL_ID:
            node_sc = self._find_node(node_id, eff_wf)
            sc_cmd = str((node_sc or {}).get("script_command") or "").strip() or str(system_prompt or "").strip()
            if not sc_cmd:
                raise RuntimeError("Script node requires 'script_command'.")
            sc_timeout = float((node_sc or {}).get("script_timeout_sec") or DEFAULT_SCRIPT_TIMEOUT_SEC)
            self._set_node_status(node_id, "running", "Running deterministic script (0 tokens)...", wf=eff_wf)
            msg_entry = self._append_node_msg(
                node_id,
                "assistant",
                "",
                streaming=True,
                meta={"tool_id": SCRIPT_TOOL_ID, "model_id": "deterministic"},
                wf=eff_wf,
            )
            msg_id = int(msg_entry["id"])
            run_cancel_evt = self._current_cancel_evt(eff_wf["id"])
            try:
                sc_res = execute_script_node(
                    sc_cmd,
                    eff_cwd,
                    timeout_sec=sc_timeout,
                    cancel_evt=run_cancel_evt,
                    input_text=prompt_text,
                    raise_on_error=True,
                )
            except Exception:
                self._finish_stream_msg(node_id, msg_id, wf=eff_wf)
                raise
            if not silent_stream:
                self._replace_node_msg(node_id, msg_id, sc_res.get("text") or "", finish_streaming=True, wf=eff_wf)
            else:
                self._finish_stream_msg(node_id, msg_id, wf=eff_wf)
            return {**sc_res, "msg_id": msg_id, "tokens_used": 0, "model": "deterministic"}

        def _exec_runner_with_tools(runner_cfg: dict[str, Any], eff_model: str) -> dict[str, Any]:
            r_label = str(runner_cfg.get("name") or tool_id)
            node_cfg = self._find_node(node_id, eff_wf)
            node_max_steps = (
                int(node_cfg.get("max_tool_steps"))
                if isinstance(node_cfg, dict) and node_cfg.get("max_tool_steps") is not None
                else DEFAULT_MAX_TOOL_STEPS
            )

            def _tool_perm_broker(tname: str, targs: dict[str, Any]) -> bool:
                if bool(eff_wf.get("auto_approve")):
                    return True
                perm_res = self._request_user_permission(
                    node_id,
                    {
                        "toolCall": {
                            "title": f"{tname} ({r_label})",
                            "kind": tname,
                            "rawInput": targs,
                        },
                        "options": [
                            {"optionId": "allow_once", "kind": "allow_once", "name": "Allow"},
                            {"optionId": "reject_once", "kind": "reject_once", "name": "Reject"},
                        ],
                    },
                )
                outcome = (perm_res or {}).get("outcome") if isinstance(perm_res, dict) else {}
                return str((outcome or {}).get("optionId") or "") == "allow_once"

            mcp_session = None
            open_mcp_fn = getattr(self, "_open_node_native_mcp_session", None)
            if callable(open_mcp_fn) and node_max_steps > 0:
                try:
                    mcp_session = open_mcp_fn(node_id, wf=eff_wf)
                except Exception:
                    mcp_session = None

            # Static-First KV Prompt Cache Ordering for Native API / Local LLM:
            # Keep static blocks (System Role, Shared Lane Cache/Contract, Scoped MCP tools)
            # byte-identical in `eff_static_sys`, and put dynamic blocks (`rolling_context`, run input)
            # strictly at the tail in `eff_dynamic_usr`.
            static_blocks: list[tuple[str, str]] = []
            if system_prompt:
                static_blocks.append(("VAI TRÒ NODE", system_prompt))
            _cj_instr = build_compact_json_output_instruction(
                str((node_cfg or {}).get("type") or "") if isinstance(node_cfg, dict) else "",
                (eff_wf or {}).get("internal_protocol", DEFAULT_INTERNAL_PROTOCOL) if isinstance(eff_wf, dict) else DEFAULT_INTERNAL_PROTOCOL,
            )
            if _cj_instr:
                static_blocks.append(("COMPACT_JSON_OUTPUT", _cj_instr))
            if shared_prefix:
                static_blocks.append(("", shared_prefix))
            if mcp_session is not None and getattr(mcp_session, "tool_specs", None):
                mcp_tlist = ", ".join(
                    str(s.get("name") or "")
                    for s in mcp_session.tool_specs
                    if isinstance(s, dict) and s.get("name")
                )
                if mcp_tlist:
                    static_blocks.append(("SCOPED_MCP_TOOLS", mcp_tlist))
            dynamic_blocks: list[tuple[str, str]] = []
            rolling_ctx = str((node_cfg or {}).get("rolling_context") or "").strip() if isinstance(node_cfg, dict) else ""
            if rolling_ctx:
                dynamic_blocks.append(("ROLLING_CONTEXT", rolling_ctx))
            dynamic_blocks.append(("ĐẦU VÀO", prompt_text))
            assembled_kv = assemble_static_first_prompt(static_blocks, dynamic_blocks)
            has_dynamic_kv = any(str(c or "").strip() for _, c in dynamic_blocks)
            eff_static_sys, eff_dynamic_usr = split_static_prefix_and_dynamic_suffix(assembled_kv)
            if not eff_static_sys and static_blocks and not has_dynamic_kv:
                eff_static_sys = assembled_kv
                eff_dynamic_usr = ""
            elif not eff_dynamic_usr:
                eff_dynamic_usr = prompt_text

            self._set_node_status(node_id, "running", f"Calling {r_label}...", wf=eff_wf)
            msg_entry = self._append_node_msg(node_id, "assistant", "", streaming=True, meta={"tool_id": tool_id, "model_id": eff_model}, wf=eff_wf)
            msg_id = int(msg_entry["id"])
            try:
                res = self._llm_mgr.execute_single_runner(
                    runner_cfg,
                    eff_dynamic_usr,
                    system_prompt=eff_static_sys,
                    model_override=eff_model,
                    cwd=eff_cwd,
                    enable_tools=(node_max_steps > 0),
                    max_tool_steps=node_max_steps,
                    permission_broker=_tool_perm_broker,
                    mcp_session=mcp_session,
                )
            except Exception:
                self._finish_stream_msg(node_id, msg_id, wf=eff_wf)
                raise
            finally:
                if mcp_session is not None:
                    try:
                        mcp_session.close()
                    except Exception:
                        pass
            node = self._find_node(node_id, eff_wf)
            if node is not None and res.get("tokens_used"):
                with self._lock:
                    add_toks = int(res["tokens_used"])
                    node["tokens_used"] = add_toks
                    node["tokens_total"] = max(
                        int(node.get("tokens_total", 0)) + add_toks,
                        int(node.get("tokens_compacted", 0)) + add_toks,
                    )
                    if res.get("context_size"):
                        node["context_size"] = int(res["context_size"])
            if not silent_stream:
                self._replace_node_msg(node_id, msg_id, res.get("text") or "", finish_streaming=True, wf=eff_wf)
            return {**res, "msg_id": msg_id}

        # Path 0: Official Native API or Local LLM Runner (`native:<id>` / `local:<id>`) with Agentic Tool-Calling Loop
        if tool_id.startswith(("native:", "local:")):
            runner = self._llm_mgr.get_runner_raw(tool_id)
            if not runner:
                raise RuntimeError(f"LLM runner not configured: {tool_id}")
            eff_model = str(model_id or runner.get("model") or "")
            return _exec_runner_with_tools(runner, eff_model)

        # Path 1: Third-party API connector (`api:<id>`)
        if tool_id.startswith("api:"):
            cid = tool_id.split(":", 1)[1]
            conn = self._get_connector_raw(cid)
            if not conn:
                raise RuntimeError(f"Không tìm thấy kết nối API: {cid}")
            c_kind = str(conn.get("kind") or "").strip().lower()
            if c_kind in ("native_api", "local_llm"):
                c_prov = normalize_provider_id(str(conn.get("provider") or ""))
                c_preset = ALL_LLM_PRESETS.get(c_prov) or {}
                c_base = str(conn.get("base_url") or c_preset.get("base_url") or "").strip().rstrip("/")
                c_proto = str(conn.get("protocol") or "").strip().lower()
                if c_proto not in ("openai", "gemini", "anthropic", "ollama"):
                    if c_prov == "gemini":
                        c_proto = "gemini"
                    elif c_prov == "anthropic":
                        c_proto = "anthropic"
                    elif c_prov == "ollama" and not c_base.endswith(("/v1", "/chat/completions")):
                        c_proto = "ollama"
                    else:
                        c_proto = str(c_preset.get("protocol") or "openai")
                if not c_base:
                    if c_proto == "ollama":
                        c_base = "http://127.0.0.1:11434"
                    elif c_proto == "gemini":
                        c_base = "https://generativelanguage.googleapis.com/v1beta"
                    elif c_proto == "anthropic":
                        c_base = "https://api.anthropic.com/v1"
                    else:
                        c_base = "https://api.openai.com/v1"
                eff_model = str(model_id or conn.get("model") or c_preset.get("default_model") or "")
                runner_from_conn = {
                    "id": cid,
                    "tool_id": tool_id,
                    "name": str(conn.get("name") or cid),
                    "kind": "local" if c_kind == "local_llm" else "native",
                    "mode": c_kind,
                    "provider": c_prov or ("ollama" if c_proto == "ollama" else "openai"),
                    "protocol": c_proto,
                    "base_url": c_base,
                    "model": eff_model,
                    "api_key": str(conn.get("api_key") or "").strip(),
                    "headers": conn.get("headers") if isinstance(conn.get("headers"), dict) else {},
                    "enabled": True,
                    "timeout_sec": DEFAULT_RUNNER_TIMEOUT_SEC,
                }
                return _exec_runner_with_tools(runner_from_conn, eff_model)
            self._set_node_status(node_id, "running", f"Đang gọi {conn.get('name', cid)}...", wf=eff_wf)
            msg_entry = self._append_node_msg(node_id, "assistant", "", streaming=True, meta={"tool_id": tool_id, "model_id": model_id}, wf=eff_wf)
            msg_id = int(msg_entry["id"])
            eff_api_sys = system_prompt
            eff_api_usr = prompt_text
            if c_kind in ("gemini_api", "anthropic_api", "anthropic_llm", "openai_llm", "ollama_llm"):
                node_api_cfg = self._find_node(node_id, eff_wf)
                api_static: list[tuple[str, str]] = []
                if system_prompt:
                    api_static.append(("VAI TRÒ NODE", system_prompt))
                _cj_api_instr = build_compact_json_output_instruction(
                    str((node_api_cfg or {}).get("type") or "") if isinstance(node_api_cfg, dict) else "",
                    (eff_wf or {}).get("internal_protocol", DEFAULT_INTERNAL_PROTOCOL) if isinstance(eff_wf, dict) else DEFAULT_INTERNAL_PROTOCOL,
                )
                if _cj_api_instr:
                    api_static.append(("COMPACT_JSON_OUTPUT", _cj_api_instr))
                if shared_prefix:
                    api_static.append(("", shared_prefix))
                api_dyn: list[tuple[str, str]] = []
                api_roll = str((node_api_cfg or {}).get("rolling_context") or "").strip() if isinstance(node_api_cfg, dict) else ""
                if api_roll:
                    api_dyn.append(("ROLLING_CONTEXT", api_roll))
                api_dyn.append(("ĐẦU VÀO", prompt_text))
                kv_api = assemble_static_first_prompt(api_static, api_dyn)
                has_api_dyn = any(str(c or "").strip() for _, c in api_dyn)
                s_pre, d_suf = split_static_prefix_and_dynamic_suffix(kv_api)
                if not s_pre and api_static and not has_api_dyn:
                    eff_api_sys = kv_api
                    eff_api_usr = ""
                else:
                    eff_api_sys = s_pre or system_prompt
                    eff_api_usr = d_suf or prompt_text
            try:
                res = _run_third_party_connector(
                    conn,
                    model_override=model_id,
                    system_prompt=eff_api_sys,
                    user_prompt=eff_api_usr,
                    media_dir=self._media_dir,
                    local_speaker=self._speaker,
                )
            except Exception:
                self._finish_stream_msg(node_id, msg_id, wf=eff_wf)
                raise
            node = self._find_node(node_id, eff_wf)
            if node is not None and res.get("tokens_used"):
                with self._lock:
                    add_toks = int(res["tokens_used"])
                    node["tokens_used"] = add_toks
                    node["tokens_total"] = max(
                        int(node.get("tokens_total", 0)) + add_toks,
                        int(node.get("tokens_compacted", 0)) + add_toks,
                    )
                    if res.get("context_size"):
                        node["context_size"] = int(res["context_size"])
            if not silent_stream:
                self._replace_node_msg(node_id, msg_id, res.get("text") or "", finish_streaming=True, wf=eff_wf)
                if res.get("media"):
                    self._attach_msg_media(node_id, msg_id, res.get("media") or [], wf=eff_wf)
            return {**res, "msg_id": msg_id}

        # Path 2: Antigravity 2.0 IDE
        if tool_id == "antigravity_ide":
            full_p = f"{system_prompt}\n\n{prompt_text}".strip() if system_prompt else prompt_text
            txt, msg_id = self._run_on_antigravity_ide(node_id, model_id, full_p, silent_stream=silent_stream, cwd=eff_cwd, wf=eff_wf)
            return {"text": txt, "msg_id": msg_id, "tokens_used": 0, "context_size": 0, "media": []}

        # Path 3: ACP CLI (agy acp, gemini --acp, claude, codex, opencode, ...)
        tool = self._get_tool(tool_id)
        if not tool:
            raise RuntimeError(f"Không tìm thấy công cụ: {tool_id}")
        node_pre = self._find_node(node_id, eff_wf)
        compact_cp = self._maybe_compact_warm_client(node_id, node_pre)
        self._set_node_status(node_id, "running", f"Đang khởi động {tool['short_name']}...", wf=eff_wf)
        client = self._ensure_acp_client(node_id, tool, eff_cwd, wf=eff_wf)
        if model_id:
            client.set_model(model_id)
        if acp_mode:
            client.set_mode(acp_mode)

        msg_entry = self._append_node_msg(node_id, "assistant", "", streaming=True, meta={"tool_id": tool_id, "model_id": model_id}, wf=eff_wf)
        msg_id = int(msg_entry["id"])
        raw_chunks: list[str] = []
        silent_status_set = [False]

        def _on_upd(upd: dict[str, Any]) -> None:
            kind = str(upd.get("sessionUpdate") or "")
            if kind == "agent_message_chunk":
                content = upd.get("content") or {}
                txt = content.get("text") if isinstance(content, dict) else ""
                if txt:
                    s_txt = str(txt)
                    raw_chunks.append(s_txt)
                    if not silent_stream:
                        self._append_stream_chunk(node_id, msg_id, s_txt, wf=eff_wf)
                        self._set_node_status(node_id, "running", "Đang viết phản hồi...", wf=eff_wf)
                    elif not silent_status_set[0]:
                        silent_status_set[0] = True
                        self._set_node_status(node_id, "running", "Đang lên cấu trúc sơ đồ & quy tắc...", wf=eff_wf)
            elif kind == "agent_thought_chunk":
                self._set_node_status(node_id, "running", "Đang suy luận...", wf=eff_wf)
            elif kind in ("tool_call", "tool_call_update"):
                title = str(upd.get("title") or upd.get("kind") or "Đang chạy công cụ").strip()
                if title:
                    self._set_node_status(node_id, "running", f"Đang chạy: {_short_preview(title, 38)}", wf=eff_wf)
            elif kind == "usage_update":
                used = int(upd.get("used") or 0)
                size = int(upd.get("size") or 0)
                node_obj = self._find_node(node_id, eff_wf)
                if node_obj is not None:
                    with self._lock:
                        if used > 0:
                            node_obj["tokens_used"] = used
                            node_obj["tokens_total"] = max(
                                int(node_obj.get("tokens_total", 0)),
                                int(node_obj.get("tokens_compacted", 0)) + used,
                            )
                        if size > 0:
                            node_obj["context_size"] = size
                    self._bump()

        client._on_update = _on_upd
        self._set_node_status(node_id, "running", f"{tool['short_name']} đang xử lý...", wf=eff_wf)
        is_seeded = bool(getattr(client, "_seeded", False))
        if not is_seeded:
            # Static-First KV Prompt Cache Ordering:
            # Static blocks FIRST (System Role, Fixed Rules, Shared Lane Cache/Notebook, Scoped MCP summary)
            # Dynamic blocks LAST (Checkpoint if compacted, Run Input / Task / Delta Diff).
            static_blocks: list[tuple[str, str]] = []
            if system_prompt:
                static_blocks.append(("VAI TRÒ NODE", system_prompt))
            _cj_cli_instr = build_compact_json_output_instruction(
                str((node_pre or {}).get("type") or "") if isinstance(node_pre, dict) else "",
                (eff_wf or {}).get("internal_protocol", DEFAULT_INTERNAL_PROTOCOL) if isinstance(eff_wf, dict) else DEFAULT_INTERNAL_PROTOCOL,
            )
            if _cj_cli_instr:
                static_blocks.append(("COMPACT_JSON_OUTPUT", _cj_cli_instr))
            if shared_prefix:
                static_blocks.append(("", shared_prefix))
            if getattr(client, "mcp_servers", None):
                mcp_names = ", ".join(str(m.get("name") or "") for m in client.mcp_servers if m.get("name"))
                if mcp_names:
                    static_blocks.append(("SCOPED_MCP_SERVERS", mcp_names))
            dynamic_blocks: list[tuple[str, str]] = []
            if compact_cp:
                dynamic_blocks.append(("CHECKPOINT PHIÊN TRƯỚC", compact_cp))
            rolling_ctx = str((node_pre or {}).get("rolling_context") or "").strip() if isinstance(node_pre, dict) else ""
            if rolling_ctx:
                dynamic_blocks.append(("ROLLING_CONTEXT", rolling_ctx))
            dynamic_blocks.append(("ĐẦU VÀO", prompt_text))
            full_p = assemble_static_first_prompt(static_blocks, dynamic_blocks)
        else:
            # Delta-Only Warm Session: avoid repeating [VAI TRÒ NODE]; forward only newly added QA_LEARN rules if any.
            delta_rules_prefix = ""
            if node_pre is not None:
                cur_rules = list(node_pre.get("learned_rules") or [])
                prev_rc = int(getattr(client, "_seeded_rules_count", 0))
                if len(cur_rules) > prev_rc:
                    delta_rules_prefix = (
                        "[QUY TẮC TỰ HỌC MỚI BỔ SUNG]\n"
                        + "\n".join(f"- {r}" for r in cur_rules[prev_rc:])
                        + "\n\n"
                    )
            full_p = f"{delta_rules_prefix}{prompt_text}"
        t_start = time.time()
        prev_turn_total = 0
        if node_pre is not None:
            with self._lock:
                prev_turn_total = max(
                    int(node_pre.get("tokens_total", 0)),
                    int(node_pre.get("tokens_used", 0)) + int(node_pre.get("tokens_compacted", 0)),
                )
        run_cancel_evt = self._current_cancel_evt(eff_wf["id"])
        try:
            res = client.prompt(full_p, timeout=900.0)
            client._seeded = True
            if node_pre is not None:
                client._seeded_rules_count = len(node_pre.get("learned_rules") or [])
            usage = (res or {}).get("usage") if isinstance(res, dict) else None
            toks = 0
            if isinstance(usage, dict):
                toks = int(usage.get("totalTokens") or 0)
                ctx_toks = int(usage.get("contextTokens") or usage.get("inputTokens") or 0)
                node_obj = self._find_node(node_id, eff_wf)
                if node_obj is not None and (toks > 0 or ctx_toks > 0):
                    with self._lock:
                        if ctx_toks > 0:
                            node_obj["tokens_used"] = ctx_toks
                        elif toks > 0:
                            node_obj["tokens_used"] = max(int(node_obj.get("tokens_used", 0)), toks)
                        if toks > 0:
                            node_obj["tokens_total"] = max(
                                prev_turn_total + toks,
                                int(node_obj.get("tokens_total", 0)),
                                int(node_obj.get("tokens_compacted", 0)) + int(node_obj.get("tokens_used", 0)),
                            )
            if silent_stream:
                final_text = "".join(raw_chunks)
                if run_cancel_evt.is_set():
                    self._finish_stream_msg(node_id, msg_id, wf=eff_wf)
                    raise InterruptedError("Người dùng đã dừng Workflow.")
                return {"text": final_text.strip(), "msg_id": msg_id, "tokens_used": toks, "context_size": 0, "media": []}

            final_text = self._finish_stream_msg(node_id, msg_id, wf=eff_wf)
            if run_cancel_evt.is_set():
                raise InterruptedError("Người dùng đã dừng Workflow.")
            node_cur = self._find_node(node_id, eff_wf)
            harvested = (
                self._harvest_generated_images(final_text, t_start, eff_cwd, wf=eff_wf)
                if (node_cur and node_cur.get("type") in ("image", "agent", "review"))
                else []
            )
            if harvested:
                self._attach_msg_media(node_id, msg_id, harvested, wf=eff_wf)
            return {"text": final_text.strip(), "msg_id": msg_id, "tokens_used": toks, "context_size": 0, "media": harvested}
        except Exception:
            self._finish_stream_msg(node_id, msg_id, wf=eff_wf)
            raise
        finally:
            try:
                if getattr(client, "_on_update", None) is _on_upd:
                    client._on_update = None
            except Exception:
                pass

