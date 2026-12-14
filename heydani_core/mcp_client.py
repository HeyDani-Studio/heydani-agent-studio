"""Hey Dani Core — Native MCP Client (`stdio` & Streamable HTTP / SSE) and Scoped MCP Registry (v1.1.44).

100% Zero-PII, multi-OS (Windows/macOS/Linux) JSON-RPC 2.0 Model Context Protocol client:
- Supports `stdio` transport (subprocess spawn + full process-tree cleanup on close/timeout)
  and `streamable_http` / `sse` transport (JSON-RPC POST + SSE `data:` frame parsing + `Mcp-Session-Id`
  + mandatory SSRF protection reusing `validate_endpoint_url` and `safe_urlopen`).
- Implements MCP lifecycle: `initialize`, `notifications/initialized`, `tools/list`, `tools/call`.
- Provides `McpServerStore` for atomic persistence (`acp_mcp_servers.json`), strict `"***"` secret masking,
  scoped ACP `session/new` `mcpServers` serialization, and `NativeMcpToolSession` for Native API / Local LLM
  tool-calling integration with Permission Broker gating.
"""

from __future__ import annotations

import collections
import copy
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from typing import Any, Callable

from .constants import (
    CORE_VERSION,
    ProcessTreeGuard,
    _parse_bool,
    _win_creation_kwargs,
    close_proc_pipes,
    terminate_process_tree,
)
from .llm_fallback import (
    FallbackValidationError,
    mask_secret_value,
    safe_urlopen,
    sanitize_text_zero_pii,
    validate_endpoint_url,
)
from .storage import atomic_write_json

MCP_PROTOCOL_VERSION = "2025-03-26"
VALID_MCP_TRANSPORTS = ("stdio", "streamable_http", "http", "sse")
DEFAULT_MCP_TIMEOUT_SEC = 15.0

_SECRET_KEY_RE = re.compile(
    r"(?:auth|token|secret|key|pass|cookie|credential|bearer|private)",
    re.IGNORECASE,
)
_MCP_SAFE_ID_RE = re.compile(r"[^a-zA-Z0-9_\-]+")


class McpClientError(RuntimeError):
    """Structured error raised by Native MCP Client operations."""

    def __init__(self, message: str, *, code: str = "MCP_ERROR", status_code: int = 0) -> None:
        super().__init__(sanitize_text_zero_pii(str(message or "MCP error"), max_len=320))
        self.code = str(code or "MCP_ERROR")
        self.status_code = int(status_code or 0)


def _kill_proc_tree_safe(
    proc: subprocess.Popen | None,
    *,
    guard: ProcessTreeGuard | None = None,
) -> None:
    if proc is None and guard is None:
        return
    terminate_process_tree(proc, guard=guard)


def _is_secret_key(key: str) -> bool:
    return bool(_SECRET_KEY_RE.search(str(key or "")))


def mask_mcp_server_config(cfg: dict[str, Any]) -> dict[str, Any]:
    """Return a deep-copied MCP server descriptor with all secrets strictly masked as `'***'`."""
    out = copy.deepcopy(cfg) if isinstance(cfg, dict) else {}
    has_secret = False
    for sk in ("bearer_token", "api_key", "secret", "auth_token"):
        if sk in out:
            raw_v = str(out.get(sk) or "").strip()
            if raw_v:
                has_secret = True
                out[sk] = "***"
            else:
                out[sk] = ""
    raw_hdrs = out.get("headers")
    if isinstance(raw_hdrs, dict):
        masked_hdrs: dict[str, str] = {}
        for k, v in raw_hdrs.items():
            ks = str(k or "").strip()
            vs = str(v or "").strip()
            if not ks:
                continue
            if _is_secret_key(ks) and vs:
                has_secret = True
                masked_hdrs[ks] = "***"
            else:
                masked_hdrs[ks] = vs
        out["headers"] = masked_hdrs
    raw_env = out.get("env")
    if isinstance(raw_env, dict):
        masked_env: dict[str, str] = {}
        for k, v in raw_env.items():
            ks = str(k or "").strip()
            vs = str(v or "")
            if not ks:
                continue
            if _is_secret_key(ks) and vs.strip():
                has_secret = True
                masked_env[ks] = "***"
            else:
                masked_env[ks] = vs
        out["env"] = masked_env
    out["has_secret"] = has_secret
    return out


def normalize_mcp_transport(raw: Any) -> str:
    t = str(raw or "stdio").strip().lower().replace("-", "_")
    if t in ("http", "streamable_http", "streamablehttp"):
        return "streamable_http"
    if t == "sse":
        return "sse"
    if t == "stdio":
        return "stdio"
    raise FallbackValidationError(
        f"Unsupported MCP transport: {raw!r}. Use 'stdio', 'streamable_http', or 'sse'.",
        code="INVALID_MCP_TRANSPORT",
    )


def validate_mcp_server_config(
    payload: dict[str, Any],
    *,
    existing: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Validate and normalize an MCP server configuration (SSRF-safe, preserving '***' secrets)."""
    if not isinstance(payload, dict):
        raise FallbackValidationError("MCP server payload must be a JSON object.", code="INVALID_MCP_PAYLOAD")
    prev = existing if isinstance(existing, dict) else {}
    raw_id = str(payload.get("id") or prev.get("id") or "").strip()
    if raw_id:
        clean_id = _MCP_SAFE_ID_RE.sub("_", raw_id).strip("_")[:64]
    else:
        clean_id = f"mcp_{uuid.uuid4().hex[:8]}"
    if not clean_id:
        clean_id = f"mcp_{uuid.uuid4().hex[:8]}"

    name = str(payload.get("name") or prev.get("name") or clean_id).strip()[:80] or clean_id
    transport = normalize_mcp_transport(payload.get("transport") or payload.get("type") or prev.get("transport") or "stdio")
    enabled = _parse_bool(payload.get("enabled"), _parse_bool(prev.get("enabled"), True))
    try:
        timeout_sec = float(payload.get("timeout_sec") if payload.get("timeout_sec") is not None else (prev.get("timeout_sec") or DEFAULT_MCP_TIMEOUT_SEC))
    except (TypeError, ValueError):
        timeout_sec = DEFAULT_MCP_TIMEOUT_SEC
    timeout_sec = max(2.0, min(120.0, timeout_sec))

    # Secret-preserving dict merge helper
    def _merge_str_dict(raw_map: Any, prev_map: Any, *, preserve_masked: bool = True) -> dict[str, str]:
        p_dict = prev_map if isinstance(prev_map, dict) else {}
        if raw_map is None:
            return {str(k): str(v) for k, v in p_dict.items() if str(k).strip()}
        if not isinstance(raw_map, dict):
            return {}
        res: dict[str, str] = {}
        for k, v in raw_map.items():
            ks = str(k or "").strip()[:128]
            if not ks:
                continue
            vs = str(v if v is not None else "")
            if preserve_masked and vs.strip() == "***":
                if ks in p_dict:
                    res[ks] = str(p_dict[ks])
                # Never persist literal placeholder "***" when no prior secret value exists
                continue
            res[ks] = vs
        return res

    def _merge_secret_field(key: str) -> str:
        if key not in payload:
            return str(prev.get(key) or "").strip()
        val = str(payload.get(key) or "").strip()
        if val == "***":
            return str(prev.get(key) or "").strip()
        return val

    url = ""
    command = ""
    args: list[str] = []
    cwd = ""
    headers: dict[str, str] = {}
    env_map: dict[str, str] = {}
    bearer_token = _merge_secret_field("bearer_token")
    api_key = _merge_secret_field("api_key")

    if transport in ("streamable_http", "sse"):
        raw_url = str(payload.get("url") or payload.get("endpoint") or prev.get("url") or "").strip()
        # Mandatory SSRF protection reusing `validate_endpoint_url`
        url = validate_endpoint_url(raw_url, allow_empty=False)
        headers = _merge_str_dict(payload.get("headers"), prev.get("headers"), preserve_masked=True)
    else:
        command = str(payload.get("command") or payload.get("cmd") or prev.get("command") or "").strip()
        if not command:
            raise FallbackValidationError(
                "MCP stdio server requires a non-empty 'command'.",
                code="MISSING_MCP_COMMAND",
            )
        raw_args = payload.get("args") if "args" in payload else prev.get("args")
        if isinstance(raw_args, list):
            args = [str(a) for a in raw_args[:64]]
        elif isinstance(raw_args, str) and raw_args.strip():
            args = [a for a in raw_args.strip().split(" ") if a][:64]
        cwd = str(payload.get("cwd") if "cwd" in payload else (prev.get("cwd") or "")).strip()
        env_map = _merge_str_dict(payload.get("env"), prev.get("env"), preserve_masked=True)

    now = round(time.time(), 3)
    return {
        "id": clean_id,
        "name": name,
        "transport": transport,
        "enabled": enabled,
        "url": url,
        "command": command,
        "args": args,
        "cwd": cwd,
        "headers": headers,
        "env": env_map,
        "bearer_token": bearer_token,
        "api_key": api_key,
        "timeout_sec": timeout_sec,
        "description": str(payload.get("description") if "description" in payload else (prev.get("description") or "")).strip()[:240],
        "created_ts": float(prev.get("created_ts") or now),
        "updated_ts": now,
    }


def _parse_sse_jsonrpc_messages(raw_text: str) -> list[dict[str, Any]]:
    """Parse JSON-RPC 2.0 objects embedded in an SSE `text/event-stream` response body."""
    msgs: list[dict[str, Any]] = []
    data_lines: list[str] = []

    def _flush() -> None:
        if not data_lines:
            return
        payload = "\n".join(data_lines).strip()
        data_lines.clear()
        if not payload or payload == "[DONE]":
            return
        try:
            obj = json.loads(payload)
            if isinstance(obj, dict):
                msgs.append(obj)
            elif isinstance(obj, list):
                for item in obj:
                    if isinstance(item, dict):
                        msgs.append(item)
        except Exception:
            pass

    for line in str(raw_text or "").splitlines():
        if not line.strip():
            _flush()
            continue
        if line.startswith(":"):
            continue
        if line.startswith("data:"):
            data_lines.append(line[5:].lstrip(" "))
    _flush()
    return msgs


class NativeMcpClient:
    """JSON-RPC 2.0 Native MCP Client supporting `stdio` and `streamable_http` / `sse`."""

    def __init__(self, server_cfg: dict[str, Any]) -> None:
        self._cfg = copy.deepcopy(server_cfg) if isinstance(server_cfg, dict) else {}
        self.server_id: str = str(self._cfg.get("id") or "mcp")
        self.transport: str = normalize_mcp_transport(self._cfg.get("transport") or "stdio")
        self.timeout_sec: float = max(2.0, min(120.0, float(self._cfg.get("timeout_sec") or DEFAULT_MCP_TIMEOUT_SEC)))

        self._lock = threading.Lock()
        self._close_lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._next_id = 1
        self._pending: dict[int, tuple[threading.Event, dict[str, Any]]] = {}
        self._proc: subprocess.Popen | None = None
        self._proc_guard: ProcessTreeGuard | None = None
        self._closed = False
        self._initialized = False
        self._session_id: str = ""
        self._server_info: dict[str, Any] = {}
        self._server_capabilities: dict[str, Any] = {}
        self._stderr_tail: collections.deque[str] = collections.deque(maxlen=30)

    def __enter__(self) -> "NativeMcpClient":
        self.initialize()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    @property
    def is_alive(self) -> bool:
        if self._closed:
            return False
        if self.transport == "stdio":
            return self._proc is not None and self._proc.poll() is None
        return True

    @property
    def server_info(self) -> dict[str, Any]:
        return dict(self._server_info)

    def _build_http_headers(self) -> dict[str, str]:
        hdrs: dict[str, str] = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "User-Agent": f"HeyDani-MCP/{CORE_VERSION}",
        }
        raw_hdrs = self._cfg.get("headers")
        if isinstance(raw_hdrs, dict):
            for k, v in raw_hdrs.items():
                ks = str(k or "").strip()
                if ks:
                    hdrs[ks] = str(v or "")
        bearer = str(self._cfg.get("bearer_token") or "").strip()
        if bearer and not any(k.lower() == "authorization" for k in hdrs):
            hdrs["Authorization"] = bearer if bearer.lower().startswith("bearer ") else f"Bearer {bearer}"
        api_key = str(self._cfg.get("api_key") or "").strip()
        if api_key and not any(k.lower() in ("x-api-key", "authorization") for k in hdrs):
            hdrs["X-API-Key"] = api_key
        if self._session_id:
            hdrs["Mcp-Session-Id"] = self._session_id
        return hdrs

    def _start_stdio(self) -> None:
        if self._proc is not None and self._proc.poll() is None:
            return
        with self._close_lock:
            old_proc = self._proc
            old_guard = self._proc_guard
            self._proc = None
            self._proc_guard = None
        if old_proc is not None or old_guard is not None:
            try:
                terminate_process_tree(old_proc, guard=old_guard)
            except Exception:
                pass
            close_proc_pipes(old_proc)
        cmd_raw = str(self._cfg.get("command") or "").strip()
        if not cmd_raw:
            raise McpClientError("MCP stdio server missing command.", code="MISSING_MCP_COMMAND")
        args = [str(a) for a in (self._cfg.get("args") or [])]
        cwd = str(self._cfg.get("cwd") or "").strip()
        eff_cwd = cwd if (cwd and os.path.isdir(cwd)) else os.getcwd()
        env = os.environ.copy()
        raw_env = self._cfg.get("env")
        if isinstance(raw_env, dict):
            for k, v in raw_env.items():
                ks = str(k or "").strip()
                if ks:
                    env[ks] = str(v)
        env.setdefault("PYTHONIOENCODING", "utf-8")
        argv = [cmd_raw, *args]
        popen_kwargs: dict[str, Any] = _win_creation_kwargs() if os.name == "nt" else {"start_new_session": True}
        try:
            proc = subprocess.Popen(
                argv,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                cwd=eff_cwd,
                env=env,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                **popen_kwargs,
            )
            guard = ProcessTreeGuard.attach(proc, kill_on_close=True, new_session=(os.name != "nt"))
            with self._close_lock:
                self._proc = proc
                self._proc_guard = guard
        except Exception as exc:
            raise McpClientError(f"Failed to start MCP stdio process: {exc}", code="MCP_SPAWN_ERROR") from exc
        threading.Thread(target=self._read_stdio_stdout, daemon=True, name=f"mcp-out-{self.server_id[:12]}").start()
        threading.Thread(target=self._read_stdio_stderr, daemon=True, name=f"mcp-err-{self.server_id[:12]}").start()

    def _read_stdio_stdout(self) -> None:
        proc = self._proc
        if proc is None or proc.stdout is None:
            return
        try:
            for raw_line in proc.stdout:
                line = str(raw_line or "").strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except Exception:
                    continue
                if not isinstance(msg, dict):
                    continue
                if "id" in msg and ("result" in msg or "error" in msg):
                    try:
                        mid = int(msg["id"])
                    except Exception:
                        continue
                    with self._lock:
                        pair = self._pending.pop(mid, None)
                    if pair is not None:
                        evt, box = pair
                        box["msg"] = msg
                        evt.set()
        except Exception:
            pass
        finally:
            self._fail_all_pending("MCP stdio process terminated unexpectedly.")

    def _read_stdio_stderr(self) -> None:
        proc = self._proc
        if proc is None or proc.stderr is None:
            return
        try:
            for raw_line in proc.stderr:
                s = str(raw_line or "").strip()
                if s:
                    self._stderr_tail.append(s[:240])
        except Exception:
            pass

    def _fail_all_pending(self, reason: str) -> None:
        with self._lock:
            items = list(self._pending.values())
            self._pending.clear()
        for evt, box in items:
            if "msg" not in box:
                box["error"] = reason
            evt.set()

    def _send_stdio_raw(self, payload: dict[str, Any]) -> None:
        proc = self._proc
        if proc is None or proc.stdin is None or proc.poll() is not None:
            raise McpClientError("MCP stdio process is not running.", code="MCP_CLOSED")
        line = json.dumps(payload, ensure_ascii=False) + "\n"
        with self._write_lock:
            proc.stdin.write(line)
            proc.stdin.flush()

    def _request_stdio(self, method: str, params: dict[str, Any] | None, timeout: float) -> Any:
        self._start_stdio()
        evt = threading.Event()
        box: dict[str, Any] = {}
        with self._lock:
            rid = self._next_id
            self._next_id += 1
            self._pending[rid] = (evt, box)
        req_obj: dict[str, Any] = {"jsonrpc": "2.0", "id": rid, "method": method}
        if params is not None:
            req_obj["params"] = params
        try:
            self._send_stdio_raw(req_obj)
            if not evt.wait(timeout=max(1.0, float(timeout))):
                with self._lock:
                    self._pending.pop(rid, None)
                raise McpClientError(f"MCP stdio request '{method}' timed out after {timeout:.1f}s.", code="MCP_TIMEOUT")
        except McpClientError:
            raise
        except Exception as exc:
            with self._lock:
                self._pending.pop(rid, None)
            raise McpClientError(f"MCP stdio request '{method}' failed: {exc}", code="MCP_IO_ERROR") from exc
        if "error" in box:
            tail = " | ".join(list(self._stderr_tail)[-3:])
            raise McpClientError(
                f"{box['error']}" + (f" ({tail})" if tail else ""),
                code="MCP_CLOSED",
            )
        msg = box.get("msg") or {}
        if "error" in msg and isinstance(msg["error"], dict):
            err_msg = str(msg["error"].get("message") or msg["error"])
            raise McpClientError(f"MCP error ({method}): {err_msg}", code="MCP_RPC_ERROR")
        return msg.get("result")

    def _notify_stdio(self, method: str, params: dict[str, Any] | None = None) -> None:
        if not self.is_alive:
            return
        note: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            note["params"] = params
        try:
            self._send_stdio_raw(note)
        except Exception:
            pass

    def _request_http(self, method: str, params: dict[str, Any] | None, timeout: float, *, is_notification: bool = False) -> Any:
        raw_url = str(self._cfg.get("url") or "").strip()
        url = validate_endpoint_url(raw_url, allow_empty=False)
        with self._lock:
            rid = self._next_id
            self._next_id += 1
        req_obj: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if not is_notification:
            req_obj["id"] = rid
        if params is not None:
            req_obj["params"] = params
        body_bytes = json.dumps(req_obj, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(url, data=body_bytes, headers=self._build_http_headers(), method="POST")
        try:
            with safe_urlopen(req, timeout=max(1.0, float(timeout))) as resp:
                status = int(getattr(resp, "status", 200) or 200)
                resp_hdrs = getattr(resp, "headers", None)
                ctype = ""
                if resp_hdrs is not None:
                    sid = resp_hdrs.get("Mcp-Session-Id") or resp_hdrs.get("mcp-session-id")
                    if sid:
                        self._session_id = str(sid).strip()
                    ctype = str(resp_hdrs.get("Content-Type") or "").lower()
                raw_body = resp.read().decode("utf-8", errors="replace")
        except FallbackValidationError:
            raise
        except urllib.error.HTTPError as he:
            err_body = ""
            try:
                err_body = he.read().decode("utf-8", errors="replace")[:300]
            except Exception:
                pass
            if is_notification and he.code in (202, 204):
                return None
            raise McpClientError(
                f"MCP HTTP {he.code} on {method}: {err_body or he.reason}",
                code="MCP_HTTP_ERROR",
                status_code=int(he.code),
            ) from he
        except Exception as exc:
            if is_notification:
                return None
            raise McpClientError(f"MCP HTTP transport error on {method}: {exc}", code="MCP_NETWORK_ERROR") from exc

        if is_notification or status in (202, 204) or not raw_body.strip():
            return None

        parsed_msg: dict[str, Any] | None = None
        if "text/event-stream" in ctype or raw_body.lstrip().startswith(("event:", "data:")):
            sse_msgs = _parse_sse_jsonrpc_messages(raw_body)
            for m in sse_msgs:
                if m.get("id") == rid:
                    parsed_msg = m
                    break
            if parsed_msg is None and sse_msgs:
                parsed_msg = sse_msgs[-1]
        else:
            try:
                obj = json.loads(raw_body)
                if isinstance(obj, dict):
                    parsed_msg = obj
                elif isinstance(obj, list):
                    for item in obj:
                        if isinstance(item, dict) and item.get("id") == rid:
                            parsed_msg = item
                            break
                    if parsed_msg is None and obj and isinstance(obj[-1], dict):
                        parsed_msg = obj[-1]
            except Exception as exc:
                raise McpClientError(f"Invalid JSON from MCP server on {method}: {exc}", code="MCP_INVALID_JSON") from exc

        if not isinstance(parsed_msg, dict):
            raise McpClientError(f"Empty JSON-RPC response from MCP server on {method}.", code="MCP_EMPTY_RESPONSE")
        if "error" in parsed_msg and isinstance(parsed_msg["error"], dict):
            err_msg = str(parsed_msg["error"].get("message") or parsed_msg["error"])
            raise McpClientError(f"MCP error ({method}): {err_msg}", code="MCP_RPC_ERROR")
        return parsed_msg.get("result")

    def request(self, method: str, params: dict[str, Any] | None = None, timeout: float | None = None) -> Any:
        eff_timeout = float(timeout if timeout is not None else self.timeout_sec)
        if self.transport == "stdio":
            return self._request_stdio(method, params, eff_timeout)
        return self._request_http(method, params, eff_timeout, is_notification=False)

    def initialize(self, timeout: float | None = None) -> dict[str, Any]:
        if self._initialized and self.is_alive:
            return {"serverInfo": dict(self._server_info), "capabilities": dict(self._server_capabilities)}
        res = self.request(
            "initialize",
            {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "heydani", "version": CORE_VERSION},
            },
            timeout=timeout,
        )
        res_dict = res if isinstance(res, dict) else {}
        self._server_info = dict(res_dict.get("serverInfo") or {})
        self._server_capabilities = dict(res_dict.get("capabilities") or {})
        self._initialized = True
        try:
            if self.transport == "stdio":
                self._notify_stdio("notifications/initialized", {})
            else:
                self._request_http("notifications/initialized", {}, min(5.0, float(timeout or self.timeout_sec)), is_notification=True)
        except Exception:
            pass
        return res_dict

    def list_tools(self, timeout: float | None = None) -> list[dict[str, Any]]:
        if not self._initialized:
            self.initialize(timeout=timeout)
        all_tools: list[dict[str, Any]] = []
        cursor: str | None = None
        for _ in range(10):
            params: dict[str, Any] = {"cursor": cursor} if cursor else {}
            res = self.request("tools/list", params, timeout=timeout)
            if not isinstance(res, dict):
                break
            batch = res.get("tools")
            if isinstance(batch, list):
                for t in batch:
                    if isinstance(t, dict) and str(t.get("name") or "").strip():
                        all_tools.append(
                            {
                                "name": str(t["name"]).strip(),
                                "description": str(t.get("description") or "").strip()[:512],
                                "inputSchema": (
                                    t["inputSchema"]
                                    if isinstance(t.get("inputSchema"), dict)
                                    else {"type": "object", "properties": {}}
                                ),
                            }
                        )
            next_c = res.get("nextCursor")
            if not next_c:
                break
            cursor = str(next_c)
        return all_tools

    def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        if not self._initialized:
            self.initialize(timeout=timeout)
        tname = str(name or "").strip()
        if not tname:
            return {"ok": False, "error": "Tool name is required."}
        res = self.request(
            "tools/call",
            {"name": tname, "arguments": dict(arguments or {})},
            timeout=timeout if timeout is not None else max(self.timeout_sec, 30.0),
        )
        res_dict = res if isinstance(res, dict) else {"content": [{"type": "text", "text": str(res)}]}
        is_err = bool(res_dict.get("isError", False))
        content_items = res_dict.get("content") if isinstance(res_dict.get("content"), list) else []
        text_parts: list[str] = []
        for item in content_items:
            if isinstance(item, dict):
                if item.get("type") == "text" and item.get("text") is not None:
                    text_parts.append(str(item["text"]))
                elif item.get("text") is not None:
                    text_parts.append(str(item["text"]))
                elif item.get("data") is not None:
                    text_parts.append(f"[{item.get('type', 'blob')}: {len(str(item['data']))} chars]")
            elif item is not None:
                text_parts.append(str(item))
        joined = "\n".join(text_parts).strip()
        return {
            "ok": not is_err,
            "isError": is_err,
            "text": joined[:16000],
            "content": content_items,
            **({"structuredContent": res_dict["structuredContent"]} if "structuredContent" in res_dict else {}),
        }

    def close(self) -> None:
        self._closed = True
        self._initialized = False
        with self._close_lock:
            proc = self._proc
            self._proc = None
            guard = self._proc_guard
            self._proc_guard = None
        if proc is not None or guard is not None:
            # MUST kill full process tree (parent + children + grandchildren) BEFORE closing stdin
            # so fast-exiting stdio MCP servers cannot exit on EOF and orphan grandchild subprocesses.
            try:
                _kill_proc_tree_safe(proc, guard=guard)
            except Exception:
                pass
            close_proc_pipes(proc)
        self._fail_all_pending("MCP client closed.")


class NativeMcpToolSession:
    """Scoped runtime bridge exposing a node's MCP servers' tools to Native API / Local LLM loops."""

    def __init__(self, server_configs: list[dict[str, Any]]) -> None:
        self._configs = [copy.deepcopy(c) for c in (server_configs or []) if isinstance(c, dict) and c.get("enabled", True)]
        self._clients: dict[str, NativeMcpClient] = {}
        self._tool_route: dict[str, tuple[str, str]] = {}
        self._tool_specs: list[dict[str, Any]] = []
        self._errors: list[dict[str, str]] = []

    def connect(self, timeout: float = 12.0) -> list[dict[str, Any]]:
        self._tool_specs.clear()
        self._tool_route.clear()
        self._errors.clear()
        for cfg in self._configs:
            sid = str(cfg.get("id") or "mcp")
            safe_sid = _MCP_SAFE_ID_RE.sub("_", sid).strip("_")[:24] or "mcp"
            client = NativeMcpClient(cfg)
            try:
                client.initialize(timeout=timeout)
                tools = client.list_tools(timeout=timeout)
                self._clients[sid] = client
                for t in tools:
                    raw_name = str(t.get("name") or "").strip()
                    if not raw_name:
                        continue
                    safe_tname = _MCP_SAFE_ID_RE.sub("_", raw_name).strip("_")[:48] or "tool"
                    alias = f"mcp__{safe_sid}__{safe_tname}"
                    if alias in self._tool_route:
                        alias = f"{alias}_{len(self._tool_route)}"
                    self._tool_route[alias] = (sid, raw_name)
                    schema = t.get("inputSchema") if isinstance(t.get("inputSchema"), dict) else {"type": "object", "properties": {}}
                    if "type" not in schema:
                        schema = {"type": "object", "properties": dict(schema.get("properties") or {})}
                    self._tool_specs.append(
                        {
                            "name": alias,
                            "description": f"[MCP:{cfg.get('name') or sid}] {t.get('description') or raw_name}"[:512],
                            "parameters": schema,
                        }
                    )
            except Exception as exc:
                try:
                    client.close()
                except Exception:
                    pass
                self._errors.append({"server_id": sid, "error": sanitize_text_zero_pii(str(exc), max_len=200)})
        return list(self._tool_specs)

    @property
    def tool_specs(self) -> list[dict[str, Any]]:
        return list(self._tool_specs)

    @property
    def errors(self) -> list[dict[str, str]]:
        return list(self._errors)

    def has_tool(self, tool_name: str) -> bool:
        return str(tool_name or "") in self._tool_route

    def execute_tool(self, tool_name: str, args: dict[str, Any]) -> dict[str, Any]:
        route = self._tool_route.get(str(tool_name or ""))
        if route is None:
            return {"ok": False, "error": f"Unknown MCP tool: {tool_name}"}
        sid, raw_name = route
        client = self._clients.get(sid)
        if client is None:
            return {"ok": False, "error": f"MCP server '{sid}' is not connected."}
        try:
            return client.call_tool(raw_name, args if isinstance(args, dict) else {})
        except Exception as exc:
            return {"ok": False, "error": sanitize_text_zero_pii(str(exc), max_len=240)}

    def close(self) -> None:
        for client in list(self._clients.values()):
            try:
                client.close()
            except Exception:
                pass
        self._clients.clear()


class McpServerStore:
    """Thread-safe atomic persistent store for Native MCP server configurations."""

    def __init__(self, runtime_dir: str) -> None:
        self._runtime_dir = os.path.abspath(runtime_dir)
        os.makedirs(self._runtime_dir, exist_ok=True)
        self._path = os.path.join(self._runtime_dir, "acp_mcp_servers.json")
        self._lock = threading.RLock()
        self._servers: dict[str, dict[str, Any]] = {}
        self._load_locked()

    @property
    def store_path(self) -> str:
        return self._path

    def _load_locked(self) -> None:
        if not os.path.isfile(self._path):
            self._servers = {}
            return
        try:
            with open(self._path, "r", encoding="utf-8") as f:
                data = json.load(f)
            raw_list = data.get("servers") if isinstance(data, dict) else (data if isinstance(data, list) else [])
            loaded: dict[str, dict[str, Any]] = {}
            for item in (raw_list or []):
                if not isinstance(item, dict):
                    continue
                try:
                    clean = validate_mcp_server_config(item)
                    loaded[clean["id"]] = clean
                except Exception:
                    continue
            self._servers = loaded
        except Exception:
            self._servers = {}

    def _save_locked(self) -> None:
        payload = {
            "version": 1,
            "updated_ts": round(time.time(), 3),
            "servers": list(self._servers.values()),
        }
        atomic_write_json(self._path, payload)

    def list_servers(self, *, mask_secrets: bool = True) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._servers.values())
        if mask_secrets:
            return [mask_mcp_server_config(it) for it in items]
        return [copy.deepcopy(it) for it in items]

    def get_server(self, server_id: str, *, mask_secrets: bool = False) -> dict[str, Any] | None:
        sid = str(server_id or "").strip()
        with self._lock:
            item = self._servers.get(sid)
            if item is None:
                return None
            return mask_mcp_server_config(item) if mask_secrets else copy.deepcopy(item)

    def save_server(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            raw_id = str((payload or {}).get("id") or "").strip()
            existing = self._servers.get(raw_id) if raw_id else None
            clean = validate_mcp_server_config(payload, existing=existing)
            self._servers[clean["id"]] = clean
            self._save_locked()
            return {"ok": True, "server": mask_mcp_server_config(clean), "servers": self.list_servers(mask_secrets=True)}

    def delete_server(self, server_id: str) -> dict[str, Any]:
        sid = str(server_id or "").strip()
        with self._lock:
            existed = self._servers.pop(sid, None) is not None
            if existed:
                self._save_locked()
            return {
                "ok": existed,
                "deleted": existed,
                "server_id": sid,
                "servers": self.list_servers(mask_secrets=True),
                **({} if existed else {"error": f"MCP server not found: {sid}"}),
            }

    def test_server(self, server_id_or_payload: str | dict[str, Any], *, timeout: float = 12.0) -> dict[str, Any]:
        t0 = time.monotonic()
        if isinstance(server_id_or_payload, str):
            cfg = self.get_server(server_id_or_payload, mask_secrets=False)
            if cfg is None:
                return {"ok": False, "tools_count": 0, "error": f"MCP server not found: {server_id_or_payload}"}
        elif isinstance(server_id_or_payload, dict):
            raw_id = str(server_id_or_payload.get("id") or "").strip()
            existing = self.get_server(raw_id, mask_secrets=False) if raw_id else None
            try:
                cfg = validate_mcp_server_config(server_id_or_payload, existing=existing)
            except Exception as exc:
                return {"ok": False, "tools_count": 0, "error": sanitize_text_zero_pii(str(exc), max_len=240)}
        else:
            return {"ok": False, "tools_count": 0, "error": "Invalid MCP server reference."}

        client = NativeMcpClient(cfg)
        try:
            init_res = client.initialize(timeout=timeout)
            tools = client.list_tools(timeout=timeout)
            return {
                "ok": True,
                "server_id": cfg["id"],
                "transport": cfg["transport"],
                "tools_count": len(tools),
                "tools": [{"name": t["name"], "description": t.get("description", "")} for t in tools[:100]],
                "server_info": dict((init_res or {}).get("serverInfo") or client.server_info),
                "latency_ms": round((time.monotonic() - t0) * 1000.0, 1),
            }
        except Exception as exc:
            return {
                "ok": False,
                "server_id": cfg.get("id", ""),
                "transport": cfg.get("transport", ""),
                "tools_count": 0,
                "latency_ms": round((time.monotonic() - t0) * 1000.0, 1),
                "error": sanitize_text_zero_pii(str(exc), max_len=260),
            }
        finally:
            client.close()

    def resolve_configs_for_ids(self, server_ids: list[str] | None) -> list[dict[str, Any]]:
        if not server_ids:
            return []
        out: list[dict[str, Any]] = []
        seen: set[str] = set()
        with self._lock:
            for raw in server_ids:
                sid = str(raw or "").strip()
                if not sid or sid in seen:
                    continue
                cfg = self._servers.get(sid)
                if cfg is not None and bool(cfg.get("enabled", True)):
                    seen.add(sid)
                    out.append(copy.deepcopy(cfg))
        return out

    def build_acp_session_mcp_servers(self, server_ids: list[str] | None) -> list[dict[str, Any]]:
        """Convert scoped MCP server IDs into standard ACP `session/new` `mcpServers` descriptors."""
        cfgs = self.resolve_configs_for_ids(server_ids)
        acp_list: list[dict[str, Any]] = []
        for cfg in cfgs:
            tr = str(cfg.get("transport") or "stdio")
            if tr == "stdio":
                env_list = [{"name": str(k), "value": str(v)} for k, v in (cfg.get("env") or {}).items()]
                acp_list.append(
                    {
                        "name": str(cfg.get("name") or cfg["id"]),
                        "command": str(cfg.get("command") or ""),
                        "args": list(cfg.get("args") or []),
                        "env": env_list,
                    }
                )
            else:
                hdrs_map = dict(cfg.get("headers") or {})
                bearer = str(cfg.get("bearer_token") or "").strip()
                if bearer and not any(k.lower() == "authorization" for k in hdrs_map):
                    hdrs_map["Authorization"] = bearer if bearer.lower().startswith("bearer ") else f"Bearer {bearer}"
                api_key = str(cfg.get("api_key") or "").strip()
                if api_key and not any(k.lower() in ("x-api-key", "authorization") for k in hdrs_map):
                    hdrs_map["X-API-Key"] = api_key
                hdr_list = [{"name": str(k), "value": str(v)} for k, v in hdrs_map.items()]
                acp_list.append(
                    {
                        "type": "sse" if tr == "sse" else "http",
                        "name": str(cfg.get("name") or cfg["id"]),
                        "url": str(cfg.get("url") or ""),
                        "headers": hdr_list,
                    }
                )
        return acp_list

    def open_native_tool_session(self, server_ids: list[str] | None, *, timeout: float = 12.0) -> NativeMcpToolSession:
        cfgs = self.resolve_configs_for_ids(server_ids)
        sess = NativeMcpToolSession(cfgs)
        if cfgs:
            sess.connect(timeout=timeout)
        return sess


__all__ = [
    "DEFAULT_MCP_TIMEOUT_SEC",
    "MCP_PROTOCOL_VERSION",
    "McpClientError",
    "McpServerStore",
    "NativeMcpClient",
    "NativeMcpToolSession",
    "VALID_MCP_TRANSPORTS",
    "mask_mcp_server_config",
    "normalize_mcp_transport",
    "validate_mcp_server_config",
]
