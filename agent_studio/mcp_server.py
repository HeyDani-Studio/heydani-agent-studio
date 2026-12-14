"""Standard MCP Server (JSON-RPC 2.0) for Hey Dani Agent Studio.

Enables Claude Code, Claude Desktop, Cursor, Codex, Antigravity, and any MCP client
to inspect, build, group, wire, run, and approve workflows directly on Agent Studio.

Supports two transports with one shared dispatcher:
1. Streamable HTTP (`POST /mcp`) mounted inside `agent_studio.server` (zero subprocess).
2. `stdio` (`python -m agent_studio mcp`) — automatically bridges to a running live
   Agent Studio HTTP server (so edits appear live on the Web UI canvas!) and smoothly
   falls back to an embedded local `AcpOrchestrator` on `--data-dir` when headless.
"""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from heydani_core import CORE_VERSION, AcpOrchestrator, CoreHookRegistry, CoreHooks

MCP_PROTOCOL_VERSION = "2024-11-05"
SERVER_INFO = {
    "name": "heydani-agent-studio",
    "version": CORE_VERSION,
}


STUDIO_MCP_TOOLS: list[dict[str, Any]] = [
    {
        "name": "studio_status",
        "description": (
            "Get live Agent Studio status: active workflow summary, node statuses, "
            "token usage, active run count, and pending human approval gates."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "workflow_id": {"type": "string", "description": "Optional workflow ID (defaults to active workflow)."},
            },
        },
    },
    {
        "name": "studio_list_workflows",
        "description": "List all saved workflows with IDs, names, node counts, and active workflow ID.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "reload": {"type": "boolean", "description": "Reload workflows from disk first.", "default": False},
            },
        },
    },
    {
        "name": "studio_create_workflow",
        "description": "Create a new workflow canvas (blank or starter template) and select it.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {"type": "string", "description": "Workflow display name."},
                "blank": {"type": "boolean", "description": "True for blank canvas with only Trigger; False for starter template.", "default": True},
            },
            "required": ["name"],
        },
    },
    {
        "name": "studio_select_workflow",
        "description": "Switch the active workflow by workflow_id.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "workflow_id": {"type": "string", "description": "Target workflow ID."},
            },
            "required": ["workflow_id"],
        },
    },
    {
        "name": "studio_delete_workflow",
        "description": "Delete a saved workflow by workflow_id (at least 1 workflow must remain).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "workflow_id": {"type": "string", "description": "Workflow ID to delete."},
            },
            "required": ["workflow_id"],
        },
    },
    {
        "name": "studio_add_node",
        "description": (
            "Add a new node to a workflow. Node types: agent, lead, review, trigger, build, "
            "timer, gate, tool, output, image, api, custom. Use tool_id='script' + script_command "
            "for pure deterministic shell/Python nodes; use group_id=<lead_id> to group inside a Branch Lead."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "type": {
                    "type": "string",
                    "enum": ["agent", "lead", "review", "trigger", "build", "timer", "gate", "tool", "output", "image", "api", "custom"],
                    "description": "Node type.",
                },
                "title": {"type": "string", "description": "Node display title."},
                "workflow_id": {"type": "string", "description": "Optional target workflow ID."},
                "tool_id": {"type": "string", "description": "Runner ID (e.g. 'claude_acp', 'agy_acp', 'script', 'api:anthropic')."},
                "model_id": {"type": "string", "description": "Model ID for the runner (ignored for 'script' and 'timer')."},
                "script_command": {"type": "string", "description": "Shell or Python command when tool_id='script' or type='build'."},
                "system_prompt": {"type": "string", "description": "System prompt, or timer spec ('delay=30m' / 'at=19:00') for type='timer'."},
                "group_id": {"type": "string", "description": "Optional parent Branch Lead node ID to group this node under."},
                "branch_tag": {"type": "string", "description": "Short uppercase tag (e.g. CORE, UI, QA)."},
                "cwd": {"type": "string", "description": "Working directory for this node."},
                "auto_restart": {"type": "boolean", "description": "For timer nodes: enable unless-stopped auto-restart."},
                "x": {"type": "number", "description": "Optional canvas X coordinate."},
                "y": {"type": "number", "description": "Optional canvas Y coordinate."},
            },
            "required": ["type"],
        },
    },
    {
        "name": "studio_update_node",
        "description": (
            "Update an existing node's title, runner, model, script_command, system_prompt, "
            "group_id (pass '' to move back to Root Canvas), timer settings, gate_mode, or coordinates."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "node_id": {"type": "string", "description": "Node ID to update."},
                "workflow_id": {"type": "string", "description": "Optional target workflow ID."},
                "title": {"type": "string"},
                "tool_id": {"type": "string"},
                "model_id": {"type": "string"},
                "script_command": {"type": "string"},
                "script_timeout_sec": {"type": "integer"},
                "system_prompt": {"type": "string"},
                "group_id": {"type": "string", "description": "Parent Branch Lead ID, or empty string '' for Root Canvas."},
                "branch_tag": {"type": "string"},
                "cwd": {"type": "string"},
                "enabled": {"type": "boolean"},
                "auto_restart": {"type": "boolean"},
                "gate_mode": {"type": "string", "enum": ["inherit", "auto", "human"]},
                "x": {"type": "number"},
                "y": {"type": "number"},
            },
            "required": ["node_id"],
        },
    },
    {
        "name": "studio_delete_node",
        "description": "Delete a node and its connected edges from the active workflow.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "node_id": {"type": "string", "description": "Node ID to delete."},
            },
            "required": ["node_id"],
        },
    },
    {
        "name": "studio_connect_edge",
        "description": (
            "Connect an edge between two nodes. Use from_port='approved' or 'reject' on review nodes; "
            "otherwise use default 'out' -> 'in'."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "from_node": {"type": "string", "description": "Source node ID."},
                "to_node": {"type": "string", "description": "Destination node ID."},
                "from_port": {"type": "string", "default": "out", "description": "Source port ('out', 'approved', 'reject')."},
                "to_port": {"type": "string", "default": "in", "description": "Destination port ('in')."},
            },
            "required": ["from_node", "to_node"],
        },
    },
    {
        "name": "studio_disconnect_edge",
        "description": "Disconnect an edge by edge_id or by (from_node, to_node).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "edge_id": {"type": "string", "description": "Edge ID to remove."},
                "from_node": {"type": "string"},
                "from_port": {"type": "string"},
                "to_node": {"type": "string"},
            },
        },
    },
    {
        "name": "studio_save_workflow",
        "description": "Save or replace a full workflow DAG JSON object atomically (nodes + edges + settings).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "workflow": {"type": "object", "description": "Full workflow JSON object containing id/name/nodes/edges."},
                "select": {"type": "boolean", "default": True, "description": "Switch active workflow to this one."},
            },
            "required": ["workflow"],
        },
    },
    {
        "name": "studio_run",
        "description": (
            "Start executing a workflow (or a specific node/branch) with a task prompt. "
            "Returns run_id immediately while execution proceeds asynchronously."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "task": {"type": "string", "description": "Task prompt to dispatch into the workflow."},
                "workflow_id": {"type": "string", "description": "Optional workflow ID (defaults to active)."},
                "node_id": {"type": "string", "description": "Optional specific node ID to start from."},
                "force_dispatch": {"type": "boolean", "default": True},
                "cwd": {"type": "string", "description": "Optional working directory override."},
                "max_loops": {"type": "integer", "description": "Optional QA loop limit override (0 = unlimited)."},
                "background_timer": {"type": "boolean", "default": False},
            },
            "required": ["task"],
        },
    },
    {
        "name": "studio_stop",
        "description": "Stop an active workflow run immediately.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "workflow_id": {"type": "string", "description": "Optional workflow ID to stop."},
                "run_id": {"type": "string", "description": "Optional specific run_id to stop."},
            },
        },
    },
    {
        "name": "studio_inspect_node",
        "description": "Inspect a node's full details, recent messages, last output, rolling context, and token usage.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "node_id": {"type": "string", "description": "Node ID to inspect."},
                "workflow_id": {"type": "string", "description": "Optional workflow ID."},
            },
            "required": ["node_id"],
        },
    },
    {
        "name": "studio_message_node",
        "description": "Send a direct prompt/message to a specific node in a workflow.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "node_id": {"type": "string", "description": "Target node ID."},
                "text": {"type": "string", "description": "Message or instruction text."},
                "workflow_id": {"type": "string", "description": "Optional workflow ID."},
                "override_tool_id": {"type": "string"},
                "override_model_id": {"type": "string"},
            },
            "required": ["node_id", "text"],
        },
    },
    {
        "name": "studio_gate_decide",
        "description": "Approve or reject a paused Human Approval Gate.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "gate_id": {"type": "string", "description": "Pending gate ID from studio_status."},
                "approved": {"type": "boolean", "description": "True to approve and continue; False to reject."},
                "note": {"type": "string", "description": "Optional approval/rejection note."},
            },
            "required": ["gate_id", "approved"],
        },
    },
    {
        "name": "studio_notebook",
        "description": "Read or update shared Agent Studio markdown notebooks (master or per-branch).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["read", "save"], "default": "read"},
                "scope": {"type": "string", "enum": ["master", "branch"], "default": "master"},
                "branch": {"type": "string", "description": "Branch tag when scope='branch'."},
                "content": {"type": "string", "description": "Markdown content when action='save'."},
            },
        },
    },
    {
        "name": "studio_list_tools",
        "description": "List all auto-discovered runners & models (Claude Code, Antigravity, Codex, Gemini, Ollama, Script, APIs).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "force": {"type": "boolean", "default": False, "description": "Force fresh scan of installed CLIs."},
            },
        },
    },
]


def _jsonrpc_ok(req_id: Any, result: Any) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _jsonrpc_err(req_id: Any, code: int, message: str) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


def _tool_result(payload: Any, *, is_error: bool = False) -> dict[str, Any]:
    text = json.dumps(payload, ensure_ascii=False, indent=2, default=str) if not isinstance(payload, str) else payload
    out: dict[str, Any] = {"content": [{"type": "text", "text": text}]}
    if is_error:
        out["isError"] = True
    return out


class StudioMcpDispatcher:
    """Executes standard MCP JSON-RPC 2.0 requests against an `AcpOrchestrator` or live HTTP bridge."""

    def __init__(
        self,
        *,
        orchestrator: AcpOrchestrator | None = None,
        base_url: str = "",
        timeout_sec: float = 20.0,
    ) -> None:
        self._orch = orchestrator
        self._base_url = str(base_url or "").rstrip("/")
        self._timeout_sec = max(2.0, float(timeout_sec or 20.0))

    def _http_call(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        url = f"{self._base_url}{path}"
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        headers = {"Accept": "application/json"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method.upper())
        try:
            with urllib.request.urlopen(req, timeout=self._timeout_sec) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                return json.loads(raw) if raw.strip() else {"ok": True}
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(err_body)
                if isinstance(parsed, dict):
                    return parsed
            except Exception:
                pass
            return {"ok": False, "error": f"HTTP {exc.code}: {err_body or exc.reason}"}
        except Exception as exc:
            return {"ok": False, "error": f"Cannot reach Agent Studio at {self._base_url}: {exc}"}

    def _use_http(self) -> bool:
        return bool(self._base_url) and self._orch is None

    def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        args = arguments if isinstance(arguments, dict) else {}

        if self._use_http():
            return self._call_tool_http(name, args)
        if self._orch is None:
            return _tool_result({"ok": False, "error": "No orchestrator or base_url configured."}, is_error=True)
        return self._call_tool_local(name, args)

    def _call_tool_http(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        q = urllib.parse.urlencode
        if name == "studio_status":
            wid = str(args.get("workflow_id") or "")
            res = self._http_call("GET", f"/api/acp/status?{q({'workflow_id': wid})}" if wid else "/api/acp/status")
        elif name == "studio_list_workflows":
            rl = "true" if args.get("reload") else "false"
            res = self._http_call("GET", f"/api/acp/workflows?reload={rl}")
        elif name == "studio_create_workflow":
            res = self._http_call("POST", "/api/acp/workflows/create", {"name": str(args.get("name") or ""), "blank": bool(args.get("blank", True))})
        elif name == "studio_select_workflow":
            res = self._http_call("POST", "/api/acp/workflows/select", {"workflow_id": str(args.get("workflow_id") or "")})
        elif name == "studio_delete_workflow":
            res = self._http_call("POST", "/api/acp/workflows/delete", {"workflow_id": str(args.get("workflow_id") or "")})
        elif name == "studio_add_node":
            res = self._http_call("POST", "/api/acp/node/add", args)
        elif name == "studio_update_node":
            res = self._http_call("POST", "/api/acp/node/update", args)
        elif name == "studio_delete_node":
            res = self._http_call("POST", "/api/acp/node/delete", {"node_id": str(args.get("node_id") or "")})
        elif name == "studio_connect_edge":
            res = self._http_call("POST", "/api/acp/edge/connect", args)
        elif name == "studio_disconnect_edge":
            res = self._http_call("POST", "/api/acp/edge/disconnect", args)
        elif name == "studio_save_workflow":
            res = self._http_call("POST", "/api/acp/workflows/save", {"workflow": args.get("workflow"), "select": bool(args.get("select", True))})
        elif name == "studio_run":
            payload = dict(args)
            payload.setdefault("force_dispatch", True)
            res = self._http_call("POST", "/api/acp/run", payload)
        elif name == "studio_stop":
            res = self._http_call("POST", "/api/acp/stop", args)
        elif name == "studio_inspect_node":
            nid = urllib.parse.quote(str(args.get("node_id") or ""), safe="")
            wid = str(args.get("workflow_id") or "")
            res = self._http_call("GET", f"/api/acp/node/{nid}?{q({'workflow_id': wid})}" if wid else f"/api/acp/node/{nid}")
        elif name == "studio_message_node":
            res = self._http_call("POST", "/api/acp/node/message", args)
        elif name == "studio_gate_decide":
            res = self._http_call("POST", "/api/acp/gate/resolve", args)
        elif name == "studio_notebook":
            act = str(args.get("action") or "read").lower()
            scope = str(args.get("branch") or args.get("scope") or "master")
            if act in ("save", "append"):
                res = self._http_call(
                    "POST",
                    "/api/acp/notebooks",
                    {"action": act, "scope": scope, "content": str(args.get("content") or ""), "auto_compact": True},
                )
            else:
                res = self._http_call(
                    "POST",
                    "/api/acp/notebooks",
                    {"action": "read" if act == "read" else "list", "scope": scope, "content": "", "auto_compact": True},
                )
        elif name == "studio_list_tools":
            f = "true" if args.get("force") else "false"
            res = self._http_call("GET", f"/api/acp/tools?force={f}")
        else:
            return _tool_result({"ok": False, "error": f"Unknown tool: {name}"}, is_error=True)

        # Strip massive full-graph state blobs from mutation responses so LLM context stays lean
        if isinstance(res, dict) and "state" in res and name not in ("studio_status",):
            compact = {k: v for k, v in res.items() if k != "state"}
            return _tool_result(compact, is_error=not bool(res.get("ok", True)))
        return _tool_result(res, is_error=isinstance(res, dict) and not bool(res.get("ok", True)))

    def _call_tool_local(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        orch = self._orch
        assert orch is not None
        try:
            if name == "studio_status":
                res: Any = orch.get_compact_status(str(args.get("workflow_id") or ""))
            elif name == "studio_list_workflows":
                res = orch.list_workflows(bool(args.get("reload", False)))
            elif name == "studio_create_workflow":
                res = orch.create_workflow(str(args.get("name") or ""), bool(args.get("blank", True)))
            elif name == "studio_select_workflow":
                res = orch.select_workflow(str(args.get("workflow_id") or ""))
            elif name == "studio_delete_workflow":
                res = orch.delete_workflow(str(args.get("workflow_id") or ""))
            elif name == "studio_add_node":
                res = orch.add_node(args)
            elif name == "studio_update_node":
                res = orch.update_node(args)
            elif name == "studio_delete_node":
                res = orch.delete_node(str(args.get("node_id") or ""))
            elif name == "studio_connect_edge":
                res = orch.connect_edge(
                    str(args.get("from_node") or ""),
                    str(args.get("from_port") or "out"),
                    str(args.get("to_node") or ""),
                    str(args.get("to_port") or "in"),
                )
            elif name == "studio_disconnect_edge":
                res = orch.disconnect_edge(
                    str(args.get("edge_id") or ""),
                    str(args.get("from_node") or ""),
                    str(args.get("from_port") or ""),
                    str(args.get("to_node") or ""),
                )
            elif name == "studio_save_workflow":
                wf_obj = args.get("workflow") if isinstance(args.get("workflow"), dict) else {}
                res = orch.save_workflow(wf_obj, bool(args.get("select", True)))
            elif name == "studio_run":
                res = orch.start_run(
                    str(args.get("task") or ""),
                    bool(args.get("force_dispatch", True)),
                    str(args.get("cwd") or ""),
                    args.get("max_loops"),
                    str(args.get("workflow_id") or ""),
                    str(args.get("node_id") or ""),
                    True,
                    bool(args.get("background_timer", False)),
                )
            elif name == "studio_stop":
                res = orch.stop_run(str(args.get("run_id") or ""), str(args.get("workflow_id") or ""))
            elif name == "studio_inspect_node":
                res = orch.get_node_detail(str(args.get("node_id") or ""), str(args.get("workflow_id") or ""))
            elif name == "studio_message_node":
                res = orch.send_node_message(
                    str(args.get("node_id") or ""),
                    str(args.get("text") or ""),
                    str(args.get("override_tool_id") or ""),
                    str(args.get("override_model_id") or ""),
                    str(args.get("workflow_id") or ""),
                )
            elif name == "studio_gate_decide":
                res = orch.resolve_gate(
                    str(args.get("gate_id") or ""),
                    bool(args.get("approved", False)),
                    str(args.get("note") or ""),
                )
            elif name == "studio_notebook":
                act = str(args.get("action") or "read").lower()
                scope = str(args.get("branch") or args.get("scope") or "master")
                res = orch.acp_notebook(act, scope, str(args.get("content") or ""), True)
            elif name == "studio_list_tools":
                tools = orch.discover_tools(bool(args.get("force", False)))
                res = {
                    "ok": True,
                    "tools": [
                        {
                            "id": t.get("id"),
                            "name": t.get("short_name") or t.get("name"),
                            "ready": bool(t.get("ready")),
                            "installed": bool(t.get("installed")),
                            "default_model_id": t.get("default_model_id") or "",
                            "model_count": len(t.get("models") or []),
                        }
                        for t in tools
                    ],
                }
            else:
                return _tool_result({"ok": False, "error": f"Unknown tool: {name}"}, is_error=True)
        except Exception as exc:
            return _tool_result({"ok": False, "error": str(exc)}, is_error=True)

        if isinstance(res, dict) and "state" in res and name not in ("studio_status",):
            compact = {k: v for k, v in res.items() if k != "state"}
            return _tool_result(compact, is_error=not bool(res.get("ok", True)))
        return _tool_result(res, is_error=isinstance(res, dict) and not bool(res.get("ok", True)))

    def handle_jsonrpc(self, msg: Any) -> dict[str, Any] | None:
        """Process one JSON-RPC 2.0 request/notification. Returns None for notifications."""
        if not isinstance(msg, dict):
            return _jsonrpc_err(None, -32600, "Invalid Request")
        req_id = msg.get("id")
        method = str(msg.get("method") or "")
        params = msg.get("params") if isinstance(msg.get("params"), dict) else {}

        # Notifications have no `id` and expect no JSON-RPC reply
        if method.startswith("notifications/"):
            return None

        if method == "initialize":
            client_proto = str(params.get("protocolVersion") or "").strip()
            proto = client_proto if client_proto in ("2024-11-05", "2025-03-26") else MCP_PROTOCOL_VERSION
            return _jsonrpc_ok(
                req_id,
                {
                    "protocolVersion": proto,
                    "capabilities": {
                        "tools": {"listChanged": False},
                    },
                    "serverInfo": SERVER_INFO,
                    "instructions": (
                        "Hey Dani Agent Studio MCP Server. Use studio_list_workflows / studio_status to inspect "
                        "graphs, studio_add_node / studio_update_node / studio_connect_edge / studio_save_workflow "
                        "to build DAGs, and studio_run / studio_inspect_node / studio_gate_decide to execute."
                    ),
                },
            )
        if method == "ping":
            return _jsonrpc_ok(req_id, {})
        if method == "tools/list":
            return _jsonrpc_ok(req_id, {"tools": STUDIO_MCP_TOOLS})
        if method == "tools/call":
            tname = str(params.get("name") or "").strip()
            targs = params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
            if not tname:
                return _jsonrpc_err(req_id, -32602, "Missing tool name")
            return _jsonrpc_ok(req_id, self.call_tool(tname, targs))
        if method in ("resources/list", "prompts/list"):
            key = "resources" if method.startswith("resources") else "prompts"
            return _jsonrpc_ok(req_id, {key: []})
        return _jsonrpc_err(req_id, -32601, f"Method not found: {method}")


def _probe_live_studio(base_url: str, timeout_sec: float = 1.2) -> bool:
    """Return True if a live Hey Dani Agent Studio HTTP server responds on `base_url`."""
    url = f"{str(base_url or '').rstrip('/')}/api/ping"
    try:
        with urllib.request.urlopen(url, timeout=timeout_sec) as resp:
            raw = json.loads(resp.read().decode("utf-8", errors="replace"))
            return isinstance(raw, dict) and raw.get("service") == "heydani-agent-studio"
    except Exception:
        return False


def build_mcp_client_snippets(*, base_url: str = "http://127.0.0.1:7860", python_exe: str = "") -> dict[str, Any]:
    """Generate ready-to-paste MCP client configs for Claude Code, Claude Desktop, Cursor, and HTTP."""
    py = python_exe or sys.executable or "python"
    clean_url = str(base_url or "http://127.0.0.1:7860").rstrip("/")
    mcp_http_url = f"{clean_url}/mcp"
    claude_desktop_cfg = {
        "mcpServers": {
            "heydani-agent-studio": {
                "command": py,
                "args": ["-m", "agent_studio", "mcp", "--url", clean_url],
            }
        }
    }
    return {
        "mcp_http_url": mcp_http_url,
        "tool_count": len(STUDIO_MCP_TOOLS),
        "claude_code_http_cmd": f"claude mcp add --transport http heydani-agent-studio {mcp_http_url}",
        "claude_code_stdio_cmd": f'claude mcp add heydani-agent-studio -- "{py}" -m agent_studio mcp --url {clean_url}',
        "claude_desktop_json": json.dumps(claude_desktop_cfg, indent=2),
        "cursor_mcp_json": json.dumps(
            {"mcpServers": {"heydani-agent-studio": {"url": mcp_http_url}}},
            indent=2,
        ),
    }


def run_stdio_mcp_server(
    *,
    base_url: str = "http://127.0.0.1:7860",
    data_dir: str | Path = "./runtime",
    lang: str = "en",
    force_embedded: bool = False,
) -> int:
    """Run MCP JSON-RPC 2.0 server over stdio (safe for Claude Desktop, Claude Code, Cursor, Codex)."""
    # Protect MCP stdio JSON-RPC framing: divert any incidental `print()` from core to stderr
    real_stdout = sys.stdout
    sys.stdout = sys.stderr
    orch: AcpOrchestrator | None = None
    live_ok = (not force_embedded) and bool(base_url) and _probe_live_studio(base_url)

    def _emit(obj: Any) -> None:
        real_stdout.write(json.dumps(obj, ensure_ascii=False) + "\n")
        real_stdout.flush()

    if live_ok:
        dispatcher = StudioMcpDispatcher(base_url=base_url)
        sys.stderr.write(f"[agent-studio-mcp] Bridging stdio MCP -> live server {base_url}\n")
        sys.stderr.flush()
    else:
        rt_path = Path(data_dir).resolve()
        rt_path.mkdir(parents=True, exist_ok=True)
        orch = AcpOrchestrator(
            runtime_dir=str(rt_path),
            get_cfg_fn=lambda: {"lang": lang},
            hooks=CoreHooks(registry=CoreHookRegistry(name="agent_studio_mcp")),
        )
        dispatcher = StudioMcpDispatcher(orchestrator=orch)
        sys.stderr.write(f"[agent-studio-mcp] Running embedded stdio MCP (data: {rt_path})\n")
        sys.stderr.flush()

    try:
        for raw_line in sys.stdin:
            line = raw_line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except Exception as exc:
                _emit(_jsonrpc_err(None, -32700, f"Parse error: {exc}"))
                continue

            if isinstance(msg, list):
                replies = [r for r in (dispatcher.handle_jsonrpc(item) for item in msg) if r is not None]
                if replies:
                    _emit(replies)
                continue

            reply = dispatcher.handle_jsonrpc(msg)
            if reply is not None:
                _emit(reply)
    finally:
        sys.stdout = real_stdout
        if orch is not None:
            orch.shutdown()
    return 0
