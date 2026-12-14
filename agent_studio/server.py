"""Standalone FastAPI Server for Hey Dani Agent Studio.

Runs locally (`127.0.0.1:7860` by default) over `heydani_core.AcpOrchestrator`
with zero closed-source dependencies and zero external telemetry.
"""

from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse

from heydani_core import (
    CORE_ENGINE_VERSION,
    CORE_VERSION,
    NODE_TYPE_CATALOG,
    AcpOrchestrator,
    CoreHookRegistry,
    CoreHooks,
)
from .mcp_server import STUDIO_MCP_TOOLS, StudioMcpDispatcher, build_mcp_client_snippets

STATIC_DIR = Path(__file__).resolve().parent / "static"
EXAMPLES_DIR = Path(__file__).resolve().parent.parent / "examples"


def _seed_example_workflows(orch: AcpOrchestrator, examples_dir: Path | None = None) -> int:
    """Import sample workflows from `examples/*.json` when the runtime store is fresh."""
    src_dir = examples_dir or EXAMPLES_DIR
    if not src_dir.is_dir():
        return 0
    existing = orch.list_workflows().get("workflows") or []
    existing_ids = {str(w.get("id") or "") for w in existing if isinstance(w, dict)}
    loaded = 0
    first_loaded_id = ""
    for jf in sorted(src_dir.glob("*.json")):
        try:
            raw = json.loads(jf.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(raw, dict) or not raw.get("nodes"):
            continue
        wid = str(raw.get("id") or "").strip()
        if wid and wid in existing_ids:
            continue
        res = orch.save_workflow(raw, select=False)
        if res.get("ok"):
            loaded += 1
            if not first_loaded_id:
                saved_wf = res.get("workflow") if isinstance(res.get("workflow"), dict) else {}
                first_loaded_id = str(saved_wf.get("id") or wid)
    if first_loaded_id and len(existing) <= 1:
        orch.select_workflow(first_loaded_id)
    return loaded


def create_app(
    *,
    runtime_dir: str | Path | None = None,
    lang: str = "en",
    load_examples: bool = True,
    hooks: CoreHooks | None = None,
) -> FastAPI:
    """Create and configure a standalone Hey Dani Agent Studio FastAPI application."""
    rt_path = Path(runtime_dir) if runtime_dir is not None else (Path.cwd() / "runtime")
    rt_path.mkdir(parents=True, exist_ok=True)

    eff_hooks = hooks if hooks is not None else CoreHooks(registry=CoreHookRegistry(name="agent_studio"))
    orch = AcpOrchestrator(
        runtime_dir=str(rt_path),
        get_cfg_fn=lambda: {"lang": lang},
        hooks=eff_hooks,
    )
    if load_examples:
        _seed_example_workflows(orch)

    @asynccontextmanager
    async def _lifespan(_app: FastAPI):
        try:
            yield
        finally:
            orch.shutdown()

    app = FastAPI(
        title="Hey Dani Agent Studio",
        version=CORE_VERSION,
        description="Local-first visual multi-agent DAG orchestrator (Apache-2.0 Open-Source Core).",
        lifespan=_lifespan,
    )
    app.state.orchestrator = orch
    app.state.runtime_dir = str(rt_path)
    mcp_dispatcher = StudioMcpDispatcher(orchestrator=orch)
    app.state.mcp_dispatcher = mcp_dispatcher

    async def _json_body(req: Request) -> dict[str, Any]:
        try:
            raw = await req.body()
            if not raw:
                return {}
            data = json.loads(raw.decode("utf-8"))
            return data if isinstance(data, dict) else {}
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"Invalid JSON body: {exc}")

    # ── Static Web UI & Health ─────────────────────────────────────────────

    @app.get("/", response_class=HTMLResponse)
    async def index_page():
        idx = STATIC_DIR / "index.html"
        if not idx.is_file():
            return HTMLResponse("<h1>Hey Dani Agent Studio</h1><p>Static UI not found.</p>", status_code=200)
        return FileResponse(str(idx), media_type="text/html; charset=utf-8")

    @app.get("/api/ping")
    async def api_ping():
        return {
            "ok": True,
            "service": "heydani-agent-studio",
            "version": CORE_VERSION,
            "engine_version": CORE_ENGINE_VERSION,
            "active_run_count": orch.get_active_run_count(),
            "node_types": len(NODE_TYPE_CATALOG),
        }

    # ── State, Status & Workflows ──────────────────────────────────────────

    @app.get("/api/acp/state")
    async def api_acp_state(
        since_seq: int = 0,
        wait: float = 0.0,
        workflow_id: str = "",
    ):
        wait_clamped = max(0.0, min(float(wait or 0.0), 25.0))
        if since_seq > 0 and wait_clamped > 0.0:
            return await asyncio.to_thread(orch.wait_for_seq, since_seq, wait_clamped, workflow_id)
        return await asyncio.to_thread(orch.snapshot, workflow_id)

    @app.get("/api/acp/status")
    async def api_acp_status(workflow_id: str = ""):
        return await asyncio.to_thread(orch.get_compact_status, workflow_id)

    @app.get("/api/acp/tools")
    async def api_acp_tools(force: bool = False):
        tools = await asyncio.to_thread(orch.discover_tools, force)
        return {"ok": True, "tools": tools}

    @app.post("/api/acp/tools/refresh")
    async def api_acp_tools_refresh():
        tools = await asyncio.to_thread(orch.discover_tools, True)
        local_scan = await asyncio.to_thread(orch.scan_local_models, None)
        snap = await asyncio.to_thread(orch.snapshot, "")
        return {
            "ok": True,
            "tools": snap.get("tools") or tools,
            "local_scan": local_scan,
            "state": snap,
        }

    @app.get("/api/acp/workflows")
    async def api_list_workflows(reload: bool = False):
        return await asyncio.to_thread(orch.list_workflows, reload)

    @app.post("/api/acp/workflows/create")
    async def api_create_workflow(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(
            orch.create_workflow,
            str(body.get("name") or ""),
            bool(body.get("blank", True)),
            str(body.get("client_id") or ""),
        )

    @app.post("/api/acp/workflows/select")
    async def api_select_workflow(req: Request):
        body = await _json_body(req)
        wid = str(body.get("workflow_id") or body.get("id") or "").strip()
        if not wid:
            raise HTTPException(status_code=400, detail="workflow_id is required")
        return await asyncio.to_thread(orch.select_workflow, wid)

    @app.post("/api/acp/workflows/save")
    async def api_save_workflow(req: Request):
        body = await _json_body(req)
        wf_obj = body.get("workflow") if isinstance(body.get("workflow"), dict) else body
        return await asyncio.to_thread(orch.save_workflow, wf_obj, bool(body.get("select", False)))

    @app.post("/api/acp/workflows/update")
    async def api_update_workflow(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(orch.update_workflow, body)

    @app.post("/api/acp/workflows/delete")
    async def api_delete_workflow(req: Request):
        body = await _json_body(req)
        wid = str(body.get("workflow_id") or body.get("id") or "").strip()
        if not wid:
            raise HTTPException(status_code=400, detail="workflow_id is required")
        return await asyncio.to_thread(orch.delete_workflow, wid)

    @app.post("/api/acp/workflows/reload")
    async def api_reload_workflows():
        return await asyncio.to_thread(orch.reload_workflows_from_disk, True)

    # ── Execution Control ──────────────────────────────────────────────────

    @app.post("/api/acp/run")
    async def api_run(req: Request, workflow_id: str = ""):
        body = await _json_body(req)
        task = str(body.get("task") or body.get("prompt") or "").strip()
        if not task:
            return JSONResponse({"ok": False, "error": "Task content is empty."}, status_code=400)
        wid = str(body.get("workflow_id") or workflow_id or "").strip()
        return await asyncio.to_thread(
            orch.start_run,
            task,
            bool(body.get("force_dispatch", False)),
            str(body.get("cwd") or ""),
            body.get("max_loops"),
            wid,
            str(body.get("node_id") or ""),
            bool(body.get("auto_select", True)),
            bool(body.get("background_timer", False)),
        )

    @app.post("/api/acp/stop")
    async def api_stop(req: Request, workflow_id: str = ""):
        body = await _json_body(req)
        rid = str(body.get("run_id") or "").strip()
        wid = str(body.get("workflow_id") or workflow_id or "").strip()
        return await asyncio.to_thread(orch.stop_run, rid, wid)

    @app.post("/api/acp/resume")
    async def api_resume(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(
            orch.resume_run,
            body.get("start_node_id") or "",
            str(body.get("extra_note") or ""),
        )

    # ── Nodes & Edges ──────────────────────────────────────────────────────

    @app.get("/api/acp/node/{node_id}")
    async def api_node_detail(node_id: str, workflow_id: str = ""):
        return await asyncio.to_thread(orch.get_node_detail, node_id, workflow_id)

    @app.post("/api/acp/node/add")
    async def api_node_add(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(orch.add_node, body)

    @app.post("/api/acp/node/update")
    async def api_node_update(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(orch.update_node, body)

    @app.post("/api/acp/node/delete")
    async def api_node_delete(req: Request):
        body = await _json_body(req)
        nid = str(body.get("node_id") or body.get("id") or "").strip()
        if not nid:
            raise HTTPException(status_code=400, detail="node_id is required")
        return await asyncio.to_thread(orch.delete_node, nid)

    @app.post("/api/acp/node/reset")
    async def api_node_reset(req: Request):
        body = await _json_body(req)
        nid = str(body.get("node_id") or body.get("id") or "").strip()
        if not nid:
            raise HTTPException(status_code=400, detail="node_id is required")
        return await asyncio.to_thread(orch.reset_node_session, nid)

    @app.post("/api/acp/node/message")
    async def api_node_message(req: Request):
        body = await _json_body(req)
        nid = str(body.get("node_id") or "").strip()
        text = str(body.get("text") or body.get("message") or "").strip()
        if not nid or not text:
            raise HTTPException(status_code=400, detail="node_id and text are required")
        return await asyncio.to_thread(
            orch.send_node_message,
            nid,
            text,
            str(body.get("override_tool_id") or ""),
            str(body.get("override_model_id") or ""),
            str(body.get("workflow_id") or ""),
        )

    @app.post("/api/acp/edge/connect")
    async def api_edge_connect(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(
            orch.connect_edge,
            str(body.get("from_node") or ""),
            str(body.get("from_port") or "out"),
            str(body.get("to_node") or ""),
            str(body.get("to_port") or "in"),
        )

    @app.post("/api/acp/edge/disconnect")
    async def api_edge_disconnect(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(
            orch.disconnect_edge,
            str(body.get("edge_id") or body.get("id") or ""),
            str(body.get("from_node") or ""),
            str(body.get("from_port") or ""),
            str(body.get("to_node") or ""),
        )

    # ── Gates, Permissions & Notebooks ─────────────────────────────────────

    @app.post("/api/acp/gate/resolve")
    async def api_gate_resolve(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(
            orch.resolve_gate,
            str(body.get("gate_id") or ""),
            bool(body.get("approved", True)),
            str(body.get("note") or ""),
        )

    @app.post("/api/acp/permission/resolve")
    async def api_perm_resolve(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(
            orch.resolve_permission,
            str(body.get("perm_id") or ""),
            bool(body.get("allow", True)),
            str(body.get("option_id") or ""),
        )

    @app.get("/api/acp/notebooks")
    async def api_notebooks_list():
        return await asyncio.to_thread(orch.acp_notebook, "list", "master", "", True)

    @app.post("/api/acp/notebooks")
    async def api_notebooks_action(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(
            orch.acp_notebook,
            str(body.get("action") or "list"),
            str(body.get("scope") or "master"),
            str(body.get("content") or ""),
            bool(body.get("auto_compact", True)),
        )

    # ── MCP Servers, Connectors, LLM Runners & Processes ──────────────────

    @app.get("/api/acp/mcp-servers")
    async def api_mcp_list():
        return {"ok": True, "servers": await asyncio.to_thread(orch.list_mcp_servers, mask_secrets=True)}

    @app.post("/api/acp/mcp-servers")
    async def api_mcp_save(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(orch.save_mcp_server, body)

    @app.delete("/api/acp/mcp-servers/{server_id}")
    async def api_mcp_delete(server_id: str):
        return await asyncio.to_thread(orch.delete_mcp_server, server_id)

    @app.post("/api/acp/mcp-servers/test")
    async def api_mcp_test(req: Request):
        body = await _json_body(req)
        target = body.get("server_id") or body
        return await asyncio.to_thread(orch.test_mcp_server, target, timeout=float(body.get("timeout") or 12.0))

    @app.get("/api/acp/connectors")
    async def api_connectors_list():
        return await asyncio.to_thread(orch.list_connectors_masked)

    @app.post("/api/acp/connectors")
    async def api_connectors_save(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(orch.save_connector, body)

    @app.delete("/api/acp/connectors/{connector_id}")
    async def api_connectors_delete(connector_id: str):
        return await asyncio.to_thread(orch.delete_connector, connector_id)

    @app.get("/api/acp/llm-runners")
    async def api_llm_list():
        return await asyncio.to_thread(orch.list_llm_runners_masked, True)

    @app.post("/api/acp/llm-runners")
    async def api_llm_save(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(orch.save_llm_runner, body)

    @app.delete("/api/acp/llm-runners/{runner_id}")
    async def api_llm_delete(runner_id: str):
        return await asyncio.to_thread(orch.delete_llm_runner, runner_id)

    @app.post("/api/acp/llm-runners/scan")
    async def api_llm_scan(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(orch.scan_local_models, body or None)

    @app.get("/api/acp/processes")
    async def api_processes_list():
        return await asyncio.to_thread(orch.list_acp_processes)

    @app.post("/api/acp/processes/reap")
    async def api_processes_reap(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(
            orch.reap_idle_processes,
            force=bool(body.get("force", False)),
            idle_reap_sec=body.get("idle_reap_sec"),
        )

    @app.post("/api/acp/config")
    async def api_config_update(req: Request):
        body = await _json_body(req)
        return await asyncio.to_thread(orch.update_config, body)

    # ── Built-in Streamable HTTP MCP Server (`/mcp`) ───────────────────────

    @app.get("/api/acp/mcp-info")
    async def api_mcp_info(req: Request):
        base_url = str(req.base_url).rstrip("/")
        info = build_mcp_client_snippets(base_url=base_url)
        return {
            "ok": True,
            **info,
            "tools": [{"name": t["name"], "description": t["description"]} for t in STUDIO_MCP_TOOLS],
        }

    @app.get("/mcp")
    async def mcp_http_info(req: Request):
        base_url = str(req.base_url).rstrip("/")
        return {
            "ok": True,
            "protocol": "mcp-streamable-http",
            "endpoint": f"{base_url}/mcp",
            "tools": len(STUDIO_MCP_TOOLS),
            "hint": "Send MCP JSON-RPC 2.0 POST requests here, or run `python -m agent_studio mcp` for stdio transport.",
        }

    @app.post("/mcp")
    async def mcp_http_rpc(req: Request):
        try:
            raw = await req.body()
            payload = json.loads(raw.decode("utf-8")) if raw else None
        except Exception as exc:
            return JSONResponse(
                {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": f"Parse error: {exc}"}},
                status_code=400,
            )

        if isinstance(payload, list):
            replies = await asyncio.to_thread(
                lambda: [r for r in (mcp_dispatcher.handle_jsonrpc(item) for item in payload) if r is not None]
            )
            if not replies:
                return Response(status_code=202)
            return JSONResponse(replies)

        reply = await asyncio.to_thread(mcp_dispatcher.handle_jsonrpc, payload)
        if reply is None:
            return Response(status_code=202)
        return JSONResponse(reply)

    return app
