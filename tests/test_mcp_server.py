"""End-to-end tests for Hey Dani Agent Studio built-in MCP Server (Streamable HTTP + stdio)."""

from __future__ import annotations

import json
import pathlib
import subprocess
import sys
import tempfile
import time
import unittest

from fastapi.testclient import TestClient

from agent_studio.mcp_server import STUDIO_MCP_TOOLS, build_mcp_client_snippets
from agent_studio.server import create_app

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent


class TestStudioMcpServer(unittest.TestCase):
    def test_streamable_http_mcp_full_workflow_control(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            app = create_app(runtime_dir=td, lang="en", load_examples=True)
            with TestClient(app) as client:
                # 0. MCP info & GET /mcp discovery
                r_info = client.get("/api/acp/mcp-info")
                self.assertEqual(r_info.status_code, 200)
                info = r_info.json()
                self.assertTrue(info["ok"])
                self.assertEqual(info["tool_count"], len(STUDIO_MCP_TOOLS))
                self.assertIn("claude mcp add --transport http", info["claude_code_http_cmd"])

                r_get = client.get("/mcp")
                self.assertEqual(r_get.status_code, 200)
                self.assertEqual(r_get.json()["tools"], len(STUDIO_MCP_TOOLS))

                def rpc(method: str, params: dict | None = None, req_id: int | None = 1):
                    body: dict = {"jsonrpc": "2.0", "method": method}
                    if req_id is not None:
                        body["id"] = req_id
                    if params is not None:
                        body["params"] = params
                    return client.post("/mcp", json=body)

                # 1. Initialize + notification + tools/list
                r_init = rpc("initialize", {"protocolVersion": "2024-11-05", "clientInfo": {"name": "claude-test"}}, 1)
                self.assertEqual(r_init.status_code, 200)
                init_res = r_init.json()["result"]
                self.assertEqual(init_res["serverInfo"]["name"], "heydani-agent-studio")

                r_notif = rpc("notifications/initialized", {}, req_id=None)
                self.assertEqual(r_notif.status_code, 202)

                r_list = rpc("tools/list", {}, 2)
                self.assertEqual(r_list.status_code, 200)
                tools = r_list.json()["result"]["tools"]
                tool_names = {t["name"] for t in tools}
                self.assertEqual(len(tools), 18)
                self.assertIn("studio_add_node", tool_names)
                self.assertIn("studio_run", tool_names)
                self.assertIn("studio_gate_decide", tool_names)

                def call_tool(name: str, arguments: dict | None = None) -> dict:
                    r = rpc("tools/call", {"name": name, "arguments": arguments or {}}, 10)
                    self.assertEqual(r.status_code, 200)
                    res = r.json()["result"]
                    self.assertFalse(res.get("isError", False), res)
                    return json.loads(res["content"][0]["text"])

                # 2. List discovered tools (including claude_acp & script)
                t_res = call_tool("studio_list_tools")
                self.assertTrue(t_res["ok"])
                runner_ids = {t["id"] for t in t_res["tools"]}
                self.assertIn("claude_acp", runner_ids)
                self.assertIn("script", runner_ids)

                # 3. Create workflow, add Lead + Script Build + Timer, group via group_id, wire edge
                wf_cr = call_tool("studio_create_workflow", {"name": "Claude MCP Test WF", "blank": True})
                self.assertTrue(wf_cr["ok"])
                wid = wf_cr.get("workflow_id") or wf_cr.get("workflow", {}).get("id")
                self.assertTrue(wid)

                lead_res = call_tool("studio_add_node", {"type": "lead", "title": "MCP Lead", "workflow_id": wid})
                lead_id = lead_res["node"]["id"]

                scr_res = call_tool(
                    "studio_add_node",
                    {
                        "type": "build",
                        "title": "MCP Script Step",
                        "group_id": lead_id,
                        "script_command": 'python -c "print(\'mcp_script_ok\')"',
                        "workflow_id": wid,
                    },
                )
                scr_id = scr_res["node"]["id"]
                self.assertEqual(scr_res["node"]["tool_id"], "script")
                self.assertEqual(scr_res["node"]["group_id"], lead_id)

                tm_res = call_tool(
                    "studio_add_node",
                    {"type": "timer", "title": "MCP Timer", "system_prompt": "delay=15m", "auto_restart": True, "workflow_id": wid},
                )
                tm_id = tm_res["node"]["id"]
                self.assertEqual(tm_res["node"]["system_prompt"], "delay=15m")
                self.assertTrue(tm_res["node"]["auto_restart"])

                upd = call_tool("studio_update_node", {"node_id": tm_id, "group_id": lead_id, "workflow_id": wid})
                self.assertTrue(upd["ok"])

                edge = call_tool("studio_connect_edge", {"from_node": lead_id, "to_node": tm_id})
                self.assertTrue(edge["ok"])

                # 4. Run the pure script node via MCP and verify output
                run_res = call_tool(
                    "studio_run",
                    {"task": "Execute MCP script", "workflow_id": wid, "node_id": scr_id, "force_dispatch": True},
                )
                self.assertTrue(run_res["ok"])

                deadline = time.time() + 12.0
                while time.time() < deadline:
                    st = call_tool("studio_status", {"workflow_id": wid})
                    if st.get("active_run_count", 0) == 0 and st.get("status") != "running":
                        break
                    time.sleep(0.15)

                insp = call_tool("studio_inspect_node", {"node_id": scr_id, "workflow_id": wid})
                self.assertTrue(insp["ok"])
                blob = json.dumps(insp).lower()
                self.assertIn("mcp_script_ok", blob)

                # 5. Notebook save & read + delete temp workflow
                nb_s = call_tool("studio_notebook", {"action": "save", "scope": "master", "content": "# MCP Test\nPassed."})
                self.assertTrue(nb_s["ok"])
                nb_r = call_tool("studio_notebook", {"action": "read"})
                self.assertIn("MCP Test", json.dumps(nb_r))

                d_res = call_tool("studio_delete_workflow", {"workflow_id": wid})
                self.assertTrue(d_res["ok"])

    def test_stdio_mcp_subprocess_clean_framing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            req_lines = "\n".join(
                [
                    json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05"}}),
                    json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}}),
                    json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
                    json.dumps({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "studio_list_workflows", "arguments": {}}}),
                ]
            ) + "\n"

            proc = subprocess.run(
                [sys.executable, "-m", "agent_studio", "mcp", "--embedded", "--data-dir", td],
                cwd=str(REPO_ROOT),
                input=req_lines,
                capture_output=True,
                text=True,
                timeout=20,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            out_lines = [ln for ln in proc.stdout.splitlines() if ln.strip()]
            # Exactly 3 JSON-RPC replies (initialize, tools/list, tools/call; notification produces 0 lines)
            self.assertEqual(len(out_lines), 3, f"Unexpected stdout lines: {out_lines}\nstderr: {proc.stderr}")
            r1, r2, r3 = [json.loads(ln) for ln in out_lines]
            self.assertEqual(r1["id"], 1)
            self.assertEqual(r1["result"]["serverInfo"]["name"], "heydani-agent-studio")
            self.assertEqual(r2["id"], 2)
            self.assertEqual(len(r2["result"]["tools"]), 18)
            self.assertEqual(r3["id"], 3)
            wf_payload = json.loads(r3["result"]["content"][0]["text"])
            self.assertTrue(wf_payload.get("ok"))

    def test_mcp_config_cli_snippets(self) -> None:
        info = build_mcp_client_snippets(base_url="http://127.0.0.1:7860")
        self.assertEqual(info["mcp_http_url"], "http://127.0.0.1:7860/mcp")
        parsed_desktop = json.loads(info["claude_desktop_json"])
        self.assertIn("heydani-agent-studio", parsed_desktop["mcpServers"])

        proc = subprocess.run(
            [sys.executable, "-m", "agent_studio", "mcp-config"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("claude mcp add --transport http heydani-agent-studio", proc.stdout)
        self.assertIn("claude_desktop_config.json", proc.stdout)


if __name__ == "__main__":
    unittest.main()
