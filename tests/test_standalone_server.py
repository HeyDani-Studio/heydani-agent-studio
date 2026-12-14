"""End-to-end FastAPI TestClient tests for standalone Hey Dani Agent Studio server & UI."""

from __future__ import annotations

import tempfile
import time
import unittest

from fastapi.testclient import TestClient

from agent_studio.server import create_app


class TestStandaloneServer(unittest.TestCase):
    def test_ui_ping_crud_and_live_script_workflow_execution(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            app = create_app(runtime_dir=td, lang="en", load_examples=True)
            with TestClient(app) as client:
                # 1. Static UI served cleanly with zero external CDN dependencies & zero native <select> popups
                r_ui = client.get("/")
                self.assertEqual(r_ui.status_code, 200)
                self.assertIn("Hey Dani Agent Studio", r_ui.text)
                self.assertNotIn("cdn.jsdelivr.net", r_ui.text)
                self.assertNotIn("fonts.googleapis.com", r_ui.text)
                self.assertNotIn("<select", r_ui.text.lower())
                self.assertIn("color-scheme: dark", r_ui.text)
                self.assertIn("floatingPopover", r_ui.text)
                self.assertIn("parseTimerSpecUi", r_ui.text)
                self.assertIn("data-del-wf", r_ui.text)
                self.assertIn("btnMultiGroupNew", r_ui.text)
                self.assertIn("edParentGroupBtn", r_ui.text)
                self.assertIn("btnFoldMode", r_ui.text)
                self.assertIn("btnMaxLoops", r_ui.text)
                self.assertIn("openMaxLoopsPopover", r_ui.text)
                self.assertNotIn("0 tok", r_ui.text.lower())

                # 2. Health check
                r_ping = client.get("/api/ping")
                self.assertEqual(r_ping.status_code, 200)
                pj = r_ping.json()
                self.assertTrue(pj["ok"])
                self.assertEqual(pj["service"], "heydani-agent-studio")
                self.assertEqual(pj["node_types"], 12)

                # 3. Example workflows seeded + English default workflow name (no VN) + delete works
                r_wfs = client.get("/api/acp/workflows")
                self.assertEqual(r_wfs.status_code, 200)
                wfs_list = r_wfs.json().get("workflows", [])
                wf_ids = {w["id"] for w in wfs_list}
                wf_names = {w["name"] for w in wfs_list}
                self.assertIn("wf_example_script_pipeline", wf_ids)
                self.assertIn("wf_example_dev_qa_loop", wf_ids)
                self.assertNotIn("Workflow mặc định", wf_names)
                r_cr = client.post("/api/acp/workflows/create", json={"name": "Temp WF", "blank": True})
                self.assertEqual(r_cr.status_code, 200)
                cr_j = r_cr.json()
                temp_wid = cr_j.get("workflow_id") or (cr_j.get("state") or {}).get("active_workflow_id")
                self.assertTrue(temp_wid, cr_j)
                r_del = client.post("/api/acp/workflows/delete", json={"workflow_id": temp_wid})
                self.assertEqual(r_del.status_code, 200)
                self.assertTrue(r_del.json().get("ok"))
                # Re-select example script pipeline for step 4
                client.post("/api/acp/workflows/select", json={"workflow_id": "wf_example_script_pipeline"})

                # 4. Run 0-token deterministic script workflow end-to-end
                r_run = client.post(
                    "/api/acp/run",
                    json={
                        "workflow_id": "wf_example_script_pipeline",
                        "task": "Run smoke check",
                        "force_dispatch": True,
                    },
                )
                self.assertEqual(r_run.status_code, 200)
                self.assertTrue(r_run.json().get("ok"), r_run.json())

                deadline = time.time() + 15.0
                final_status = ""
                while time.time() < deadline:
                    st = client.get("/api/acp/status?workflow_id=wf_example_script_pipeline").json()
                    final_status = st.get("status", "")
                    if st.get("active_run_count", 0) == 0 and final_status != "running":
                        break
                    time.sleep(0.2)
                self.assertIn(final_status, ("completed", "idle", "done"))

                # Verify script node produced real JSON output with 0 LLM tokens
                nd = client.get("/api/acp/node/node_collect_env?workflow_id=wf_example_script_pipeline").json()
                self.assertTrue(nd.get("ok"), nd)
                node_obj = nd.get("node") or {}
                self.assertEqual(node_obj.get("tokens_used", 0), 0)
                msgs = nd.get("messages") or node_obj.get("messages") or []
                self.assertTrue(
                    any("python" in str(m.get("text", "")).lower() for m in msgs)
                    or "python" in str(node_obj.get("last_output", "")).lower(),
                    f"Expected python JSON output in node detail: {nd}",
                )

                # 5. Node/Edge/Notebook/MCP CRUD
                r_nb = client.post(
                    "/api/acp/notebooks",
                    json={"action": "save", "scope": "master", "content": "# Notes\nStandalone smoke test passed."},
                )
                self.assertEqual(r_nb.status_code, 200)
                self.assertTrue(r_nb.json().get("ok"))

                r_proc = client.get("/api/acp/processes")
                self.assertEqual(r_proc.status_code, 200)
                self.assertTrue(r_proc.json().get("ok"))

                # 6. Auto-discovered tools & models API
                r_tools = client.get("/api/acp/tools")
                self.assertEqual(r_tools.status_code, 200)
                tj = r_tools.json()
                self.assertTrue(tj.get("ok"))
                tool_ids = {t["id"] for t in tj.get("tools", [])}
                self.assertIn("script", tool_ids)
                self.assertIn("agy_acp", tool_ids)

                # 7. English defaults + Pure Script build + Pure Deterministic timer
                vn_re = r"[àáảãạăắằẳẵặâấầẩẫậèéẻẽẹêếềểễệìíỉĩịòóỏõọôốồổỗộơớờởỡợùúủũụưứừửữựỳýỷỹỵđ]"
                import re as _re

                r_bld = client.post("/api/acp/node/add", json={"type": "build", "title": "New build"})
                self.assertEqual(r_bld.status_code, 200)
                bld = r_bld.json()["node"]
                self.assertEqual(bld.get("tool_id"), "script")
                self.assertEqual(bld.get("model_id"), "deterministic")
                self.assertTrue(bld.get("script_command"))
                self.assertIsNone(_re.search(vn_re, str(bld.get("system_prompt") or ""), _re.I))

                r_tm = client.post("/api/acp/node/add", json={"type": "timer", "title": "New timer"})
                self.assertEqual(r_tm.status_code, 200)
                tm = r_tm.json()["node"]
                self.assertEqual(tm.get("tool_id"), "")
                self.assertEqual(tm.get("model_id"), "")
                self.assertEqual(tm.get("system_prompt"), "delay=30m")

                r_tm_upd = client.post(
                    "/api/acp/node/update",
                    json={"node_id": tm["id"], "system_prompt": "at=19:00 | Evening digest", "auto_restart": True},
                )
                self.assertEqual(r_tm_upd.status_code, 200)
                self.assertTrue(r_tm_upd.json().get("ok"))

                r_rev = client.post("/api/acp/node/add", json={"type": "review", "title": "New review"})
                self.assertEqual(r_rev.status_code, 200)
                rev = r_rev.json()["node"]
                self.assertIsNone(_re.search(vn_re, str(rev.get("system_prompt") or ""), _re.I))
                self.assertIn("VERDICT: APPROVED", str(rev.get("system_prompt") or ""))

                # 8. Workflow max_loops persistence & clamping (0 = unlimited, 1..999)
                for req_ml, exp_ml in ((0, 0), (5, 5), (9999, 999), (-2, 0)):
                    r_ml = client.post(
                        "/api/acp/workflows/update",
                        json={"workflow_id": "wf_example_script_pipeline", "max_loops": req_ml},
                    )
                    self.assertEqual(r_ml.status_code, 200)
                    st_ml = client.get("/api/acp/state?workflow_id=wf_example_script_pipeline").json()
                    self.assertEqual(st_ml["workflow"]["max_loops"], exp_ml)

    def test_durable_bak_recovery_and_empty_fail_review_gate(self) -> None:
        import pathlib
        from heydani_core.engine import AcpOrchestrator

        # 1. Zero-Mercy review gate: approve empty [FAIL] headers, reject real [FAIL] issues
        for ok_txt in (
            "[PASS] All checks clean.\n\n[FAIL]\n- None.\n\nVERDICT: APPROVED",
            "[PASS] Suite passed.\n\n[FAIL]\n- Không có lỗi.\n\nVERDICT: APPROVED",
            "[PASS] Clean.\n[FAIL]: 0\nVERDICT: APPROVED",
        ):
            approved, reason = AcpOrchestrator._evaluate_review_gate(ok_txt)
            self.assertTrue(approved, f"Expected APPROVED for {ok_txt!r}, got {reason}")

        for bad_txt in (
            "[PASS] Lint ok.\n\n[FAIL]\n- Crash in storage.py:120\n\nVERDICT: APPROVED",
            "- [PASS] Compile ok\n- [FAIL] Broken layout at 360px\nVERDICT: APPROVED",
            "FAIL: unhandled null dereference\nVERDICT: APPROVED",
        ):
            approved, _ = AcpOrchestrator._evaluate_review_gate(bad_txt)
            self.assertFalse(approved, f"Expected REJECT for {bad_txt!r}")

        # 2. Durable .bak auto-recovery on 0-byte, corrupt JSON, missing main, and 0-node main
        with tempfile.TemporaryDirectory(prefix="heydani_bak_test_", ignore_cleanup_errors=True) as td:
            orch1 = AcpOrchestrator(runtime_dir=td, default_cwd=td)
            try:
                wf_path = pathlib.Path(td) / "acp_workflows.json"
                bak_path = pathlib.Path(td) / "acp_workflows.json.bak"
                orch1.save_workflow({
                    "id": "wf_persist_test",
                    "name": "Persist Test",
                    "nodes": [{"id": "n1", "type": "script", "title": "Step 1"}],
                    "edges": [],
                })
                # Second save rotates `wf_persist_test` into the `.bak` snapshot too
                orch1.save_workflow({
                    "id": "wf_persist_test",
                    "name": "Persist Test v2",
                    "nodes": [{"id": "n1", "type": "script", "title": "Step 1"}],
                    "edges": [],
                })
                self.assertTrue(wf_path.is_file())
                self.assertTrue(bak_path.is_file())
                bak_orig = bak_path.read_bytes()
            finally:
                orch1.shutdown()

            for mode in ("zero_byte", "corrupt_json", "zero_nodes", "missing_main"):
                if mode == "zero_byte":
                    wf_path.write_bytes(b"")
                elif mode == "corrupt_json":
                    wf_path.write_text("{truncated_power_loss", encoding="utf-8")
                elif mode == "zero_nodes":
                    wf_path.write_text('{"workflows":{"wf_empty":{"id":"wf_empty","nodes":[]}}}', encoding="utf-8")
                elif mode == "missing_main":
                    wf_path.unlink(missing_ok=True)
                bak_path.write_bytes(bak_orig)

                orch_rec = AcpOrchestrator(runtime_dir=td, default_cwd=td)
                try:
                    wfs_rec = orch_rec.list_workflows()
                    wf_items = wfs_rec.get("workflows", []) if isinstance(wfs_rec, dict) else wfs_rec
                    ids = {w["id"] for w in wf_items if isinstance(w, dict)}
                    self.assertIn("wf_persist_test", ids, f"Failed recovery in mode={mode}")
                finally:
                    orch_rec.shutdown()


if __name__ == "__main__":
    unittest.main()
