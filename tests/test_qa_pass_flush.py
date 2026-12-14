"""QA-Pass Auto-Compact & Flush, 150k safety valve, and Supervisor 6-event hook tests."""

from __future__ import annotations

import tempfile
import unittest

from heydani_core import AcpOrchestrator, CoreHookRegistry, CoreHooks
from heydani_core.constants import ACP_COMPACT_TOKEN_THRESHOLD


class _DummyClient:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


class TestQaPassAutoFlush(unittest.TestCase):
    def test_safety_valve_threshold_is_150k(self) -> None:
        self.assertEqual(ACP_COMPACT_TOKEN_THRESHOLD, 150_000)

    def test_flush_and_compact_node_clears_ctx_and_closes_client(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            orch = AcpOrchestrator(runtime_dir=td, hooks=CoreHooks())
            try:
                wf = orch._active_wf()
                add_res = orch.add_node({"type": "agent", "title": "Dev Worker", "x": 400, "y": 120})
                self.assertTrue(add_res.get("ok"))
                nid = add_res["node"]["id"]

                node = orch._find_node(nid, wf)
                self.assertIsNotNone(node)
                dummy = _DummyClient()
                with orch._lock:
                    orch._clients[nid] = dummy
                    orch._client_keys[nid] = ("agy_acp", td)
                    node["tokens_used"] = 92_000
                    node["context_size"] = 1_000_000
                    node["last_output"] = '{"status":"ok","files":["a.py"],"summary":["Fixed bug cleanly"]}'

                flushed = orch.flush_and_compact_node(nid, wf=wf, summary_hint="QA approved v1", reason="qa_pass")
                self.assertTrue(flushed)
                self.assertTrue(dummy.closed)
                self.assertNotIn(nid, orch._clients)
                self.assertEqual(node["tokens_used"], 0)
                self.assertEqual(node["context_size"], 0)
                self.assertGreaterEqual(node["tokens_compacted"], 92_000)
                self.assertTrue(str(node.get("rolling_context") or "").strip())
            finally:
                orch.shutdown()

    def test_safety_valve_triggers_even_when_client_already_reaped(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            orch = AcpOrchestrator(runtime_dir=td, hooks=CoreHooks())
            try:
                wf = orch._active_wf()
                add_res = orch.add_node({"type": "review", "title": "QA Node", "x": 600, "y": 120})
                nid = add_res["node"]["id"]
                node = orch._find_node(nid, wf)
                with orch._lock:
                    node["tokens_used"] = 185_000
                    node["context_size"] = 1_000_000
                    node["last_output"] = "Previous QA audit found 1 minor layout issue."
                    orch._clients.pop(nid, None)

                cp = orch._maybe_compact_warm_client(nid, node)
                self.assertTrue(cp)
                self.assertEqual(node["tokens_used"], 0)
                self.assertEqual(node["tokens_compacted"], 185_000)
            finally:
                orch.shutdown()

    def test_supervisor_hook_receives_events(self) -> None:
        seen: list[str] = []
        reg = CoreHookRegistry(name="sup_test")
        reg.register("on_supervisor_event", lambda ev, wf, payload: seen.append(ev))
        with tempfile.TemporaryDirectory() as td:
            orch = AcpOrchestrator(runtime_dir=td, hooks=CoreHooks(registry=reg))
            try:
                wf = orch._active_wf()
                orch._emit_supervisor_event("on_qa_pass", wf, {"node_id": "qa_1"})
                orch._emit_supervisor_event("on_complete", wf, {"run_id": "run_1"})
                self.assertEqual(seen, ["on_qa_pass", "on_complete"])
            finally:
                orch.shutdown()


if __name__ == "__main__":
    unittest.main()
