"""Recursive Lead/Group progress and Root coordinate mirroring tests."""

from __future__ import annotations

import tempfile
import unittest

from heydani_core import AcpOrchestrator, CoreHooks


class TestGroupProgressAndCoords(unittest.TestCase):
    def test_recursive_group_progress_counts_running_descendants_and_nested_leads(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            orch = AcpOrchestrator(runtime_dir=td, hooks=CoreHooks())
            try:
                wf = {
                    "id": "wf_grp_test",
                    "name": "Group Test",
                    "nodes": [
                        {"id": "n_trig", "type": "trigger", "title": "Trigger", "x": 72, "y": 200},
                        {"id": "n_lead1", "type": "lead", "title": "Main Lead", "x": 462, "y": 200},
                        {"id": "n_dev", "type": "agent", "title": "Dev", "x": 852, "y": 140, "status": "running"},
                        {"id": "n_qa", "type": "review", "title": "QA", "x": 1242, "y": 140, "status": "idle"},
                        {"id": "n_sublead", "type": "lead", "title": "Build Router", "x": 1632, "y": 140},
                        {"id": "n_bld", "type": "build", "title": "Builder", "x": 2022, "y": 140, "status": "done"},
                    ],
                    "edges": [
                        {"id": "e1", "from_node": "n_trig", "from_port": "out", "to_node": "n_lead1", "to_port": "in"},
                        {"id": "e2", "from_node": "n_lead1", "from_port": "out", "to_node": "n_dev", "to_port": "in"},
                        {"id": "e3", "from_node": "n_dev", "from_port": "out", "to_node": "n_qa", "to_port": "in"},
                        {"id": "e4", "from_node": "n_qa", "from_port": "approved", "to_node": "n_sublead", "to_port": "in"},
                        {"id": "e5", "from_node": "n_sublead", "from_port": "out", "to_node": "n_bld", "to_port": "in"},
                    ],
                }
                res = orch.save_workflow(wf, select=True)
                self.assertTrue(res.get("ok"))
                wf_live = orch._active_wf("wf_grp_test")
                with orch._lock:
                    orch._find_node("n_dev", wf_live)["status"] = "running"
                    orch._find_node("n_bld", wf_live)["status"] = "done"
                snap = orch.snapshot("wf_grp_test")
                gp = (snap.get("workflow") or {}).get("group_progress") or {}
                self.assertIn("n_lead1", gp)
                self.assertGreaterEqual(gp["n_lead1"]["total"], 3)
                self.assertEqual(gp["n_lead1"]["running"], 1)
                self.assertEqual(gp["n_lead1"]["done"], 1)
            finally:
                orch.shutdown()

    def test_root_coord_mirroring_preserves_ingroup_xy(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            orch = AcpOrchestrator(runtime_dir=td, hooks=CoreHooks())
            try:
                add_res = orch.add_node({"type": "lead", "title": "Lead A", "x": 850, "y": 420})
                nid = add_res["node"]["id"]

                upd = orch.update_node(
                    {
                        "node_id": nid,
                        "root_x": 462.0,
                        "root_y": 517.0,
                        "coord_space": "root_desktop",
                    }
                )
                self.assertTrue(upd.get("ok"))
                node = orch._find_node(nid)
                self.assertEqual(node["x"], 850.0)
                self.assertEqual(node["y"], 420.0)
                self.assertTrue(node.get("custom_root_pos"))
                self.assertEqual(node.get("root_x"), 462.0)
                self.assertEqual(node.get("root_y"), 517.0)
                self.assertAlmostEqual(node.get("root_gx"), 1.0, places=3)
                self.assertAlmostEqual(node.get("root_gy"), 1.0, places=3)
                self.assertAlmostEqual(node.get("team_root_x"), 392.0, places=1)
                self.assertAlmostEqual(node.get("team_root_y"), 194.0, places=1)
            finally:
                orch.shutdown()


if __name__ == "__main__":
    unittest.main()
