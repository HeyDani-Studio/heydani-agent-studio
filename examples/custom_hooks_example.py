"""Example: Wiring Custom Extension Hooks into Hey Dani Agent Studio.

Run directly from repository root:
    python examples/custom_hooks_example.py
"""

from __future__ import annotations

import json
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from heydani_core import AcpOrchestrator, CoreHookRegistry, CoreHooks


def main() -> None:
    events: list[tuple[str, str]] = []

    registry = CoreHookRegistry(name="example_hooks")
    registry.register(
        "on_supervisor_event",
        lambda event_type, wf, payload: (
            events.append((event_type, str(payload.get("node_id") or wf.get("id") or ""))),
            print(f"[SUPERVISOR:{event_type}] workflow={wf.get('name')} payload_keys={sorted(payload.keys())}"),
        ),
    )
    registry.register(
        "after_node_output",
        lambda evt: print(f"[NODE_OUTPUT] node={evt.get('node_id')} chars={len(str(evt.get('text') or ''))}"),
    )

    with tempfile.TemporaryDirectory() as td:
        orch = AcpOrchestrator(runtime_dir=td, hooks=CoreHooks(registry=registry))
        try:
            wf_path = ROOT / "examples" / "01_script_pipeline.json"
            wf_data = json.loads(wf_path.read_text(encoding="utf-8"))
            orch.save_workflow(wf_data, select=True)

            run_res = orch.start_run(
                "Run environment diagnostics",
                force_dispatch=True,
                workflow_id=wf_data["id"],
            )
            print("Started run:", run_res.get("ok"), run_res.get("run_id"))

            deadline = time.time() + 15.0
            while time.time() < deadline:
                st = orch.get_compact_status(wf_data["id"])
                if st.get("active_run_count", 0) == 0 and st.get("status") != "running":
                    break
                time.sleep(0.25)

            final_st = orch.snapshot(wf_data["id"])
            print("Final status:", final_st.get("status"), "| Supervisor events captured:", events)
        finally:
            orch.shutdown()


if __name__ == "__main__":
    main()
