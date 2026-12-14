"""Standalone core, extension hooks, security, and Zero-PII / Open-Core boundary tests."""

from __future__ import annotations

import pathlib
import re
import tempfile
import unittest

import heydani_core
from heydani_core import (
    CORE_VERSION,
    NODE_TYPE_CATALOG,
    SUPERVISOR_EVENT_TYPES,
    AcpOrchestrator,
    CoreHookRegistry,
    CoreHooks,
    GhostDriverHook,
    LicenseHook,
    MobileBridgeHook,
    PersonalProfileHook,
    SecretMaskingFilter,
    TeamRelayHook,
    parse_leader_model_spec,
)

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent


class TestStandaloneCore(unittest.TestCase):
    def test_public_exports_and_closed_source_exclusion(self) -> None:
        self.assertTrue(CORE_VERSION)
        self.assertEqual(len(NODE_TYPE_CATALOG), 12)
        self.assertEqual(
            SUPERVISOR_EVENT_TYPES,
            frozenset({"on_qa_pass", "on_qa_stuck", "on_gate", "on_output", "on_error", "on_complete"}),
        )
        # Closed-source MyTeam / E2EE / Relay engine must NOT be bundled
        self.assertFalse((REPO_ROOT / "heydani_core" / "team_engine.py").exists())
        self.assertFalse(hasattr(heydani_core, "team_engine"))
        self.assertFalse(hasattr(heydani_core, "HeyDaniTeamEngine"))
        self.assertFalse(hasattr(heydani_core, "TeamE2EECryptor"))

    def test_six_noop_hooks_and_per_instance_isolation(self) -> None:
        h1 = CoreHooks()
        h2 = CoreHooks()
        self.assertIsInstance(h1.team_relay, TeamRelayHook)
        self.assertIsInstance(h1.mobile_bridge, MobileBridgeHook)
        self.assertIsInstance(h1.ghost_driver, GhostDriverHook)
        self.assertIsInstance(h1.license, LicenseHook)
        self.assertIsInstance(h1.personal_profile, PersonalProfileHook)
        self.assertFalse(h1.team_relay.enabled)
        self.assertEqual(h1.mobile_bridge.send_media("x.png"), {"ok": False, "noop": True})
        self.assertEqual(h1.ghost_driver.resolve_extra_tools({}), [])

        # Per-instance registry isolation
        called: list[str] = []
        h1.registry.register("on_workflow_event", lambda name, payload: called.append(name))
        h2.registry.emit("on_workflow_event", "from_h2", {})
        self.assertEqual(called, [])
        h1.registry.emit("on_workflow_event", "from_h1", {})
        self.assertEqual(called, ["from_h1"])

    def test_secret_masking_and_model_spec_parser(self) -> None:
        raw = "Authorization: Bearer sk-proj-abcdefghijklmnop1234 at C:\\Users\\alice\\secret.env"
        masked = SecretMaskingFilter.mask_text(raw, mask_paths=True)
        self.assertNotIn("sk-proj-abcdefghijklmnop1234", masked)
        self.assertNotIn("C:\\Users\\alice", masked)
        self.assertIn(SecretMaskingFilter.REDACTED, masked)

        tool, model = parse_leader_model_spec("leader:codex_cli::gpt-5", "agy_acp")
        self.assertEqual((tool, model), ("codex_cli", "gpt-5"))
        tool2, model2 = parse_leader_model_spec("leader:api:openai:gpt-4.1", "agy_acp")
        self.assertEqual((tool2, model2), ("api:openai", "gpt-4.1"))

    def test_zero_pii_and_zero_proprietary_voice_across_repo(self) -> None:
        forbidden = [
            re.compile(r"tjmas", re.I),
            re.compile(r"qzz\.io", re.I),
            re.compile(r"C:\\Users\\[A-Za-z0-9_.-]+\\AppData", re.I),
            re.compile(r"heydani_local", re.I),
            re.compile(r"vieneu", re.I),
            re.compile(r"12\s+con\s+gi[áa]p", re.I),
            re.compile(r"milo\s+and\s+susu", re.I),
            re.compile(r"wf_heydani_ecosystem", re.I),
        ]
        violations: list[str] = []
        for p in REPO_ROOT.rglob("*"):
            if not p.is_file():
                continue
            if any(part in p.parts for part in (".git", "__pycache__", "runtime", ".venv", "venv")):
                continue
            if p.name == "test_standalone_core.py":
                continue
            if p.suffix.lower() not in (".py", ".html", ".js", ".css", ".json", ".md", ".toml", ".txt"):
                continue
            txt = p.read_text(encoding="utf-8", errors="ignore")
            for pat in forbidden:
                if pat.search(txt):
                    violations.append(f"{p.relative_to(REPO_ROOT)} matched {pat.pattern}")
        self.assertEqual(violations, [], f"Zero-PII / Open-Core violations found: {violations}")

    def test_orchestrator_standalone_lifecycle(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            orch = AcpOrchestrator(runtime_dir=td, hooks=CoreHooks())
            try:
                snap = orch.snapshot()
                self.assertTrue(snap.get("ok"))
                self.assertEqual(snap.get("status"), "idle")
                self.assertEqual(orch.get_active_run_count(), 0)
            finally:
                orch.shutdown()


if __name__ == "__main__":
    unittest.main()
