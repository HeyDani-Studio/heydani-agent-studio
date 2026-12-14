"""Protocol, pure deterministic script node, rolling context, and Native MCP client tests."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest

from heydani_core import (
    FallbackValidationError,
    McpServerStore,
    assemble_static_first_prompt,
    build_delta_diff_handoff,
    compact_rolling_context,
    decode_toon,
    encode_toon,
    execute_script_node,
    extract_compact_json_object,
    validate_mcp_server_config,
)


class TestProtocolAndScript(unittest.TestCase):
    def test_toon_and_compact_json_roundtrip(self) -> None:
        encoded = encode_toon({"src": "dev", "dst": "qa", "loop": 2, "files": ["a.py", "b.py"]})
        decoded = decode_toon(encoded)
        self.assertEqual(decoded.get("src"), "dev")
        self.assertEqual(decoded.get("dst"), "qa")
        self.assertEqual(decoded.get("loop"), "2")

        obj = extract_compact_json_object('```json\n{"verdict":"APPROVED","pass":["unit"]}\n```')
        self.assertIsNotNone(obj)
        self.assertEqual(obj["verdict"], "APPROVED")

    def test_static_first_prompt_and_rolling_context_cap(self) -> None:
        prompt = assemble_static_first_prompt(
            [("ROLE", "You are a reviewer.")],
            [("INPUT", "Audit patch v1.")],
        )
        self.assertLess(prompt.index("ROLE"), prompt.index("INPUT"))

        compacted = compact_rolling_context(
            "prev summary",
            "new outcome " + ("word " * 800),
            max_tokens=120,
        )
        self.assertTrue(compacted)
        self.assertLessEqual(len(compacted), 900)

        delta = build_delta_diff_handoff(
            "[FAIL] missing unit test",
            loop_num=2,
            changed_files=["app.py"],
            protocol="compact_json",
        )
        self.assertIn("app.py", delta)
        self.assertIn("missing unit test", delta)

    def test_pure_deterministic_script_node_zero_tokens(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cmd = f'"{sys.executable}" -c "import json; print(json.dumps({{\'ok\': True, \'val\': 42}}))"'
            res = execute_script_node(command=cmd, cwd=td, timeout_sec=10)
            self.assertTrue(res.get("ok"), res)
            self.assertEqual(res.get("tokens_used", 0), 0)
            parsed = json.loads(res["text"].strip())
            self.assertEqual(parsed["val"], 42)

    def test_mcp_ssrf_and_secret_masking(self) -> None:
        with self.assertRaises(FallbackValidationError):
            validate_mcp_server_config(
                {"name": "meta", "transport": "http", "url": "http://169.254.169.254/latest/meta-data"}
            )

        with tempfile.TemporaryDirectory() as td:
            store = McpServerStore(f"{td}/mcp_servers.json")
            saved = store.save_server(
                {
                    "name": "local-fs",
                    "transport": "stdio",
                    "command": sys.executable,
                    "args": ["-V"],
                    "env": {"API_KEY": "sk-proj-supersecretvalue123456"},
                }
            )
            self.assertTrue(saved.get("ok"), saved)
            masked_list = store.list_servers(mask_secrets=True)
            self.assertEqual(len(masked_list), 1)
            self.assertNotIn("sk-proj-supersecretvalue123456", json.dumps(masked_list))


if __name__ == "__main__":
    unittest.main()
