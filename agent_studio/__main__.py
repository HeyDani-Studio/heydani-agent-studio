"""CLI entrypoint for standalone Hey Dani Agent Studio (`python -m agent_studio`).

Usage:
  python -m agent_studio                        # Start Web UI + REST API + Streamable HTTP /mcp
  python -m agent_studio mcp                    # Run standard MCP stdio server (Claude Code / Desktop / Cursor)
  python -m agent_studio mcp-config             # Print ready-to-copy MCP setup snippets
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

import uvicorn

from .mcp_server import build_mcp_client_snippets, run_stdio_mcp_server
from .server import create_app


def _run_mcp_subcommand(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="heydani-agent-studio mcp",
        description="Run Hey Dani Agent Studio MCP Server over stdio (for Claude Code, Claude Desktop, Cursor, Codex).",
    )
    parser.add_argument(
        "--url",
        default=os.environ.get("AGENT_STUDIO_URL", "http://127.0.0.1:7860"),
        help="Live Agent Studio HTTP server URL to bridge to (default: http://127.0.0.1:7860)",
    )
    parser.add_argument(
        "--data-dir",
        default="./runtime",
        help="Fallback local runtime directory if live HTTP server is not running (default: ./runtime)",
    )
    parser.add_argument(
        "--lang",
        default="en",
        choices=["en", "vi", "fr", "de", "ja", "ko", "zh"],
        help="Default language in embedded mode (default: en)",
    )
    parser.add_argument(
        "--embedded",
        action="store_true",
        help="Always run directly against local --data-dir without probing live HTTP server",
    )
    args = parser.parse_args(argv)
    return run_stdio_mcp_server(
        base_url=args.url,
        data_dir=args.data_dir,
        lang=args.lang,
        force_embedded=bool(args.embedded),
    )


def _run_mcp_config_subcommand(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="heydani-agent-studio mcp-config",
        description="Print ready-to-paste MCP client setup commands for Claude Code, Claude Desktop, and Cursor.",
    )
    parser.add_argument(
        "--url",
        default=os.environ.get("AGENT_STUDIO_URL", "http://127.0.0.1:7860"),
        help="Agent Studio server URL (default: http://127.0.0.1:7860)",
    )
    args = parser.parse_args(argv)
    info = build_mcp_client_snippets(base_url=args.url)
    print("=== 1. Claude Code CLI (Streamable HTTP — instant) ===")
    print(info["claude_code_http_cmd"])
    print("\n=== 2. Claude Code CLI (stdio — auto-bridges live UI or runs headless) ===")
    print(info["claude_code_stdio_cmd"])
    print("\n=== 3. Claude Desktop (claude_desktop_config.json) ===")
    print(info["claude_desktop_json"])
    print("\n=== 4. Cursor / Windsurf / HTTP MCP Clients ===")
    print(info["cursor_mcp_json"])
    return 0


def main(argv: list[str] | None = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    if raw_argv and raw_argv[0] == "mcp":
        return _run_mcp_subcommand(raw_argv[1:])
    if raw_argv and raw_argv[0] == "mcp-config":
        return _run_mcp_config_subcommand(raw_argv[1:])

    parser = argparse.ArgumentParser(
        prog="heydani-agent-studio",
        description="Run Hey Dani Agent Studio locally (visual multi-agent DAG orchestrator + built-in MCP server).",
    )
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=7860, help="Bind port (default: 7860)")
    parser.add_argument(
        "--data-dir",
        default="./runtime",
        help="Local runtime directory for workflows, notebooks, and connector configs (default: ./runtime)",
    )
    parser.add_argument(
        "--lang",
        default="en",
        choices=["en", "vi", "fr", "de", "ja", "ko", "zh"],
        help="Default engine language (default: en)",
    )
    parser.add_argument(
        "--no-examples",
        action="store_true",
        help="Do not auto-seed example workflows on first run",
    )
    args = parser.parse_args(raw_argv)

    data_path = Path(args.data_dir).resolve()
    app = create_app(
        runtime_dir=data_path,
        lang=args.lang,
        load_examples=not args.no_examples,
    )
    print(f"Hey Dani Agent Studio running at http://{args.host}:{args.port} (MCP: http://{args.host}:{args.port}/mcp | data: {data_path})")
    uvicorn.run(app, host=args.host, port=args.port, log_level="info")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
