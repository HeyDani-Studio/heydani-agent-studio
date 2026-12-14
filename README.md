# Hey Dani Agent Studio

[![CI Tests](https://github.com/HeyDani-Studio/heydani-agent-studio/actions/workflows/ci.yml/badge.svg)](https://github.com/HeyDani-Studio/heydani-agent-studio/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/HeyDani-Studio/heydani-agent-studio?color=fdba74)](https://github.com/HeyDani-Studio/heydani-agent-studio/releases)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-34d399)](./pyproject.toml)
[![MCP 18 Tools](https://img.shields.io/badge/MCP-18%20tools%20(stdio%20%2B%20HTTP)-60a5fa)](#3-connect-claude-code-claude-desktop-or-cursor-built-in-mcp-server)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-c97028)](./LICENSE)

**Local-first, visual multi-agent DAG orchestrator for AI coding CLIs, native LLM APIs, deterministic scripts, and two-way MCP.**

Run `Claude Code`, `Codex`, `Gemini CLI`, `OpenCode`, `Antigravity ACP`, `Ollama`, `LM Studio`, and deterministic Python/shell scripts side-by-side in a visual node graph — with automatic QA review loops, smart model escalation, zero-token pre-flight gates, and automatic context compaction on QA pass.

> Licensed under the **Apache License 2.0** (see [LICENSE](./LICENSE) and [NOTICE](./NOTICE)). The names **"Hey Dani"** and **"Hey Dani Agent Studio"** remain trademarks of Hey Dani under Apache-2.0 Section 6.

---

## Architecture

```
                     +---------------------------------------+
                     |   Standalone Web Studio UI (:7860)    |
                     |  (Canvas, Node Groups, Inspector, Log)|
                     +-------------------+-------------------+
                                         | REST API (127.0.0.1)
                     +-------------------v-------------------+
                     |      agent_studio.server (FastAPI)    |
                     +-------------------+-------------------+
                                         |
                     +-------------------v-------------------+
                     |      heydani_core (Pure Python Core)  |
                     |  - engine.py       DAG & QA Loops     |
                     |  - protocol.py     Compact JSON/TOON  |
                     |  - runners.py      ACP CLI & HTTP     |
                     |  - llm_fallback.py Auto-Fallback      |
                     |  - mcp_client.py   stdio + HTTP/SSE   |
                     |  - storage.py      Notebooks & Cache  |
                     |  - timers.py       Cron / Delay       |
                     |  - hooks.py        6 Extension Hooks  |
                     +---------------------------------------+
```

## Key Features

- **12 Visual Node Types:** `trigger`, `lead` (collapsible group lead), `agent`, `review` (QA), `build` (pure script by default), `gate` (human approval), `timer` (`delay=` / `at=HH:MM` / `unless-stopped`), `tool`, `image`, `api`, `output`, and `custom`.
- **Two-Way MCP (Built-in MCP Server + Native MCP Client):**
  - **Built-in MCP Server (`stdio` + Streamable HTTP `/mcp`, 18 tools):** Connect **Claude Code**, **Claude Desktop**, **Cursor**, **Codex**, or **Antigravity** directly into Agent Studio to create/group/wire/run/inspect nodes live on your canvas.
  - **Native MCP Client:** Connect external Model Context Protocol servers over `stdio` or `Streamable HTTP/SSE` with built-in SSRF validation and secret masking.
- **Multi-CLI ACP & LLM Support:** Mix ACP stdio CLIs (`agy`, `claude`, `codex`, `gemini`, `opencode`), cloud LLM APIs (OpenAI, Gemini, Anthropic, OpenRouter), and local LLMs (Ollama, LM Studio) inside a single workflow.
- **Built-In Speed & Token Optimizations:**
  - **Pre-Flight Script Gate (`0` tokens):** Deterministic syntax/test checks run *before* invoking a QA LLM.
  - **Pure Deterministic Script Nodes (`tool_id="script"`):** Execute fast shell/Python tasks with zero LLM overhead.
  - **QA-Pass Auto-Compact & Flush:** Keeps warm KV-cache during QA fix loops (`NEEDS_FIX`), then automatically compresses results into `rolling_context` (`<= 500` tokens) and flushes `ctx = 0` the instant QA approves (`APPROVED`), backed by a `150k`-token safety valve.
  - **Compact Internal Protocol (`compact_json` / `toon`) & Static-First KV Cache Ordering:** Minimizes inter-node handoff bloat and maximizes KV prompt cache hit rates.
  - **Delta Diff Handoff (`Fail-Only`):** Subsequent QA fix loops transmit only changed files and remaining `[FAIL]` items.
  - **Smart Auto-Escalate & Quota Auto-Fallback:** Start Dev nodes on fast models and automatically escalate on retry loops or fail over on HTTP 429/quota exhaustion.
  - **Idle Process Reaping (`180s` + OS Process Tree Guard):** Prevents orphaned background CLI processes across Windows, macOS, and Linux.
- **Multi-Level Node Groups & Scoped Notebooks:** Collapse complex sub-workflows into nested Lead/Group cards with recursive live progress counts (`running`, `awaiting`, `error`, `done`).
- **6 Clean Extension Hook Interfaces (`heydani_core.hooks`):** Plug in custom notification supervisors, telemetry, team relays, mobile bridges, or OS automation drivers without modifying core engine code.

---

## Quick Start

### 1. Clone & Install Dependencies

Requires **Python 3.10+**.

```bash
git clone https://github.com/HeyDani-Studio/heydani-agent-studio.git
cd heydani-agent-studio
pip install -r requirements.txt
```

### 2. Launch Standalone Agent Studio

```bash
python -m agent_studio
```

Open **`http://127.0.0.1:7860`** in your browser.

Optional CLI flags:

```bash
python -m agent_studio --host 127.0.0.1 --port 7860 --data-dir ./runtime --lang en
```

On first run, two ready-to-run workflows from [`examples/`](./examples) are seeded automatically (pass `--no-examples` to skip):
1. **`01_script_pipeline.json`** — Deterministic script workflow (click **Run** immediately with no API keys!).
2. **`02_dev_qa_loop.json`** — Multi-agent `Trigger -> Lead -> Dev -> QA Review -> Gate -> Output` template ready for your CLI/LLM connectors.

### 3. Connect Claude Code, Claude Desktop, or Cursor (Built-in MCP Server)

Let Claude or any MCP-compatible AI IDE directly build, group, wire, run, and inspect nodes live on your canvas:

- **Claude Code CLI (Streamable HTTP — instant while Agent Studio is running):**
  ```bash
  claude mcp add --transport http heydani-agent-studio http://127.0.0.1:7860/mcp
  ```
- **Claude Code CLI (`stdio` — auto-bridges live UI on `:7860`, or runs headless on `--data-dir`):**
  ```bash
  claude mcp add heydani-agent-studio -- python -m agent_studio mcp
  ```
- **Claude Desktop (`claude_desktop_config.json`) / Cursor:** Run `python -m agent_studio mcp-config` or open the **`MCP`** tab inside the Web UI for one-click copyable configs.

### 4. Run the Test Suite

```bash
python -m unittest discover -s tests -v
```

---

## Extending via Hooks (`heydani_core.hooks`)

Attach custom observers (such as Slack/Discord/webhook notifications on `on_qa_pass`, `on_qa_stuck`, `on_gate`, `on_error`, `on_complete`) with isolated per-instance hooks:

```python
from heydani_core import AcpOrchestrator, CoreHookRegistry, CoreHooks

registry = CoreHookRegistry(name="my_studio")
registry.register(
    "on_supervisor_event",
    lambda event_type, wf, payload: print(f"[{event_type}] {wf['name']}: {payload}"),
)

orch = AcpOrchestrator(
    runtime_dir="./runtime",
    hooks=CoreHooks(registry=registry),
)
```

See [`examples/custom_hooks_example.py`](./examples/custom_hooks_example.py) for a full runnable example.

---

## Project Structure

- [`heydani_core/`](./heydani_core) — Pure-Python, multi-OS DAG orchestration core (`engine.py`, `runners.py`, `protocol.py`, `llm_fallback.py`, `mcp_client.py`, `storage.py`, `timers.py`, `hooks.py`, `security.py`, `constants.py`).
- [`agent_studio/`](./agent_studio) — Standalone CLI (`__main__.py`), FastAPI REST server (`server.py`), and zero-CDN interactive Web Studio UI (`static/index.html`).
- [`examples/`](./examples) — Sample workflows and extension hook scripts.
- [`tests/`](./tests) — Offline unit, integration, API, and Zero-PII verification test suite.

---

## Hey Dani Ecosystem (Open-Source Core vs. Hey Dani Pro / Team)

**Hey Dani Agent Studio** is 100% open-source under **Apache-2.0** for local multi-agent orchestration on your workstation. If you want remote mobile control, team collaboration, or native OS automation on top of this engine, check out the full **Hey Dani** ecosystem at **[heydani.me](https://heydani.me)**:

| Capability | Hey Dani Agent Studio (`Apache-2.0`) | Hey Dani Pro / Team ([heydani.me](https://heydani.me)) |
|---|---|---|
| Visual Multi-Agent DAG Engine (12 Node Types, Groups, Timers, Scripts) | Included | Included |
| Built-in MCP Server (`stdio` + `/mcp`, 18 tools) & Native MCP Client | Included | Included |
| Multi-CLI ACP (`Claude`, `Codex`, `Gemini`, `Antigravity`) + Ollama/APIs | Included | Included |
| QA-Pass Auto-Compact & Flush, Auto-Escalate, Quota Auto-Fallback | Included | Included |
| Native **iOS & Android Companion Apps** + 2-Way Voice Bridge | Extension hook | Included |
| **MyTeam Zero-Knowledge E2EE 4G/5G Relay** & Leader-Pays-All RBAC | Extension hook | Included |
| **4K 120fps Hardware Remote Desktop** & Virtual Display (`RemoteCore`) | — | Included |
| **Zero-Flash Ghost UIA** & **630+ Ed25519-Signed Web/App Playbooks** | Extension hook | Included |

---

## Security & Privacy

- **Local-first & zero telemetry:** Workflows, notebooks, and connector keys stay strictly in your local `--data-dir`.
- **Automatic secret masking:** API keys, bearer tokens, private keys, and local paths are redacted via `heydani_core.security.SecretMaskingFilter`.
- **SSRF guards:** HTTP connectors and remote MCP servers reject dangerous link-local/metadata endpoints by default.

See [SECURITY.md](./SECURITY.md) for responsible disclosure guidelines.
