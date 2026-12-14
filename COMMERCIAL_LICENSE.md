# Commercial Licensing & Open-Core Architecture

**Hey Dani Agent Studio** follows a transparent **Open-Core / Fair-Code** model so the local multi-agent orchestration engine stays source-available, inspectable, and free for individuals and internal business teams, while funding long-term development through Hey Dani's commercial ecosystem.

## Open-Source Core vs. Hey Dani Commercial Ecosystem

| Capability | Hey Dani Agent Studio (Fair-Code Core) | Hey Dani Pro / Team (Closed-Source Ecosystem) |
|---|---|---|
| Visual Multi-Agent DAG / Node-Graph Engine (12 Node Types) | Included | Included |
| Multi-CLI ACP Runner (`agy`, `claude`, `codex`, `gemini`, `opencode`) | Included | Included |
| Direct LLM API & Local LLM Runner (Ollama, LM Studio, OpenAI, Gemini, Claude) | Included | Included |
| Quota Auto-Fallback & Smart Auto-Escalate (`medium -> high -> xhigh`) | Included | Included |
| Zero-Token Pre-Flight Script Gate & Pure Deterministic Script Nodes | Included | Included |
| QA-Pass Auto-Compact & Flush (`rolling_context <= 500` tok, `ctx = 0`) | Included | Included |
| Compact Wire Protocol (`compact_json` / `toon`) & Static-First KV Cache | Included | Included |
| Built-in MCP Server (`stdio` + `/mcp`, 18 tools) & Native MCP Client | Included | Included |
| Multi-Level Node Groups, Scoped Notebooks & Local Cron/Delay Timers | Included | Included |
| 6 Pluggable No-Op Extension Hook Interfaces (`heydani_core.hooks`) | Included | Implemented |
| Standalone Local FastAPI Server & Web Studio UI (`127.0.0.1:7860`) | Included | Included |
| **MyTeam Zero-Knowledge E2EE 4G/5G Relay & Leader-Pays-All RBAC** | Hook interface only | **Closed-Source** |
| **Native iOS & Android Companion Apps + Push/Voice Bridge** | Hook interface only | **Closed-Source** |
| **4K 120fps Hardware Remote Desktop & Virtual Display (`RemoteCore`)** | Not included | **Closed-Source** |
| **Zero-Flash Ghost UIA / AT-SPI2 / AXUIElement OS Driver** | Hook interface only | **Closed-Source** |
| **630+ Ed25519-Signed Domain-Locked Web/App Playbooks** | Not included | **Closed-Source** |

## When Do You Need a Commercial License?

- **You DO NOT need a commercial license** if you use Agent Studio for personal projects, open-source development, academic research, or **internal company automation** (building your own software, running internal QA/DevOps pipelines, internal content pipelines).
- **You DO need a commercial license** if you want to:
  1. Offer Hey Dani Agent Studio as a **hosted / managed multi-tenant SaaS** to third-party customers.
  2. **White-label or embed** the engine inside a commercial product sold to external customers.
  3. Obtain enterprise support, custom SLAs, or commercial redistribution rights.

Contact: **https://heydani.me** · **licensing@heydani.me**
