# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in **Hey Dani Agent Studio** (such as SSRF bypass, command injection, secret leakage, or sandbox escape), please **do not** open a public GitHub issue.

Report privately to **security@heydani.me** with:
- A clear description and minimal reproduction steps.
- Affected files/versions and potential impact.

We aim to acknowledge reports within **48 hours** and release fixes promptly.

## Built-In Security Boundaries

- **Local-Only Binding by Default:** `python -m agent_studio` binds strictly to `127.0.0.1` unless explicitly configured otherwise.
- **Script Node Awareness:** Pure deterministic `script` nodes (`tool_id="script"`) and shell `preflight_checks` execute local commands under the running user's permissions. Never import untrusted workflow JSON files without auditing `script` nodes and `preflight_checks` first.
- **SSRF & Secret Protection:** `heydani_core.llm_fallback.validate_endpoint_url`, `heydani_core.mcp_client.validate_mcp_server_config`, and `heydani_core.security.SecretMaskingFilter` guard outbound HTTP/MCP calls and redact secrets from logs and exports.
