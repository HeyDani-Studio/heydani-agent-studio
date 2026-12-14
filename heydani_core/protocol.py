"""Hey Dani Core — Speed Optimizations, Compact Machine Protocol, Pre-Flight Gate & Script Node (v1.1.44).

100% Zero-PII pure helpers shared across Desktop Public and Desktop Private:
1. Pre-Flight Script Gate (`0` token, 2-5s deterministic checks before QA AI).
2. Pure Deterministic Script Node (`tool_id="script"`, `0` token, respects `cancel_evt`).
3. Smart Model Tiering & Auto-Escalate (opt-in `auto_escalate=False` default, strict chain allowlist).
4. Delta Diff Handoff (`loop >= 2`, Fail-Only) & Rolling Context Compaction (`<= 500` tokens).
5. Compact Machine Protocol (`toon` default / `compact_json` / `standard` for internal node hops;
   natural language always preserved on `trigger` & `output`) + Static-First KV Prompt Cache Ordering.
"""

from __future__ import annotations

import json
import os
import py_compile
import re
import subprocess
import sys
import threading
import time
from typing import Any

from .constants import (
    ProcessTreeGuard,
    _parse_bool,
    _win_creation_kwargs,
    close_proc_pipes,
    terminate_process_tree,
)
from .llm_fallback import sanitize_text_zero_pii

SCRIPT_TOOL_ID = "script"
INTERNAL_PROTOCOLS: tuple[str, ...] = ("standard", "compact_json", "toon")
DEFAULT_INTERNAL_PROTOCOL = "toon"
COMPACT_JSON_INTERNAL_NODE_TYPES: frozenset[str] = frozenset({"lead", "agent", "review", "build"})
COMPACT_JSON_SCHEMAS: dict[str, str] = {
    "lead": '{"plan":"<short plan>","tasks":[{"id":"<child_id>","task":"<scope>"}],"route":["<child_id>"|"ALL"|"NONE"]}',
    "agent": '{"status":"ok|fail","files":["rel/path:L1-L2"],"summary":["<bullet>"],"tests":"<cmd & PASS/FAIL>","shots":["rel/shot.png"]}',
    "build": '{"status":"ok|fail","files":["rel/path:L1-L2"],"summary":["<bullet>"],"tests":"<cmd & PASS/FAIL>","shots":["rel/shot.png"]}',
    "review": '{"verdict":"APPROVED|NEEDS_FIX","pass":["<item>"],"fail":["<item>"],"shots":["rel/shot.png"]}',
}
_JSON_FENCE_RE = re.compile(r"```(?:json)?\s*([\s\S]*?)```", re.IGNORECASE)
DEFAULT_IDLE_REAP_SEC = 180
DEFAULT_SCRIPT_TIMEOUT_SEC = 120
DEFAULT_ROLLING_CONTEXT_MAX_TOKENS = 500

_SKIP_SCAN_DIRS = frozenset({
    ".git",
    "__pycache__",
    "node_modules",
    ".venv",
    "venv",
    "dist",
    "build",
    ".mypy_cache",
    ".pytest_cache",
    ".tox",
})

_DEFAULT_ZERO_PII_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("abs_win_home", re.compile(r"(?<![A-Za-z0-9_])[A-Za-z]:\\{1,2}(?:Users|Documents and Settings)\\{1,2}[^\\/\s\"'<>|]+")),
    ("abs_posix_home", re.compile(r"(?<![A-Za-z0-9_])/(?:Users|home)/[A-Za-z0-9._\-]{2,}/")),
    ("private_key_pem", re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----")),
    ("api_secret_token", re.compile(r"\b(?:sk-(?:proj-|ant-|live-|test-)?[A-Za-z0-9_\-]{16,}|AIza[0-9A-Za-z_\-]{20,}|ghp_[A-Za-z0-9]{20,})\b")),
)

_PASS_LINE_RE = re.compile(r"^\s*(?:[-*+]\s*)?\[PASS(?:_SUMMARY)?\]", re.IGNORECASE)
_FAIL_LINE_RE = re.compile(r"^\s*(?:[-*+]\s*)?\[(?:FAIL|ERROR|BLOCKER|REJECT)\]", re.IGNORECASE)
_FILES_CHANGED_RE = re.compile(r"(?im)^\s*FILES_CHANGED\s*:\s*(.+)$")
_TESTS_RUN_RE = re.compile(r"(?im)^\s*TESTS_RUN\s*:\s*(.+)$")
_VERDICT_RE = re.compile(r"(?im)^\s*VERDICT\s*:\s*(.+)$")
_QA_LEARN_LINE_RE = re.compile(
    r"^\s*(?:[-*•+]\s*)?[\*`_\s]*QA_LEARN[\s\*`_]*:[\s\*`_]*(.+)$",
    re.IGNORECASE,
)
_DIFF_FILE_RE = re.compile(r"(?m)^\+\+\+\s+b/(.+)$")
_KV_SPLIT_BOUNDARY = "\n\n=== DYNAMIC_CONTEXT ===\n"


def estimate_tokens(text: str) -> int:
    """Fast deterministic token estimator (~4 chars/token)."""
    s = str(text or "")
    if not s:
        return 0
    return max(1, (len(s) + 3) // 4)


def _kill_proc_tree_proto(
    proc: subprocess.Popen | None,
    *,
    guard: ProcessTreeGuard | None = None,
) -> None:
    if proc is None and guard is None:
        return
    terminate_process_tree(proc, guard=guard)


# ---------------------------------------------------------------------------
# 6a. Compact Machine Protocol (`standard` | `compact_json` | `toon`)
# ---------------------------------------------------------------------------
def normalize_internal_protocol(raw: Any, default: str = DEFAULT_INTERNAL_PROTOCOL) -> str:
    val = str(raw or "").strip().lower().replace("-", "_")
    if val in INTERNAL_PROTOCOLS:
        return val
    return default if default in INTERNAL_PROTOCOLS else DEFAULT_INTERNAL_PROTOCOL


def normalize_idle_reap_sec(raw: Any, default: int = DEFAULT_IDLE_REAP_SEC) -> int:
    if raw is None or isinstance(raw, bool):
        return int(default)
    try:
        val = int(float(raw))
    except (TypeError, ValueError):
        return int(default)
    if val <= 0:
        return 0
    return max(10, min(86400, val))


def _escape_toon_val(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, bool):
        return "1" if val else "0"
    if isinstance(val, (int, float)):
        return str(val)
    if isinstance(val, (list, tuple)):
        parts = [_escape_toon_val(x) for x in val if x is not None and str(x).strip()]
        return ";".join(parts)
    if isinstance(val, dict):
        pairs = [f"{str(k).strip()}:{_escape_toon_val(v)}" for k, v in val.items() if str(k).strip()]
        return ",".join(pairs)
    s = str(val).replace("\r\n", "\n").replace("\r", "\n").strip()
    return s.replace("\n", "\\n")


def encode_toon(data: dict[str, Any]) -> str:
    """Encode a mapping into ultra-compact TOON (`key=val`) wire notation."""
    if not isinstance(data, dict):
        return ""
    lines: list[str] = []
    for k, v in data.items():
        ks = re.sub(r"[^a-zA-Z0-9_.\-]", "_", str(k or "").strip())
        if not ks:
            continue
        ev = _escape_toon_val(v)
        if ev == "":
            continue
        lines.append(f"{ks}={ev}")
    return "\n".join(lines)


def decode_toon(text: str) -> dict[str, str]:
    """Decode TOON (`key=val`) wire notation back into a dict of strings."""
    out: dict[str, str] = {}
    for raw_line in str(text or "").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or line.startswith("[PROTO="):
            continue
        if "=" not in line:
            continue
        k, v = line.split("=", 1)
        ks = k.strip()
        if ks:
            out[ks] = v.replace("\\n", "\n")
    return out


def build_compact_json_output_instruction(
    node_type: str,
    protocol: str = DEFAULT_INTERNAL_PROTOCOL,
) -> str:
    """Return a static KV-cacheable directive enforcing minified JSON output for internal nodes.

    Applies ONLY when `protocol == "compact_json"` and `node_type` is an internal hop
    (`lead`, `agent`, `review`, `build`). User-facing boundaries (`trigger`, `output`) return `""`.
    """
    proto = normalize_internal_protocol(protocol)
    nt = str(node_type or "").strip().lower()
    if proto != "compact_json" or nt not in COMPACT_JSON_INTERNAL_NODE_TYPES:
        return ""
    schema = COMPACT_JSON_SCHEMAS[nt]
    return (
        "INTERNAL_PROTOCOL=compact_json. "
        "Return ONLY ONE valid minified JSON object (single line, no markdown fences, no prose outside JSON) "
        f"matching schema: {schema}"
    )


def extract_compact_json_object(text: Any) -> dict[str, Any] | None:
    """Parse a valid JSON object from raw text, fenced ```json``` block, or trailing JSON object."""
    if isinstance(text, dict):
        return text
    s = str(text or "").strip()
    if not s:
        return None
    if s.startswith("{") and s.endswith("}"):
        try:
            obj = json.loads(s)
            if isinstance(obj, dict):
                return obj
        except Exception:
            pass
    fences = list(_JSON_FENCE_RE.finditer(s))
    for m in reversed(fences):
        inner = str(m.group(1) or "").strip()
        if not inner or not inner.startswith("{"):
            continue
        try:
            obj = json.loads(inner)
            if isinstance(obj, dict):
                return obj
        except Exception:
            continue
    # Scan for a valid JSON object starting from '{' positions (preferring the last valid object)
    decoder = json.JSONDecoder()
    starts = [i for i, ch in enumerate(s) if ch == "{"]
    for idx in reversed(starts[-24:]):
        try:
            obj, end_idx = decoder.raw_decode(s, idx)
            if isinstance(obj, dict):
                trailing = s[end_idx:].strip()
                if not trailing or trailing.startswith("```"):
                    return obj
        except Exception:
            continue
    return None


def _try_parse_json_body(raw: Any) -> Any:
    """If `raw` is already a JSON container or a valid JSON string (raw/fenced), return the parsed object."""
    if isinstance(raw, (dict, list)):
        return raw
    s = str(raw or "").strip()
    if not s:
        return raw
    if (s.startswith("{") and s.endswith("}")) or (s.startswith("[") and s.endswith("]")):
        try:
            parsed = json.loads(s)
            if isinstance(parsed, (dict, list)):
                return parsed
        except Exception:
            pass
    fences = list(_JSON_FENCE_RE.finditer(s))
    if len(fences) == 1 and s == fences[0].group(0).strip():
        inner = str(fences[0].group(1) or "").strip()
        if (inner.startswith("{") and inner.endswith("}")) or (inner.startswith("[") and inner.endswith("]")):
            try:
                parsed = json.loads(inner)
                if isinstance(parsed, (dict, list)):
                    return parsed
            except Exception:
                pass
    return raw


def encode_internal_handoff(
    payload: dict[str, Any],
    protocol: str = DEFAULT_INTERNAL_PROTOCOL,
    *,
    source_node_type: str = "agent",
    target_node_type: str = "agent",
) -> str:
    """Serialize node-to-node handoff according to workflow `internal_protocol`.

    User-facing boundaries (`trigger` and `output`) ALWAYS preserve natural human language.
    Internal hops (`lead -> agent -> review -> build`) use `toon` (default), `compact_json`, or `standard`.
    """
    src_t = str(source_node_type or "").strip().lower()
    tgt_t = str(target_node_type or "").strip().lower()
    raw_body = payload.get("body") if payload.get("body") not in (None, "") else payload.get("summary")
    body = (
        json.dumps(raw_body, ensure_ascii=False, separators=(",", ":"))
        if isinstance(raw_body, (dict, list))
        else str(raw_body or "").strip()
    )
    if tgt_t in ("trigger", "output") or src_t == "trigger":
        return body

    proto = normalize_internal_protocol(protocol)
    meta_dict: dict[str, Any] = {}
    for k in ("src", "dst", "loop", "verdict", "files", "tests", "shots", "branch", "cwd", "body"):
        v = payload.get(k)
        if v not in (None, "", [], {}):
            meta_dict[k] = v
    for k, v in payload.items():
        if k not in meta_dict and v not in (None, "", [], {}):
            meta_dict[k] = v

    if proto == "toon":
        return "[PROTO=TOON]\n" + encode_toon(meta_dict)
    if proto == "compact_json":
        if "body" in meta_dict:
            meta_dict["body"] = _try_parse_json_body(meta_dict["body"])
        return "[PROTO=COMPACT_JSON]\n" + json.dumps(meta_dict, ensure_ascii=False, separators=(",", ":"))
    # standard readable format
    src = str(payload.get("src") or "").strip()
    title = str(payload.get("src_title") or src).strip()
    header = f"[{title} (`{src}`)]:\n" if src else ""
    return f"{header}{body}".strip()


# ---------------------------------------------------------------------------
# 6b. Static-First KV Prompt Cache Ordering
# ---------------------------------------------------------------------------
def assemble_static_first_prompt(
    static_blocks: list[tuple[str, str]],
    dynamic_blocks: list[tuple[str, str]],
) -> str:
    """Assemble prompt with ALL static blocks strictly FIRST and dynamic blocks strictly LAST.

    Keeping the static prefix byte-identical across runs/turns maximizes LLM KV prompt cache hit rate.
    """
    static_parts: list[str] = []
    for label, content in (static_blocks or []):
        c = str(content or "").strip()
        if not c:
            continue
        lbl = str(label or "").strip()
        static_parts.append(f"[{lbl}]\n{c}" if lbl else c)

    dynamic_parts: list[str] = []
    for label, content in (dynamic_blocks or []):
        c = str(content or "").strip()
        if not c:
            continue
        lbl = str(label or "").strip()
        dynamic_parts.append(f"[{lbl}]\n{c}" if lbl else c)

    static_section = "\n\n".join(static_parts)
    dynamic_section = "\n\n".join(dynamic_parts)
    if static_section and dynamic_section:
        return f"{static_section}{_KV_SPLIT_BOUNDARY}{dynamic_section}"
    return static_section or dynamic_section


def split_static_prefix_and_dynamic_suffix(prompt_text: str) -> tuple[str, str]:
    """Split an assembled Static-First prompt into `(static_prefix, dynamic_suffix)`."""
    s = str(prompt_text or "")
    if _KV_SPLIT_BOUNDARY in s:
        pre, post = s.split(_KV_SPLIT_BOUNDARY, 1)
        return pre, post
    return "", s


# ---------------------------------------------------------------------------
# 5a. Delta Diff Handoff (`loop >= 2`) & 5b. Rolling Context Compaction (`<= 500` tok)
# ---------------------------------------------------------------------------
def extract_changed_files_from_text(text: str, *, git_diff: str = "") -> list[str]:
    files: list[str] = []
    seen: set[str] = set()
    parsed_json = extract_compact_json_object(text)
    if isinstance(parsed_json, dict) and isinstance(parsed_json.get("files"), list):
        for item in parsed_json["files"]:
            t = str(item or "").strip().strip("`")
            if t and t.upper() != "NONE" and t not in seen:
                seen.add(t)
                files.append(t)
    for m in _FILES_CHANGED_RE.finditer(str(text or "")):
        raw_val = m.group(1).strip()
        if not raw_val or raw_val.upper() == "NONE":
            continue
        for tok in re.split(r"[;,]", raw_val):
            t = tok.strip().strip("`")
            if t and t.upper() != "NONE" and t not in seen:
                seen.add(t)
                files.append(t)
    for m in _DIFF_FILE_RE.finditer(str(git_diff or "")):
        t = m.group(1).strip()
        if t and t != "/dev/null" and t not in seen:
            seen.add(t)
            files.append(t)
    return files[:40]


def strip_passed_checklist_lines(text: str) -> str:
    """Remove repeated `[PASS]` / `[PASS_SUMMARY]` lines, retaining only `[FAIL]` and actionable items."""
    out_lines: list[str] = []
    for line in str(text or "").splitlines():
        if _PASS_LINE_RE.match(line):
            continue
        out_lines.append(line)
    return "\n".join(out_lines).strip()


def build_delta_diff_handoff(
    qa_feedback: str,
    *,
    loop_num: int,
    changed_files: list[str] | None = None,
    git_diff: str = "",
    remaining_checklist: str = "",
    protocol: str = DEFAULT_INTERNAL_PROTOCOL,
    max_diff_chars: int = 2400,
) -> str:
    """Build a compact loop >= 2 Delta Diff Handoff containing ONLY changed files, compact diff, and `[FAIL]` items."""
    files = list(changed_files or [])
    if not files:
        files = extract_changed_files_from_text(qa_feedback, git_diff=git_diff)
    clean_chk = strip_passed_checklist_lines(remaining_checklist)
    clean_fb = strip_passed_checklist_lines(qa_feedback)

    fail_lines: list[str] = []
    for src_txt in (clean_chk, clean_fb):
        for ln in src_txt.splitlines():
            s = ln.strip()
            if _FAIL_LINE_RE.match(s) and s not in fail_lines:
                fail_lines.append(s[:260])
    if not fail_lines and clean_fb:
        fail_lines = [ln.strip()[:260] for ln in clean_fb.splitlines() if ln.strip()][:12]

    diff_excerpt = str(git_diff or "").strip()
    if len(diff_excerpt) > max_diff_chars:
        diff_excerpt = diff_excerpt[:max_diff_chars].rstrip() + "\n... [diff truncated]"

    proto = normalize_internal_protocol(protocol)
    payload: dict[str, Any] = {
        "kind": "delta_diff_handoff",
        "loop": int(loop_num),
        "files": files[:24],
        "fail_items": fail_lines[:20],
    }
    if diff_excerpt:
        payload["diff"] = diff_excerpt

    if proto == "toon":
        lines = [
            "[DELTA_DIFF_HANDOFF · PROTO=TOON]",
            encode_toon(
                {
                    "loop": int(loop_num),
                    "files": files[:24] or ["NONE"],
                    "fail_count": len(fail_lines),
                }
            ),
        ]
        if fail_lines:
            lines.append("FAIL_ONLY:\n" + "\n".join(fail_lines[:20]))
        if diff_excerpt:
            lines.append("DIFF:\n" + diff_excerpt)
        return "\n".join(lines).strip()
    if proto == "compact_json":
        return "[DELTA_DIFF_HANDOFF · PROTO=COMPACT_JSON]\n" + json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    parts = [f"[DELTA_DIFF_HANDOFF · LOOP {int(loop_num)}]"]
    if files:
        parts.append("FILES_CHANGED: " + "; ".join(files[:24]))
    if fail_lines:
        parts.append("REMAINING_FAIL:\n" + "\n".join(fail_lines[:20]))
    if diff_excerpt:
        parts.append(f"DIFF:\n```diff\n{diff_excerpt}\n```")
    return "\n\n".join(parts).strip()


def extract_qa_learn_lines(text: str, *, max_items: int = 6) -> list[str]:
    """Extract and normalize all `QA_LEARN:` lines from full text without truncation by bullet caps."""
    raw = str(text or "")
    if not raw or "qa_learn" not in raw.lower():
        return []
    cap = max(1, int(max_items or 6))
    out: list[str] = []
    seen_norm: set[str] = set()
    for raw_ln in raw.splitlines():
        s = raw_ln.strip()
        if not s or s.startswith("```"):
            continue
        m = _QA_LEARN_LINE_RE.match(s)
        if not m:
            continue
        clean_rule = re.sub(r"\s+", " ", m.group(1)).strip().strip("*`_ ").strip()[:180]
        if not clean_rule:
            continue
        nk = re.sub(r"\W+", "", clean_rule.lower()) or clean_rule.lower()
        if nk in seen_norm:
            continue
        seen_norm.add(nk)
        out.append(f"QA_LEARN: {clean_rule}")
    return out[-cap:] if len(out) > cap else out


def compact_rolling_context(
    prior_context: str,
    latest_output: str,
    *,
    node_id: str = "",
    changed_files: list[str] | None = None,
    test_summary: str = "",
    verdict: str = "",
    qa_learn_rules: list[str] | None = None,
    max_tokens: int = DEFAULT_ROLLING_CONTEXT_MAX_TOKENS,
) -> str:
    """Compact node execution history into a bounded rolling context strictly `<= max_tokens` (~500 tokens)."""
    cap_tokens = max(64, int(max_tokens or DEFAULT_ROLLING_CONTEXT_MAX_TOKENS))
    max_chars = cap_tokens * 4

    latest = str(latest_output or "").strip()
    files = list(changed_files or [])
    if not files:
        files = extract_changed_files_from_text(latest)
    if not test_summary:
        m_t = _TESTS_RUN_RE.search(latest)
        if m_t:
            test_summary = m_t.group(1).strip()[:220]
    if not verdict:
        m_v = _VERDICT_RE.search(latest)
        if m_v:
            verdict = m_v.group(1).strip()[:80]

    # Always preserve `QA_LEARN:` lines across the full output & prior context (never lost to bullet limits)
    qa_learn_lines: list[str] = []
    qa_seen_norm: set[str] = set()

    def _add_qa_learn(raw_item: str) -> None:
        item = str(raw_item or "").strip()
        if not item:
            return
        m_q = _QA_LEARN_LINE_RE.match(item)
        body = m_q.group(1) if m_q else item
        clean_r = re.sub(r"\s+", " ", body).strip().strip("*`_ ").strip()[:180]
        if not clean_r:
            return
        nk = re.sub(r"\W+", "", clean_r.lower()) or clean_r.lower()
        if nk in qa_seen_norm:
            return
        qa_seen_norm.add(nk)
        qa_learn_lines.append(f"QA_LEARN: {clean_r}")

    for ql in extract_qa_learn_lines(latest, max_items=8):
        _add_qa_learn(ql)
    for qr in (qa_learn_rules or []):
        _add_qa_learn(qr)
    for ql in extract_qa_learn_lines(str(prior_context or ""), max_items=8):
        _add_qa_learn(ql)
    qa_learn_lines = qa_learn_lines[:6]

    # Collect key decisions / bullets from latest output (deduped)
    key_bullets: list[str] = []
    for raw_ln in latest.splitlines():
        s = raw_ln.strip()
        if not s or s.startswith("```"):
            continue
        if _QA_LEARN_LINE_RE.match(s):
            continue
        if s.startswith(("- ", "* ", "SUMMARY:", "FILES_CHANGED:", "TESTS_RUN:", "VERDICT:")) or _FAIL_LINE_RE.match(s):
            clean_s = re.sub(r"\s+", " ", s)[:180]
            if clean_s not in key_bullets:
                key_bullets.append(clean_s)
        if len(key_bullets) >= 8:
            break
    if not key_bullets and not qa_learn_lines and latest:
        snippet = re.sub(r"\s+", " ", latest)[:360]
        key_bullets.append(snippet)

    # Carry forward compact previous facts (oldest trimmed first)
    prev_lines: list[str] = []
    for ln in str(prior_context or "").splitlines():
        s = ln.strip()
        if not s or s.startswith("[ROLLING_CTX") or _QA_LEARN_LINE_RE.match(s):
            continue
        if s not in prev_lines and s not in key_bullets:
            prev_lines.append(s[:160])

    header = f"[ROLLING_CTX node={node_id or 'node'}]"
    qa_block = "\n".join(qa_learn_lines) if qa_learn_lines else ""

    def _assemble(
        *,
        inc_prior: bool = True,
        bullet_cap: int = 6,
        inc_tests: bool = True,
        file_cap: int = 16,
    ) -> str:
        parts: list[str] = [header]
        if files and file_cap > 0:
            parts.append("files=" + ";".join(files[:file_cap]))
        if verdict:
            parts.append("verdict=" + verdict)
        if inc_tests and test_summary:
            parts.append("tests=" + test_summary)
        if qa_block:
            parts.append(qa_block)
        if key_bullets and bullet_cap > 0:
            parts.append("latest:\n" + "\n".join(key_bullets[:bullet_cap]))
        if inc_prior and prev_lines:
            parts.append("prior:\n" + "\n".join(prev_lines[-4:]))
        return "\n".join(parts).strip()

    result = _assemble(inc_prior=True, bullet_cap=6, inc_tests=True, file_cap=16)
    # Strictly guarantee estimate_tokens(result) <= cap_tokens while protecting `QA_LEARN:` lines first
    if estimate_tokens(result) > cap_tokens:
        result = _assemble(inc_prior=False, bullet_cap=6, inc_tests=True, file_cap=16)
    if estimate_tokens(result) > cap_tokens and key_bullets:
        for b_cap in range(min(len(key_bullets), 5), -1, -1):
            result = _assemble(inc_prior=False, bullet_cap=b_cap, inc_tests=True, file_cap=16)
            if estimate_tokens(result) <= cap_tokens:
                break
    if estimate_tokens(result) > cap_tokens:
        result = _assemble(inc_prior=False, bullet_cap=0, inc_tests=False, file_cap=4)
    if estimate_tokens(result) > cap_tokens:
        result = _assemble(inc_prior=False, bullet_cap=0, inc_tests=False, file_cap=0)
    if estimate_tokens(result) > cap_tokens:
        result = result[: max(32, max_chars - 4)].rstrip()
        while estimate_tokens(result) > cap_tokens and len(result) > 16:
            result = result[:-8].rstrip()
    return result


# ---------------------------------------------------------------------------
# 4. Smart Model Tiering & Auto-Escalate
# ---------------------------------------------------------------------------
_KNOWN_ESCALATION_TOOL_IDS: frozenset[str] = frozenset({
    "agy_acp",
    "gemini_acp",
    "claude_acp",
    "codex_acp",
    "opencode_acp",
    "goose_acp",
    "auggie_acp",
    "antigravity_ide",
    "gemini_cli",
    "claude_cli",
    "codex_cli",
})
_ESCALATION_TOOL_PREFIX_RE = re.compile(r"^(?:native|local|api):[^/\s]+$", re.IGNORECASE)


def _is_escalation_tool_id(candidate: str) -> bool:
    c = str(candidate or "").strip()
    if not c:
        return False
    cl = c.lower()
    if cl in _KNOWN_ESCALATION_TOOL_IDS:
        return True
    if cl.endswith(("_acp", "_cli", "_ide")):
        return True
    if _ESCALATION_TOOL_PREFIX_RE.match(c):
        return True
    return False


def _split_escalation_spec(raw_spec: str) -> tuple[str, str]:
    """Split `'tool_id/model_id'` (including `'native:id/model'`, `'local:id/model'`, `'api:id/model'`, `'agy_acp/model'`) into `(tool_id, model_id)`.

    Preserves bare model IDs (including vendor-slashed model IDs like `'anthropic/claude-3.5-sonnet'`) as `('', model_id)`.
    """
    s = str(raw_spec or "").strip()
    if not s:
        return "", ""
    if "/" in s:
        head, tail = s.split("/", 1)
        h_clean = head.strip()
        t_clean = tail.strip()
        if _is_escalation_tool_id(h_clean):
            return h_clean, t_clean
    if _is_escalation_tool_id(s):
        return s, ""
    return "", s


def normalize_escalation_chain(raw: Any) -> list[dict[str, Any]]:
    """Normalize `escalation_chain` into a clean list of `{model_id, tool_id?, connector_id?}` dicts."""
    if not isinstance(raw, list):
        return []
    out: list[dict[str, Any]] = []
    for item in raw[:16]:
        if isinstance(item, str):
            tid, mid = _split_escalation_spec(item)
            cid = tid.split(":", 1)[1].strip() if tid.lower().startswith("api:") else ""
            if mid or tid or cid:
                out.append({"model_id": mid, "tool_id": tid, "connector_id": cid})
        elif isinstance(item, dict):
            mid = str(item.get("model_id") or item.get("model") or "").strip()
            raw_tid = str(item.get("tool_id") or "").strip()
            cid = str(item.get("connector_id") or "").strip()
            if raw_tid and not _is_escalation_tool_id(raw_tid):
                # Heal legacy/UI-split vendor/model entries such as {"tool_id": "anthropic", "model_id": "claude-3.5-sonnet"}
                if mid:
                    mid = f"{raw_tid}/{mid}"
                else:
                    mid = raw_tid
                tid = ""
            else:
                tid = raw_tid
            if not tid:
                prov_cand = str(item.get("provider") or "").strip()
                if _is_escalation_tool_id(prov_cand):
                    tid = prov_cand
            if not tid and mid:
                sp_tid, sp_mid = _split_escalation_spec(mid)
                if sp_tid:
                    tid, mid = sp_tid, sp_mid
            if cid and not tid:
                if cid.lower().startswith("api:"):
                    tid = cid
                    cid = cid.split(":", 1)[1].strip()
                else:
                    tid = f"api:{cid}"
            elif tid.lower().startswith("api:") and not cid:
                cid = tid.split(":", 1)[1].strip()
            if mid or tid or cid:
                out.append({"model_id": mid, "tool_id": tid, "connector_id": cid})
    return out


def resolve_escalated_model(
    node: dict[str, Any],
    wf: dict[str, Any],
    *,
    base_tool_id: str,
    base_model_id: str,
    loop_num: int,
) -> dict[str, Any]:
    """Resolve model tiering & Auto-Escalate cleanly.

    - Opt-in (`auto_escalate=False` by default) so it never burns extra quota unexpectedly.
    - Pure Deterministic Script Nodes (`tool_id == "script"`) NEVER escalate to an AI LLM.
    - On `loop_num <= 1` (fresh run / first pass): always uses base model.
    - When `auto_escalate=True` and `loop_num >= 2` and `escalation_chain` is configured:
      steps strictly through user-configured `escalation_chain` only (`idx = min(loop_num - 2, len(chain) - 1)`).
    - Never mutates the node's saved base model, so fresh runs always reset back to base model.
    """
    b_tid = str(base_tool_id or "").strip()
    node_tid = str(node.get("tool_id") or "").strip() if isinstance(node, dict) else ""
    if b_tid.lower() == SCRIPT_TOOL_ID or node_tid.lower() == SCRIPT_TOOL_ID:
        return {
            "tool_id": SCRIPT_TOOL_ID,
            "model_id": str(base_model_id or ""),
            "connector_id": "",
            "escalated": False,
            "step": 0,
            "chain_len": 0,
            "from_model": str(base_model_id or ""),
        }

    node_flag = node.get("auto_escalate") if isinstance(node, dict) else None
    wf_flag = bool(wf.get("auto_escalate", False)) if isinstance(wf, dict) else False
    enabled = wf_flag if node_flag is None else _parse_bool(node_flag, False)

    node_chain = normalize_escalation_chain(node.get("escalation_chain") if isinstance(node, dict) else [])
    wf_chain = normalize_escalation_chain(wf.get("escalation_chain") if isinstance(wf, dict) else [])
    chain = node_chain if node_chain else wf_chain

    if not enabled or not chain or int(loop_num) < 2:
        return {
            "tool_id": b_tid,
            "model_id": str(base_model_id or ""),
            "connector_id": b_tid.split(":", 1)[1].strip() if b_tid.lower().startswith("api:") else "",
            "escalated": False,
            "step": 0,
            "chain_len": len(chain),
            "from_model": str(base_model_id or ""),
        }

    idx = min(int(loop_num) - 2, len(chain) - 1)
    entry = chain[idx]
    entry_tid = str(entry.get("tool_id") or "").strip()
    entry_cid = str(entry.get("connector_id") or "").strip()
    if entry_tid.lower() == SCRIPT_TOOL_ID:
        entry_tid = ""
    if not entry_tid and entry_cid:
        entry_tid = entry_cid if entry_cid.lower().startswith("api:") else f"api:{entry_cid}"
    eff_tid = (entry_tid or b_tid).strip()
    eff_mid = str(entry.get("model_id") or base_model_id or "").strip()
    eff_cid = entry_cid or (eff_tid.split(":", 1)[1].strip() if eff_tid.lower().startswith("api:") else "")
    return {
        "tool_id": eff_tid,
        "model_id": eff_mid,
        "connector_id": eff_cid,
        "escalated": (eff_mid != str(base_model_id or "") or eff_tid != b_tid),
        "step": idx + 1,
        "chain_len": len(chain),
        "from_model": str(base_model_id or ""),
    }


def model_spec_targets_script(raw: Any) -> bool:
    """Return True if a model/tool spec string (e.g. `leader:script:x`, `script::x`, `script/x`) targets `script`."""
    s = str(raw or "").strip().lower()
    if not s:
        return False
    while s.startswith("leader:"):
        s = s[7:].strip()
    return s == SCRIPT_TOOL_ID or s.startswith((f"{SCRIPT_TOOL_ID}:", f"{SCRIPT_TOOL_ID}/"))


# ---------------------------------------------------------------------------
# 1. Pre-Flight Script Gate (`0` token, 2-5s deterministic QA pre-checks)
# ---------------------------------------------------------------------------
SAFE_PREFLIGHT_CHECK_TYPES: frozenset[str] = frozenset({"py_compile", "json_utf8", "json_syntax", "zero_pii"})


def has_shell_preflight_checks(raw: Any) -> bool:
    """Return True if `raw` contains any executable shell/command pre-flight check.

    Any string outside `py_compile`/`json_utf8`/`json_syntax`/`zero_pii`, any dict with a non-empty
    `command`/`cmd` field, or any dict whose `type`/`kind` is not in the safe built-in set returns True
    (even when `enabled=False`) so remote Team members cannot inject or stage shell commands onto the Leader.
    """
    if raw is None:
        return False
    items = raw if isinstance(raw, (list, tuple)) else ([raw] if isinstance(raw, (dict, str)) else [])
    for item in items:
        if isinstance(item, str):
            k = item.strip().lower()
            if k and k not in SAFE_PREFLIGHT_CHECK_TYPES:
                return True
        elif isinstance(item, dict):
            ctype = str(item.get("type") or item.get("kind") or "").strip().lower()
            cmd_val = str(item.get("command") or item.get("cmd") or "").strip()
            if cmd_val:
                return True
            if ctype and ctype not in SAFE_PREFLIGHT_CHECK_TYPES:
                return True
    return False


def payload_has_script_or_shell_exec(payload: Any, existing_node: dict[str, Any] | None = None) -> bool:
    """Return True if a node/workflow payload or existing node involves script or shell pre-flight execution."""
    if isinstance(existing_node, dict):
        if (
            str(existing_node.get("tool_id") or "").strip().lower() == SCRIPT_TOOL_ID
            or model_spec_targets_script(existing_node.get("model_id"))
            or has_shell_preflight_checks(existing_node.get("preflight_checks"))
        ):
            return True
    if not isinstance(payload, dict):
        return False
    if (
        str(payload.get("tool_id") or "").strip().lower() == SCRIPT_TOOL_ID
        or str(payload.get("override_tool_id") or "").strip().lower() == SCRIPT_TOOL_ID
        or model_spec_targets_script(payload.get("model_id"))
        or model_spec_targets_script(payload.get("model"))
        or model_spec_targets_script(payload.get("override_model_id"))
        or "script_command" in payload
        or "script_timeout_sec" in payload
    ):
        return True
    if "preflight_checks" in payload and has_shell_preflight_checks(payload.get("preflight_checks")):
        return True
    for chain_key in ("fallback_chain", "escalation_chain"):
        raw_chain = payload.get(chain_key)
        if isinstance(raw_chain, list):
            for ch_item in raw_chain:
                if isinstance(ch_item, str) and model_spec_targets_script(ch_item):
                    return True
                if isinstance(ch_item, dict):
                    if (
                        str(ch_item.get("tool_id") or "").strip().lower() == SCRIPT_TOOL_ID
                        or str(ch_item.get("provider") or "").strip().lower() == SCRIPT_TOOL_ID
                        or model_spec_targets_script(ch_item.get("model_id"))
                        or model_spec_targets_script(ch_item.get("model"))
                    ):
                        return True
    for nested_key in ("workflow", "node"):
        nested_obj = payload.get(nested_key)
        if isinstance(nested_obj, dict) and payload_has_script_or_shell_exec(nested_obj):
            return True
    raw_nodes = payload.get("nodes")
    if isinstance(raw_nodes, list):
        for nd in raw_nodes:
            if isinstance(nd, dict) and payload_has_script_or_shell_exec(nd):
                return True
    return False


def normalize_preflight_checks(raw: Any) -> list[dict[str, Any]]:
    """Normalize `preflight_checks` into structured check specs (default `[]`, disabled on legacy nodes)."""
    if not isinstance(raw, list):
        return []
    out: list[dict[str, Any]] = []
    for item in raw[:24]:
        if isinstance(item, str):
            k = item.strip().lower()
            if k in ("py_compile", "json_utf8", "json_syntax", "zero_pii"):
                out.append({"type": "json_utf8" if k == "json_syntax" else k, "enabled": True})
            elif k:
                out.append({"type": "command", "command": item.strip(), "timeout_sec": 15, "enabled": True})
        elif isinstance(item, dict):
            ctype = str(item.get("type") or item.get("kind") or "").strip().lower()
            if ctype == "json_syntax":
                ctype = "json_utf8"
            if ctype == "test":
                ctype = "command"
            if not ctype:
                if item.get("command"):
                    ctype = "command"
                else:
                    continue
            if ctype not in ("py_compile", "json_utf8", "zero_pii", "command"):
                continue
            raw_paths = item.get("paths")
            paths = [str(p).strip() for p in raw_paths if str(p).strip()][:100] if isinstance(raw_paths, list) else []
            raw_pats = item.get("patterns")
            patterns = [str(p) for p in raw_pats if str(p).strip()][:32] if isinstance(raw_pats, list) else []
            try:
                tsec = max(2, min(60, int(item.get("timeout_sec") or 15)))
            except (TypeError, ValueError):
                tsec = 15
            out.append(
                {
                    "type": ctype,
                    "enabled": _parse_bool(item.get("enabled"), True),
                    "paths": paths,
                    "command": str(item.get("command") or "").strip(),
                    "patterns": patterns,
                    "timeout_sec": tsec,
                    "label": str(item.get("label") or ctype).strip()[:64],
                }
            )
    return out


def _collect_target_files(
    cwd: str,
    explicit_paths: list[str],
    changed_files: list[str] | None,
    extensions: tuple[str, ...],
    max_files: int = 200,
) -> list[str]:
    base = os.path.abspath(cwd) if cwd and os.path.isdir(cwd) else os.getcwd()
    roots: list[str] = []
    if explicit_paths:
        roots = explicit_paths
    elif changed_files:
        for cf in changed_files:
            # Strip `:L10-L20` line suffix if present
            clean_p = re.sub(r":L?\d+(?:-L?\d+)?$", "", str(cf or "").strip())
            if clean_p:
                roots.append(clean_p)
    else:
        roots = ["."]

    collected: list[str] = []
    seen: set[str] = set()
    for r in roots:
        full = r if os.path.isabs(r) else os.path.join(base, r)
        full = os.path.abspath(full)
        if os.path.isfile(full):
            if (not extensions or full.lower().endswith(extensions)) and full not in seen:
                seen.add(full)
                collected.append(full)
        elif os.path.isdir(full):
            for dirpath, dirnames, filenames in os.walk(full):
                dirnames[:] = [d for d in dirnames if d not in _SKIP_SCAN_DIRS]
                for fn in sorted(filenames):
                    if extensions and not fn.lower().endswith(extensions):
                        continue
                    fp = os.path.join(dirpath, fn)
                    if fp not in seen:
                        seen.add(fp)
                        collected.append(fp)
                        if len(collected) >= max_files:
                            return collected
    return collected


def run_preflight_checks(
    checks: list[dict[str, Any]],
    cwd: str,
    *,
    changed_files: list[str] | None = None,
    cancel_evt: threading.Event | None = None,
    extra_pii_patterns: list[str] | None = None,
) -> dict[str, Any]:
    """Execute deterministic `0`-token Pre-Flight Gate checks prior to QA AI invocation."""
    norm = [c for c in normalize_preflight_checks(checks) if c.get("enabled", True)]
    if not norm:
        return {
            "ran": False,
            "passed": True,
            "checks_run": 0,
            "duration_sec": 0.0,
            "failures": [],
            "results": [],
            "verdict_text": "",
        }

    t0 = time.monotonic()
    eff_cwd = os.path.abspath(cwd) if (cwd and os.path.isdir(cwd)) else os.getcwd()
    failures: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []

    for chk in norm:
        if cancel_evt is not None and cancel_evt.is_set():
            raise InterruptedError("Pre-Flight Gate cancelled.")
        ctype = chk["type"]
        explicit_paths = list(chk.get("paths") or [])
        chk_fails: list[dict[str, Any]] = []

        if ctype == "py_compile":
            py_files = _collect_target_files(eff_cwd, explicit_paths, changed_files, (".py",))
            for fp in py_files:
                try:
                    py_compile.compile(fp, doraise=True)
                except py_compile.PyCompileError as exc:
                    rel = os.path.relpath(fp, eff_cwd).replace("\\", "/")
                    line_no = getattr(getattr(exc, "exc_value", None), "lineno", 0) or 0
                    chk_fails.append(
                        {
                            "check": "py_compile",
                            "file": rel,
                            "line": int(line_no),
                            "message": sanitize_text_zero_pii(str(exc), max_len=280),
                        }
                    )
            results.append({"type": "py_compile", "ok": not chk_fails, "files_checked": len(py_files), "failures": len(chk_fails)})

        elif ctype == "json_utf8":
            json_files = _collect_target_files(eff_cwd, explicit_paths, changed_files, (".json",))
            for fp in json_files:
                rel = os.path.relpath(fp, eff_cwd).replace("\\", "/")
                try:
                    with open(fp, "r", encoding="utf-8") as fh:
                        raw = fh.read()
                    json.loads(raw)
                except UnicodeDecodeError as ude:
                    chk_fails.append(
                        {
                            "check": "json_utf8",
                            "file": rel,
                            "line": 1,
                            "message": f"Invalid UTF-8 encoding: {ude}",
                        }
                    )
                except json.JSONDecodeError as jde:
                    chk_fails.append(
                        {
                            "check": "json_utf8",
                            "file": rel,
                            "line": int(jde.lineno or 1),
                            "message": f"JSON syntax error (col {jde.colno}): {jde.msg}",
                        }
                    )
                except Exception as exc:
                    chk_fails.append(
                        {
                            "check": "json_utf8",
                            "file": rel,
                            "line": 0,
                            "message": sanitize_text_zero_pii(str(exc), max_len=220),
                        }
                    )
            results.append({"type": "json_utf8", "ok": not chk_fails, "files_checked": len(json_files), "failures": len(chk_fails)})

        elif ctype == "zero_pii":
            scan_files = _collect_target_files(
                eff_cwd,
                explicit_paths,
                changed_files,
                (".py", ".js", ".ts", ".html", ".css", ".json", ".md", ".sh", ".ps1", ".yml", ".yaml"),
            )
            compiled: list[tuple[str, re.Pattern[str]]] = list(_DEFAULT_ZERO_PII_PATTERNS)
            for idx, pat in enumerate([*(chk.get("patterns") or []), *(extra_pii_patterns or [])]):
                try:
                    compiled.append((f"custom_{idx}", re.compile(str(pat), re.IGNORECASE)))
                except re.error:
                    continue
            for fp in scan_files:
                rel = os.path.relpath(fp, eff_cwd).replace("\\", "/")
                try:
                    if os.path.getsize(fp) > 2_000_000:
                        continue
                    with open(fp, "r", encoding="utf-8", errors="ignore") as f:
                        for lno, line in enumerate(f, start=1):
                            for pname, rx in compiled:
                                if rx.search(line):
                                    chk_fails.append(
                                        {
                                            "check": "zero_pii",
                                            "file": rel,
                                            "line": lno,
                                            "message": f"Zero-PII rule '{pname}' triggered at {rel}:{lno}",
                                        }
                                    )
                                    break
                            if len(chk_fails) >= 20:
                                break
                except Exception:
                    continue
                if len(chk_fails) >= 20:
                    break
            results.append({"type": "zero_pii", "ok": not chk_fails, "files_checked": len(scan_files), "failures": len(chk_fails)})

        elif ctype == "command":
            cmd_str = str(chk.get("command") or "").strip()
            if cmd_str:
                sc_res = execute_script_node(
                    cmd_str,
                    eff_cwd,
                    timeout_sec=float(chk.get("timeout_sec") or 15),
                    cancel_evt=cancel_evt,
                    raise_on_error=False,
                )
                if not sc_res.get("ok"):
                    err_snippet = (sc_res.get("stderr") or sc_res.get("stdout") or "Command failed").strip()[:280]
                    chk_fails.append(
                        {
                            "check": "command",
                            "file": cmd_str[:80],
                            "line": 0,
                            "message": f"exit_code={sc_res.get('exit_code')} — {err_snippet}",
                        }
                    )
                results.append(
                    {
                        "type": "command",
                        "ok": bool(sc_res.get("ok")),
                        "exit_code": int(sc_res.get("exit_code") or 0),
                        "failures": len(chk_fails),
                    }
                )

        failures.extend(chk_fails)

    dur = round(time.monotonic() - t0, 3)
    passed = len(failures) == 0
    verdict_text = ""
    if not passed:
        fail_lines = [
            f"- [FAIL] preflight({f['check']}) {f['file']}"
            + (f":L{f['line']}" if f.get("line") else "")
            + f": {f['message']}"
            for f in failures[:25]
        ]
        verdict_text = (
            f"=== PRE-FLIGHT SCRIPT GATE FAILED (0 AI tokens, {dur}s) ===\n"
            + "\n".join(fail_lines)
            + "\n\nVERDICT: NEEDS_FIX"
        )
    return {
        "ran": True,
        "passed": passed,
        "checks_run": len(results),
        "duration_sec": dur,
        "failures": failures,
        "results": results,
        "verdict_text": verdict_text,
    }


# ---------------------------------------------------------------------------
# 2. Pure Deterministic Script Node (`tool_id="script"`, `0` token)
# ---------------------------------------------------------------------------
def execute_script_node(
    command: str,
    cwd: str,
    *,
    timeout_sec: float = DEFAULT_SCRIPT_TIMEOUT_SEC,
    cancel_evt: threading.Event | None = None,
    env_extra: dict[str, str] | None = None,
    input_text: str = "",
    raise_on_error: bool = True,
) -> dict[str, Any]:
    """Execute a deterministic shell/Python script with 0 LLM tokens and immediate `cancel_evt` abort."""
    cmd = str(command or "").strip()
    if not cmd:
        raise ValueError("Script node requires a non-empty 'script_command'.")
    eff_cwd = os.path.abspath(cwd) if (cwd and os.path.isdir(cwd)) else os.getcwd()
    eff_timeout = max(1.0, min(3600.0, float(timeout_sec or DEFAULT_SCRIPT_TIMEOUT_SEC)))

    if cancel_evt is not None and cancel_evt.is_set():
        raise InterruptedError("Script node cancelled before start.")

    env = os.environ.copy()
    if isinstance(env_extra, dict):
        for k, v in env_extra.items():
            ks = str(k or "").strip()
            if ks:
                env[ks] = str(v)
    env.setdefault("PYTHONIOENCODING", "utf-8")
    if input_text:
        env["HEYDANI_SCRIPT_INPUT"] = str(input_text)[:8192]

    t0 = time.monotonic()
    popen_kwargs: dict[str, Any] = {
        "shell": True,
        "cwd": eff_cwd,
        "env": env,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
    }
    if os.name == "nt":
        popen_kwargs.update(_win_creation_kwargs())
    else:
        popen_kwargs["start_new_session"] = True

    proc = subprocess.Popen(cmd, **popen_kwargs)
    proc_guard = ProcessTreeGuard.attach(proc, kill_on_close=False, new_session=(os.name != "nt"))
    out_chunks: list[str] = []
    err_chunks: list[str] = []

    def _drain(stream: Any, target: list[str]) -> None:
        if stream is None:
            return
        try:
            data = stream.read()
            if data:
                target.append(data)
        except Exception:
            pass

    t_out = threading.Thread(target=_drain, args=(proc.stdout, out_chunks), daemon=True)
    t_err = threading.Thread(target=_drain, args=(proc.stderr, err_chunks), daemon=True)
    t_out.start()
    t_err.start()

    timed_out = False
    cancelled = False
    deadline = t0 + eff_timeout
    try:
        while proc.poll() is None:
            if cancel_evt is not None and cancel_evt.is_set():
                cancelled = True
                _kill_proc_tree_proto(proc, guard=proc_guard)
                break
            if time.monotonic() >= deadline:
                timed_out = True
                _kill_proc_tree_proto(proc, guard=proc_guard)
                break
            time.sleep(0.05)
    finally:
        t_out.join(timeout=2.0)
        t_err.join(timeout=2.0)
        try:
            proc.wait(timeout=1.5)
        except Exception:
            _kill_proc_tree_proto(proc, guard=proc_guard)
            try:
                proc.wait(timeout=1.0)
            except Exception:
                pass
        proc_guard.release()
        close_proc_pipes(proc)

    if cancelled:
        raise InterruptedError("Script node cancelled.")

    duration = round(time.monotonic() - t0, 3)
    exit_code = int(proc.returncode if proc.returncode is not None else (-1 if timed_out else 1))
    stdout_s = "".join(out_chunks)[:24000]
    stderr_s = "".join(err_chunks)[:8000]
    ok = (exit_code == 0) and (not timed_out)

    parsed_json: Any = None
    stripped_out = stdout_s.strip()
    if stripped_out.startswith(("{", "[")):
        try:
            parsed_json = json.loads(stripped_out)
        except Exception:
            parsed_json = None

    structured: dict[str, Any] = {
        "ok": ok,
        "exit_code": exit_code,
        "duration_sec": duration,
        "timed_out": timed_out,
        "cancelled": False,
        "tokens_used": 0,
    }
    if parsed_json is not None:
        structured["json"] = parsed_json

    if timed_out:
        summary_text = f"[SCRIPT TIMEOUT after {eff_timeout:.1f}s] exit_code={exit_code}\n{stderr_s or stdout_s}".strip()
    elif ok:
        summary_text = stripped_out if stripped_out else f"[SCRIPT OK] exit_code=0 ({duration}s)"
    else:
        summary_text = f"[SCRIPT FAILED] exit_code={exit_code} ({duration}s)\n{(stderr_s or stdout_s).strip()}".strip()

    result = {
        "ok": ok,
        "exit_code": exit_code,
        "duration_sec": duration,
        "stdout": stdout_s,
        "stderr": stderr_s,
        "timed_out": timed_out,
        "cancelled": False,
        "tokens_used": 0,
        "context_size": 0,
        "media": [],
        "structured": structured,
        "text": summary_text,
    }
    if raise_on_error and not ok:
        raise RuntimeError(sanitize_text_zero_pii(summary_text, max_len=400))
    return result


__all__ = [
    "COMPACT_JSON_INTERNAL_NODE_TYPES",
    "COMPACT_JSON_SCHEMAS",
    "DEFAULT_IDLE_REAP_SEC",
    "DEFAULT_INTERNAL_PROTOCOL",
    "DEFAULT_ROLLING_CONTEXT_MAX_TOKENS",
    "DEFAULT_SCRIPT_TIMEOUT_SEC",
    "INTERNAL_PROTOCOLS",
    "SAFE_PREFLIGHT_CHECK_TYPES",
    "SCRIPT_TOOL_ID",
    "assemble_static_first_prompt",
    "build_compact_json_output_instruction",
    "build_delta_diff_handoff",
    "compact_rolling_context",
    "decode_toon",
    "encode_internal_handoff",
    "encode_toon",
    "estimate_tokens",
    "execute_script_node",
    "extract_changed_files_from_text",
    "extract_compact_json_object",
    "extract_qa_learn_lines",
    "has_shell_preflight_checks",
    "model_spec_targets_script",
    "normalize_escalation_chain",
    "normalize_idle_reap_sec",
    "normalize_internal_protocol",
    "normalize_preflight_checks",
    "payload_has_script_or_shell_exec",
    "resolve_escalated_model",
    "run_preflight_checks",
    "split_static_prefix_and_dynamic_suffix",
    "strip_passed_checklist_lines",
]
