"""Hey Dani Core — Atomic Persistence, Workflow Normalization, Hot-Reload, Lane Cache & Notebooks (v1.1.44).

Manages:
- Atomic JSON reads/writes for `acp_workflows.json`, `acp_connectors.json`, and `acp_lane_cache.json`.
- External edit hot-reload (`reload_workflows_from_disk` / `maybe_reload_workflows`) preserving active runs.
- Node/edge/timer/fallback normalization (`normalize_workflow_dict` / `_normalize_loaded_workflow`).
- Scoped markdown notebooks (`acp_notebook`: list / read / save / compact).
- 100% Zero-PII, multi-OS (Windows / macOS / Linux).
"""

from __future__ import annotations

import collections
import copy
import hashlib
import json
import os
import re
import threading
import time
import uuid
from typing import Any

from .constants import (
    ACP_HANDOFF_MULTI_CAP,
    ACP_LANE_CACHE_MAX_CHARS,
    ACP_LANE_CONTRACT_MAX_CHARS,
    ACP_LANE_HANDOFF_ITEM_CHARS,
    ACP_LANE_INDEX_MAX_CHARS,
    NODE_TYPE_MAP,
    _extract_cooldown_sec_from_payload,
    _parse_bool,
    _safe_finite_coord,
    normalize_gate_mode,
)
from .llm_fallback import (
    DEFAULT_COOLDOWN_SEC,
    DEFAULT_MAX_TOOL_STEPS,
    normalize_fallback_entry,
)
from .protocol import (
    DEFAULT_IDLE_REAP_SEC,
    DEFAULT_INTERNAL_PROTOCOL,
    DEFAULT_SCRIPT_TIMEOUT_SEC,
    extract_compact_json_object,
    normalize_escalation_chain,
    normalize_idle_reap_sec,
    normalize_internal_protocol,
    normalize_preflight_checks,
)
from .security import SecretMaskingFilter
from .timers import _safe_timer_ts


def atomic_write_bytes(path: str, data: bytes) -> None:
    """Write bytes atomically via sibling `.tmp` file + `flush` + `os.fsync` + `os.replace`."""
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    tmp = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    try:
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except Exception:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except OSError:
            pass
        raise


def atomic_write_text(path: str, text: str) -> None:
    """Write UTF-8 text atomically via sibling `.tmp` file + `flush` + `os.fsync` + `os.replace`."""
    atomic_write_bytes(path, str(text or "").encode("utf-8"))


def atomic_write_json(path: str, payload: Any) -> bytes:
    """Serialize `payload` as UTF-8 JSON and durably replace `path`."""
    raw = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
    atomic_write_bytes(path, raw)
    return raw


def _count_workflow_nodes_in_payload(data: Any) -> int:
    if not isinstance(data, dict):
        return 0
    wfs = data.get("workflows")
    if not isinstance(wfs, dict):
        return 0
    total = 0
    for wf in wfs.values():
        if isinstance(wf, dict) and isinstance(wf.get("nodes"), list):
            total += sum(1 for n in wf["nodes"] if isinstance(n, dict))
    return total


def _inspect_workflows_file(path: str) -> tuple[bool, int, bytes]:
    """Validate a persisted workflows JSON file; returns `(is_valid, total_nodes, raw_bytes)`."""
    if not path or not os.path.isfile(path):
        return False, 0, b""
    try:
        with open(path, "rb") as fh:
            raw = fh.read()
        if not raw.strip():
            return False, 0, raw
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict) or not isinstance(data.get("workflows"), dict):
            return False, 0, raw
        return True, _count_workflow_nodes_in_payload(data), raw
    except Exception:
        return False, 0, b""


def reload_workflows_from_disk(manager: Any, force: bool = False) -> dict[str, Any]:
    """Module-level helper delegating workflow disk reload to an orchestrator instance."""
    return manager.reload_workflows_from_disk(force=force)


def _extract_qa_learn_rules(rev_txt: str) -> list[str]:
    """Extract and sanitize reusable `QA_LEARN:` rules without persisting immediately."""
    if not rev_txt:
        return []
    matches = re.findall(r"QA_LEARN[\s\*`_]*:[\s\*`_]*([^\r\n]+)", str(rev_txt), re.IGNORECASE)
    if not matches:
        return []
    emoji_re = re.compile(r"[\U00010000-\U0010FFFF]")
    out: list[str] = []
    seen_norm: set[str] = set()
    for raw_r in matches[:4]:
        clean_r = emoji_re.sub("", str(raw_r or "")).strip().strip("-•*` ").strip()
        clean_r = re.sub(r"\s+", " ", clean_r)[:180]
        if len(clean_r) < 12:
            continue
        nk = re.sub(r"\W+", "", clean_r.lower())
        if not nk or nk in seen_norm:
            continue
        seen_norm.add(nk)
        out.append(clean_r)
    return out


def _extract_qa_issue_checklist(review_text: str, max_chars: int = 2400) -> str:
    """Extract the locked Round-1 `[FAIL]` / defect checklist from a QA review report, excluding all `[PASS]` lines."""
    raw = str(review_text or "").strip()
    if not raw:
        return ""
    pass_line_re = re.compile(
        r"\[\s*PASS(?:ED)?\s*\]|^(?:[-*•+]|\d+[.)])\s*(?:PASS(?:ED)?|ĐẠT)\b",
        re.IGNORECASE,
    )
    fail_lines: list[str] = []
    for line in raw.splitlines():
        s = line.strip()
        if not s or pass_line_re.search(s):
            continue
        if re.search(r"\[\s*(?:FAIL(?:ED)?|ERROR|BLOCKER|CRITICAL)\s*\]", s, re.IGNORECASE) or re.match(
            r"^(?:[-*•+]|\d+[.)])\s*(?:FAIL(?:ED)?|LỖI|BUG|DEFECT|ERROR|CHƯA ĐẠT|REMAINING)\b",
            s,
            re.IGNORECASE,
        ):
            fail_lines.append(s)
    if fail_lines:
        joined = "\n".join(fail_lines)
        return joined[:max_chars]
    # Fallback: capture concise defect lines excluding VERDICT / QA_LEARN / REJECT_TARGETS / [PASS] boilerplate
    fallback_lines = [
        ln.strip()
        for ln in raw.splitlines()
        if ln.strip()
        and not re.match(r"^(?:VERDICT|KẾT\s*LUẬN|QA_LEARN|REJECT_TARGETS)\s*:", ln.strip(), re.IGNORECASE)
        and not pass_line_re.search(ln.strip())
    ]
    return "\n".join(fallback_lines[:24])[:max_chars]


def _compact_qa_remaining_issues(prev_checklist: str, latest_review_text: str, max_chars: int = 1800) -> str:
    """Fail-Only compaction for Round 2+: shrink remaining issues strictly to still-failing items and strip `[PASS]`."""
    raw_latest = str(latest_review_text or "").strip()
    pass_line_re = re.compile(
        r"\[\s*PASS(?:ED)?\s*\]|^(?:[-*•+]|\d+[.)])\s*(?:PASS(?:ED)?|ĐẠT)\b",
        re.IGNORECASE,
    )
    fail_line_re = re.compile(
        r"\[\s*(?:FAIL(?:ED)?|ERROR|BLOCKER|CRITICAL)\s*\]|^(?:[-*•+]|\d+[.)])\s*(?:FAIL(?:ED)?|LỖI|BUG|DEFECT|ERROR|CHƯA ĐẠT|REMAINING)\b",
        re.IGNORECASE,
    )
    if raw_latest:
        still_failing: list[str] = []
        seen: set[str] = set()
        for line in raw_latest.splitlines():
            s = line.strip()
            if not s or pass_line_re.search(s):
                continue
            if fail_line_re.search(s):
                key = re.sub(r"\s+", " ", s.lower())
                if key not in seen:
                    seen.add(key)
                    still_failing.append(s)
        if still_failing:
            return "\n".join(still_failing)[:max_chars]
    # Fallback: strip any [PASS] lines from latest checklist or previous checklist
    fallback_src = _extract_qa_issue_checklist(raw_latest, max_chars) if raw_latest else ""
    if not fallback_src and prev_checklist:
        kept = [ln.strip() for ln in str(prev_checklist).splitlines() if ln.strip() and not pass_line_re.search(ln.strip())]
        fallback_src = "\n".join(kept)
    return fallback_src[:max_chars]


def _compact_qa_feedback_fail_only(review_text: str, remaining_issues: str = "", max_chars: int = 2400) -> str:
    """Build compact Fail-Only QA feedback for rejected fixer nodes by stripping passed audit lines."""
    raw = str(review_text or "").strip()
    if not raw:
        return str(remaining_issues or "").strip()[:max_chars]
    pass_line_re = re.compile(
        r"\[\s*PASS(?:ED)?\s*\]|^(?:[-*•+]|\d+[.)])\s*(?:PASS(?:ED)?|ĐẠT)\b",
        re.IGNORECASE,
    )
    kept_lines: list[str] = []
    for line in raw.splitlines():
        s = line.strip()
        if not s:
            if kept_lines and kept_lines[-1] != "":
                kept_lines.append("")
            continue
        if pass_line_re.search(s):
            continue
        kept_lines.append(line.rstrip())
    compacted = "\n".join(kept_lines).strip()
    rem = str(remaining_issues or "").strip()
    if rem and rem not in compacted:
        compacted = f"=== DANH SÁCH LỖI CÒN LẠI (FAIL-ONLY) ===\n{rem}\n\n{compacted}".strip()
    if len(compacted) > max_chars:
        compacted = compacted[: max(200, max_chars - 36)].rstrip() + "\n... [cắt gọn QA FAIL-ONLY]"
    return compacted


def _relativize_paths_in_text(text: str, cwd: str) -> str:
    """Replace repeated absolute `cwd` path prefixes with compact relative paths to save tokens."""
    s = str(text or "")
    base = str(cwd or "").strip()
    if not s or not base:
        return s
    norm_abs = os.path.abspath(base).rstrip("\\/")
    if not norm_abs or len(norm_abs) < 3:
        return s
    fwd = norm_abs.replace("\\", "/")
    parts = [re.escape(p) for p in fwd.split("/") if p]
    if not parts:
        return s
    root_pat = (r"/" + r"[\\/]+".join(parts)) if fwd.startswith("/") else r"[\\/]+".join(parts)
    flags = re.IGNORECASE if (os.name == "nt" or bool(re.match(r"^[A-Za-z]:", fwd))) else 0
    pat = re.compile(
        r"(?:file:///)?" + root_pat + r"[\\/]+(?P<rel>[^\s\"'`<>()\[\],;]+)",
        flags,
    )
    out = pat.sub(lambda m: m.group("rel").replace("\\", "/"), s)
    bare_pat = re.compile(r"(?:file:///)?" + root_pat + r"[\\/]+", flags)
    out = bare_pat.sub("", out)
    return out


def _extract_compact_handoff(text: str, cap: int = ACP_HANDOFF_MULTI_CAP) -> str:
    """Extract structured `=== HANDOFF ===` block (preferring last occurrence) or smart head+tail summary within `cap` chars."""
    s = str(text or "").strip()
    if not s:
        return ""
    cap = max(200, int(cap))
    matches = list(re.finditer(r"(?im)^[ \t#*`>_-]*={2,}\s*HANDOFF\s*={2,}[ \t#*`_-]*$", s))
    if matches:
        block = s[matches[-1].start():].strip()
        if len(block) <= cap:
            return block
        return block[: max(120, cap - 36)].rstrip() + "\n... [cắt gọn HANDOFF]"
    if len(s) <= cap:
        return s
    head_n = max(120, int(cap * 0.55))
    tail_n = max(80, cap - head_n - 74)
    return (
        s[:head_n].rstrip()
        + "\n... [đã nén phần giữa để tiết kiệm token — đọc file thật khi cần] ...\n"
        + s[-tail_n:].lstrip()
    )


def _parse_reject_targets(text: str, valid_ids: set[str]) -> list[str]:
    """Parse targeted upstream node IDs from QA review output (empty = fallback to all active).

    Resolution order:
    1. Compact JSON review object (`reject_targets` and/or `fail[*].node|node_id|id|target` or node IDs in `fail` strings).
    2. Legacy/fallback `REJECT_TARGETS: id1, id2` directive.
    """
    if not text or not valid_ids:
        return []

    def _collect_tokens(raw_vals: Any, *, allow_all_in_tokens: bool) -> tuple[bool, list[str]]:
        out_c: list[str] = []
        seen_c: set[str] = set()
        items = raw_vals if isinstance(raw_vals, list) else [raw_vals]
        for item in items:
            if isinstance(item, dict):
                for key in ("node", "node_id", "target", "id"):
                    val = item.get(key)
                    if val in (None, ""):
                        continue
                    hit_all, sub_ids = _collect_tokens(val, allow_all_in_tokens=True)
                    if hit_all:
                        return True, []
                    for sid in sub_ids:
                        if sid not in seen_c:
                            seen_c.add(sid)
                            out_c.append(sid)
                continue
            s_val = str(item or "").strip()
            if not s_val:
                continue
            if s_val.upper() == "ALL":
                return True, []
            toks = re.findall(r"[A-Za-z0-9_-]+", s_val)
            if allow_all_in_tokens and any(t.upper() == "ALL" for t in toks):
                return True, []
            for tok in toks:
                if tok in valid_ids and tok not in seen_c:
                    seen_c.add(tok)
                    out_c.append(tok)
        return False, out_c

    parsed = extract_compact_json_object(text)
    if isinstance(parsed, dict):
        json_out: list[str] = []
        json_seen: set[str] = set()
        if "reject_targets" in parsed and parsed.get("reject_targets") not in (None, "", []):
            hit_all, rt_ids = _collect_tokens(parsed.get("reject_targets"), allow_all_in_tokens=True)
            if hit_all:
                return []
            for rid in rt_ids:
                if rid not in json_seen:
                    json_seen.add(rid)
                    json_out.append(rid)
        if "fail" in parsed and parsed.get("fail") not in (None, "", []):
            hit_all, fail_ids = _collect_tokens(parsed.get("fail"), allow_all_in_tokens=False)
            if hit_all:
                return []
            for fid in fail_ids:
                if fid not in json_seen:
                    json_seen.add(fid)
                    json_out.append(fid)
        if json_out:
            return json_out

    matches = re.findall(r"REJECT_TARGETS[\s\*`_]*:[\s\*`_]*([^\r\n]+)", str(text), re.IGNORECASE)
    if not matches:
        return []
    raw = matches[-1]
    tokens = re.findall(r"[A-Za-z0-9_-]+", raw)
    if any(t.upper() == "ALL" for t in tokens):
        return []
    seen: set[str] = set()
    out: list[str] = []
    for tok in tokens:
        if tok in valid_ids and tok not in seen:
            seen.add(tok)
            out.append(tok)
    return out


def _extract_lane_contract(text: str, cap: int = ACP_LANE_CONTRACT_MAX_CHARS) -> str:
    """Extract structured `=== LANE_CONTRACT ===` block from a Lead output (preferring last occurrence)."""
    s = str(text or "").strip()
    if not s:
        return ""
    cap = max(240, int(cap))
    matches = list(re.finditer(r"(?im)^[ \t#*`>_-]*={2,}\s*LANE_CONTRACT\s*={2,}[ \t#*`_-]*$", s))
    if matches:
        tail = s[matches[-1].end():].lstrip()
        stop_m = re.search(
            r"(?im)^(?:[ \t#*`>_-]*={2,}\s*[A-Z_]+\s*={2,}|[ \t#*`>_-]*ROUTE_CHILDREN\b|[ \t#*`>_-]*TOOLS_USED\b)",
            tail,
        )
        block = tail[: stop_m.start()].strip() if stop_m else tail.strip()
        if block:
            if len(block) <= cap:
                return block
            return block[: max(120, cap - 34)].rstrip() + "\n... [cắt gọn CONTRACT]"
    cleaned = re.sub(r"(?im)^[^\r\n]*ROUTE_CHILDREN[^\r\n]*$", "", s).strip()
    return _extract_compact_handoff(cleaned, min(cap, 720))


class LaneCacheManager:
    """3-Tier Shared Lane Context Cache:
    Tier 1: 0-token Python repo/symbol/version indexer with live per-file mtime cache.
    Tier 2: Lead-authored shared interface contract (`=== LANE_CONTRACT ===`) persisted on disk.
    Tier 3: Live sibling handoff ledger so downstream Specialists & QA skip redundant repo scans.
    """

    _SKIP_DIRS = frozenset({
        ".git", ".hg", ".svn", "node_modules", "build", ".gradle", "__pycache__",
        "dist", "qa_screenshots", "runtime", "venv", ".venv", "DerivedData", "Pods",
        "target", "bin", "obj", ".idea", ".vscode", "out", "captures", "acp_media",
        "mobile_dist", "mobile_videos", ".pytest_cache", ".mypy_cache",
    })
    _CODE_EXTS = frozenset({".py", ".kt", ".swift", ".go", ".html", ".js", ".ts", ".kts"})
    _KEY_META_NAMES = frozenset({
        "hashes.json", "changelog.json", "project.yml", "androidmanifest.xml",
        "info.plist", "package.json", "build.gradle", "build.gradle.kts", "strings.xml",
    })
    _VER_RE = re.compile(
        r"""(?:DAEMON_VERSION|APP_VERSION|ACP_VERSION|HUD_VERSION|asset_version|versionName|versionCode|MARKETING_VERSION|CURRENT_PROJECT_VERSION)\s*[:=]\s*["']?([A-Za-z0-9._-]+)["']?"""
    )
    _SYM_RE = re.compile(
        r"""^(?:@app\.(?:get|post|put|delete)\(\s*["']([^"']+)["']|class\s+([A-Za-z_][A-Za-z0-9_]*)|def\s+([A-Za-z_][A-Za-z0-9_]*)|fun\s+([A-Za-z_][A-Za-z0-9_]*)|func\s+(?:\([^)]*\)\s*)?([A-Za-z_][A-Za-z0-9_]*)|struct\s+([A-Za-z_][A-Za-z0-9_]*)|(?:export\s+)?function\s+([A-Za-z_][A-Za-z0-9_]*))"""
    )

    def __init__(self, store_path: str) -> None:
        self._store_path = store_path
        self._lock = threading.RLock()
        self._file_index_cache: dict[str, tuple[float, int, str]] = {}
        self._data: dict[str, Any] = {"schema_version": 1, "lanes": {}}
        self._load()

    def _load(self) -> None:
        try:
            if os.path.isfile(self._store_path):
                with open(self._store_path, "r", encoding="utf-8") as f:
                    raw = json.load(f)
                if isinstance(raw, dict) and isinstance(raw.get("lanes"), dict):
                    self._data = {"schema_version": 1, "lanes": raw["lanes"]}
        except Exception:
            self._data = {"schema_version": 1, "lanes": {}}

    def _save_locked(self) -> None:
        try:
            os.makedirs(os.path.dirname(self._store_path), exist_ok=True)
            tmp = self._store_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self._data, f, ensure_ascii=False, indent=2)
            os.replace(tmp, self._store_path)
        except Exception:
            pass

    def lane_count(self) -> int:
        with self._lock:
            return len(self._data.get("lanes") or {})

    def resolve_lane_id(self, wf: dict[str, Any], node_id: str, eff_cwd: str = "") -> str:
        """Trace upstream forward edges to find the owning `lead` node ID; fallback to deterministic cwd lane hash."""
        nodes = {n["id"]: n for n in (wf.get("nodes") or []) if isinstance(n, dict) and n.get("id")}
        cur = nodes.get(node_id)
        if cur and cur.get("type") == "lead":
            return node_id
        rev_adj: dict[str, list[str]] = collections.defaultdict(list)
        for e in wf.get("edges") or []:
            if e.get("from_port") == "reject":
                continue
            src = e.get("from_node")
            dst = e.get("to_node")
            if src and dst:
                rev_adj[dst].append(src)
        visited: set[str] = {node_id}
        q = collections.deque([node_id])
        while q:
            nid = q.popleft()
            for p_id in rev_adj.get(nid) or []:
                if p_id in visited:
                    continue
                visited.add(p_id)
                pn = nodes.get(p_id)
                if not pn or pn.get("type") == "trigger":
                    continue
                if pn.get("type") == "lead":
                    return p_id
                q.append(p_id)
        norm_cwd = os.path.normcase(os.path.abspath(eff_cwd or "."))
        return "lane_" + hashlib.sha1(norm_cwd.encode("utf-8", errors="ignore")).hexdigest()[:8]

    def _summarize_single_file(self, abs_path: str, rel_path: str) -> str:
        try:
            st = os.stat(abs_path)
            if st.st_size <= 0 or st.st_size > 2_500_000:
                return ""
            sig_m, sig_s = st.st_mtime, st.st_size
            with self._lock:
                cached = self._file_index_cache.get(abs_path)
                if cached and cached[0] == sig_m and cached[1] == sig_s:
                    return cached[2]
            with open(abs_path, "r", encoding="utf-8", errors="replace") as f:
                lines = f.readlines()
            n_lines = len(lines)
            vers: list[str] = []
            syms: list[str] = []
            for idx, ln in enumerate(lines, 1):
                s = ln.strip()
                if not s:
                    continue
                if len(vers) < 2:
                    vm = self._VER_RE.search(s)
                    if vm:
                        vers.append(f"L{idx} {vm.group(0)[:42]}")
                if len(syms) < 4:
                    sm = self._SYM_RE.match(s)
                    if sm:
                        tok = next((g for g in sm.groups() if g), "")
                        if tok and not tok.startswith("__"):
                            syms.append(f"L{idx}:{tok[:32]}")
            highlights = [*vers, *syms][:4]
            summary = f"{rel_path} ({n_lines}L)" + (": " + ", ".join(highlights) if highlights else "")
            with self._lock:
                self._file_index_cache[abs_path] = (sig_m, sig_s, summary)
            return summary
        except Exception:
            return ""

    def build_repo_symbol_index(self, cwd: str, max_chars: int = ACP_LANE_INDEX_MAX_CHARS) -> str:
        """Tier 1: Fast 0-token Python repo/symbol/version map with per-file mtime invalidation."""
        if not cwd or not os.path.isdir(cwd):
            return ""
        candidates: list[tuple[int, float, str, str]] = []
        base_depth = cwd.rstrip("\\/").count(os.sep)
        try:
            for root, dirs, files in os.walk(cwd):
                depth = root.rstrip("\\/").count(os.sep) - base_depth
                dirs[:] = [d for d in dirs if d not in self._SKIP_DIRS and not d.startswith(".")]
                if depth >= 4:
                    dirs[:] = []
                for fn in files:
                    low = fn.lower()
                    if low.endswith((".min.js", ".min.css", ".pb.go", ".lock")) or low == "package-lock.json":
                        continue
                    ext = os.path.splitext(low)[1]
                    if ext not in self._CODE_EXTS and low not in self._KEY_META_NAMES:
                        continue
                    abs_p = os.path.join(root, fn)
                    rel_p = os.path.relpath(abs_p, cwd).replace("\\", "/")
                    try:
                        st = os.stat(abs_p)
                        if st.st_size > 2_500_000:
                            continue
                        candidates.append((depth, -st.st_mtime, rel_p, abs_p))
                    except Exception:
                        continue
                if len(candidates) >= 120:
                    break
        except Exception:
            return ""
        if not candidates:
            return ""
        candidates.sort(key=lambda x: (x[0], x[1]))
        out_lines: list[str] = []
        total_len = 0
        for _, _, rel_p, abs_p in candidates[:40]:
            ln = self._summarize_single_file(abs_p, rel_p)
            if not ln:
                continue
            if total_len + len(ln) + 3 > max_chars:
                break
            out_lines.append("- " + ln)
            total_len += len(ln) + 3
        return "\n".join(out_lines)

    def set_lane_contract(
        self,
        lane_id: str,
        cwd: str,
        raw_lead_output: str,
        clear_handoffs: bool = False,
    ) -> str:
        """Tier 2: Store Lead-authored shared interface contract (relative paths) for all downstream nodes in this lane."""
        lid = str(lane_id or "").strip()
        if not lid:
            return ""
        contract = _extract_lane_contract(raw_lead_output, ACP_LANE_CONTRACT_MAX_CHARS)
        contract = _relativize_paths_in_text(contract, cwd)
        if not contract:
            return ""
        with self._lock:
            lanes = self._data.setdefault("lanes", {})
            entry = lanes.setdefault(lid, {"cwd": cwd, "contract": "", "contract_ts": 0.0, "handoffs": {}})
            entry["cwd"] = cwd or entry.get("cwd", "")
            entry["contract"] = contract
            entry["contract_ts"] = round(time.time(), 3)
            if clear_handoffs:
                entry["handoffs"] = {}
            self._save_locked()
        return contract

    def record_node_handoff(
        self,
        lane_id: str,
        cwd: str,
        node_id: str,
        node_title: str,
        raw_output: str,
    ) -> None:
        """Tier 3: Record compact node handoff (with relative paths) in the lane's live ledger."""
        lid = str(lane_id or "").strip()
        nid = str(node_id or "").strip()
        if not lid or not nid or not raw_output:
            return
        compact = _extract_compact_handoff(raw_output, ACP_LANE_HANDOFF_ITEM_CHARS)
        compact = _relativize_paths_in_text(compact, cwd)
        if not compact:
            return
        with self._lock:
            lanes = self._data.setdefault("lanes", {})
            entry = lanes.setdefault(lid, {"cwd": cwd, "contract": "", "contract_ts": 0.0, "handoffs": {}})
            entry["cwd"] = cwd or entry.get("cwd", "")
            ho_map = entry.setdefault("handoffs", {})
            ho_map[nid] = {
                "title": str(node_title or nid)[:60],
                "summary": compact,
                "ts": round(time.time(), 3),
            }
            if len(ho_map) > 8:
                oldest = sorted(ho_map.items(), key=lambda kv: float(kv[1].get("ts") or 0.0))[:-8]
                for k_old, _ in oldest:
                    ho_map.pop(k_old, None)
            self._save_locked()

    def render_shared_prefix(
        self,
        lane_id: str,
        cwd: str,
        include_contract: bool = True,
        include_handoffs: bool = True,
        exclude_node_id: str = "",
        max_chars: int = ACP_LANE_CACHE_MAX_CHARS,
    ) -> str:
        """Render stable prefix `[SHARED LANE CACHE]` with `ROOT: <cwd>` and compact relative paths."""
        lid = str(lane_id or "").strip()
        eff_cwd = str(cwd or "").strip()
        repo_idx = self.build_repo_symbol_index(eff_cwd, ACP_LANE_INDEX_MAX_CHARS)
        contract = ""
        handoff_lines: list[str] = []
        with self._lock:
            entry = (self._data.get("lanes") or {}).get(lid) or {}
            if not eff_cwd:
                eff_cwd = str(entry.get("cwd") or "").strip()
            if include_contract:
                contract = _relativize_paths_in_text(str(entry.get("contract") or "").strip(), eff_cwd)
            if include_handoffs:
                ho_map = entry.get("handoffs") or {}
                for h_nid, h_obj in sorted(ho_map.items(), key=lambda kv: float((kv[1] or {}).get("ts") or 0.0)):
                    if h_nid == exclude_node_id or not isinstance(h_obj, dict):
                        continue
                    hs = _relativize_paths_in_text(str(h_obj.get("summary") or "").strip(), eff_cwd)
                    if hs:
                        handoff_lines.append(f"[{h_obj.get('title', h_nid)} (`{h_nid}`)]: {hs}")
        parts: list[str] = []
        if repo_idx:
            parts.append("1) BẢN ĐỒ MÃ NGUỒN & SỐ DÒNG MỚI NHẤT (0-TOKEN, ĐƯỜNG DẪN TƯƠNG ĐỐI TỪ ROOT):\n" + repo_idx)
        if contract:
            parts.append("2) HỢP ĐỒNG GIAO DIỆN DÙNG CHUNG CỦA NHÁNH (LEAD CONTRACT):\n" + contract)
        if handoff_lines:
            parts.append("3) SỔ TAY THAY ĐỔI GẦN NHẤT TRONG NHÁNH:\n" + "\n".join(handoff_lines[-4:]))
        if not parts:
            return ""
        body = "\n\n".join(parts)
        root_display = os.path.abspath(eff_cwd).replace("\\", "/") if eff_cwd else ""
        root_line = f"ROOT: {root_display}\n" if root_display else ""
        header = (
            f"[SHARED LANE CACHE · {lid}]\n"
            f"{root_line}"
            "(Mọi tệp bên dưới đều dùng đường dẫn tương đối tính từ `ROOT` để tiết kiệm token; "
            "khi gọi tool cần đường dẫn tuyệt đối chỉ cần ghép `ROOT/<rel_path>`, trong `FILES_CHANGED` và báo cáo luôn ghi đường dẫn tương đối gọn.)\n"
        )
        footer = "\n[/SHARED LANE CACHE]"
        avail = max(300, int(max_chars) - len(header) - len(footer))
        if len(body) > avail:
            body = body[: max(200, avail - 28)].rstrip() + "\n... [cắt gọn CACHE]"
        return header + body + footer



class AcpStorageMixin:
    """Mixin implementing atomic workflows/connectors storage, disk hot-reload, normalization & notebooks."""

    def hot_reload_all(self, force: bool = True) -> dict[str, Any]:
        """Hot-reload workflows, fallback config, and LLM runner configs from disk without blocking or dropping active runs/sessions."""
        wf_res = self.maybe_reload_workflows(force=bool(force))
        fb_snap = self._fallback_mgr.reload_from_disk()
        llm_snap = self._llm_mgr.reload_from_disk()
        with self._lock:
            self._sync_llm_tools_in_cache_locked()
            if self._tools_cache:
                self._tools_cache_ts = time.monotonic()
            active_run_count = len(self._active_runs_by_id) if self._active_runs_by_id else len(self._active_runs)
            active_wf_id = self._active_workflow_id
            direct_sess_id = self._active_direct_session_id
        # Non-blocking background refresh so hot-reload POST and immediate GET /api/acp/state never stall on CLI PATH probes
        threading.Thread(target=self._refresh_tools_bg, daemon=True, name="acp-hotreload-tools").start()
        self._bump()
        return {
            "ok": True,
            "reloaded": True,
            "session_preserved": True,
            "seq": self._seq,
            "active_workflow_id": active_wf_id,
            "active_direct_session_id": direct_sess_id,
            "active_run_count": int(active_run_count),
            "workflows_reload": wf_res,
            "config_revision": self.compute_config_revision(),
            "fallback": fb_snap,
            "fallback_config": fb_snap,
            "llm_runners": llm_snap,
        }

    def compute_config_revision(self) -> str:
        fb_rev = self._fallback_mgr.compute_revision()
        llm_rev = self._llm_mgr.compute_revision()
        raw = f"{fb_rev}:{llm_rev}:{self._workflows_reloaded_ts}:{self._seq}".encode("utf-8")
        return hashlib.sha256(raw).hexdigest()[:16]

    def _workflows_watch_loop(self) -> None:
        while not self._watch_stop_evt.wait(self._watch_interval_sec):
            try:
                self.maybe_reload_workflows(force=False)
            except Exception:
                pass

    def export_active_workflow_graph(self, workflow_id: str = "") -> dict[str, Any]:
        self.maybe_reload_workflows()
        with self._lock:
            wf = self._active_wf(str(workflow_id or "").strip())
            return {
                "workflow_id": str(wf.get("id") or ""),
                "name": str(wf.get("name") or ""),
                "preflight_checks": copy.deepcopy(wf.get("preflight_checks") or []),
                "nodes": copy.deepcopy(wf.get("nodes") or []),
                "edges": copy.deepcopy(wf.get("edges") or []),
            }

    def export_workflow_branches(self, workflow_id: str = "", mask_secrets: bool = False) -> dict[str, Any]:
        """Return dynamic workflow branch tree for Team RBAC selector (`GET /api/workflow/branches`)."""
        self.maybe_reload_workflows()
        with self._lock:
            wid = str(workflow_id or "").strip()
            wf = self._workflows.get(wid) if (wid and wid in self._workflows) else self._active_wf()
            nodes = copy.deepcopy(wf.get("nodes") or [])
            edges = copy.deepcopy(wf.get("edges") or [])
            wf_id = str(wf.get("id") or "")
            wf_name = str(wf.get("name") or "")
            if mask_secrets:
                wf_name = SecretMaskingFilter.mask_text(wf_name, mask_paths=True)

        by_id: dict[str, dict[str, Any]] = {}
        order_key: dict[str, tuple[float, float, str]] = {}
        for n in nodes:
            if not isinstance(n, dict):
                continue
            nid = str(n.get("id") or "").strip()
            if not nid:
                continue
            by_id[nid] = n
            order_key[nid] = (float(n.get("y") or 0.0), float(n.get("x") or 0.0), nid)

        adj: dict[str, list[str]] = {nid: [] for nid in by_id}
        for e in edges:
            if not isinstance(e, dict):
                continue
            if str(e.get("from_port") or "").strip().lower() == "reject":
                continue
            u = str(e.get("from_node") or "").strip()
            v = str(e.get("to_node") or "").strip()
            if not u or not v or u == v or u not in by_id or v not in by_id:
                continue
            if v not in adj[u]:
                adj[u].append(v)

        for u in adj:
            adj[u].sort(key=lambda nid: order_key.get(nid, (0.0, 0.0, nid)))

        trigger_ids = [
            nid for nid, n in by_id.items()
            if str(n.get("type") or "").strip().lower() == "trigger"
        ]
        trigger_set = set(trigger_ids)
        non_trigger_ids = sorted(
            [nid for nid in by_id if nid not in trigger_set],
            key=lambda nid: order_key.get(nid, (0.0, 0.0, nid)),
        )

        non_trigger_in_deg: dict[str, int] = {nid: 0 for nid in non_trigger_ids}
        for u in non_trigger_ids:
            for v in adj.get(u, []):
                if v in non_trigger_in_deg:
                    non_trigger_in_deg[v] += 1

        root_ids: list[str] = []
        seen_roots: set[str] = set()
        for tid in sorted(trigger_ids, key=lambda nid: order_key.get(nid, (0.0, 0.0, nid))):
            for v in adj.get(tid, []):
                if v not in trigger_set and v not in seen_roots:
                    seen_roots.add(v)
                    root_ids.append(v)
        for nid in non_trigger_ids:
            if non_trigger_in_deg.get(nid, 0) == 0 and nid not in seen_roots:
                seen_roots.add(nid)
                root_ids.append(nid)
        root_ids.sort(key=lambda nid: order_key.get(nid, (0.0, 0.0, nid)))

        if not root_ids and trigger_ids:
            root_ids = sorted(trigger_ids, key=lambda nid: order_key.get(nid, (0.0, 0.0, nid)))

        visited: set[str] = set()

        def _build_node(nid: str, path_set: set[str]) -> dict[str, Any]:
            n = by_id[nid]
            visited.add(nid)
            children_out: list[dict[str, Any]] = []
            next_path = path_set | {nid}
            for child_id in adj.get(nid, []):
                if child_id in trigger_set or child_id in next_path or child_id in visited:
                    continue
                children_out.append(_build_node(child_id, next_path))
            raw_name = str(n.get("title") or nid).strip()
            safe_name = SecretMaskingFilter.mask_text(raw_name, mask_paths=True) if mask_secrets else raw_name
            return {
                "id": nid,
                "name": safe_name,
                "type": str(n.get("type") or "agent").strip(),
                "branch_tag": str(n.get("branch_tag") or "").strip(),
                "group_id": str(n.get("group_id") or "").strip()[:48] or None,
                "enabled": bool(n.get("enabled", True)),
                "children": children_out,
            }

        branches: list[dict[str, Any]] = []
        for rid in root_ids:
            if rid not in visited:
                branches.append(_build_node(rid, set()))

        for nid in non_trigger_ids:
            if nid not in visited:
                branches.append(_build_node(nid, set()))

        branch_tags = sorted(
            {
                str(n.get("branch_tag") or "").strip()
                for n in by_id.values()
                if str(n.get("branch_tag") or "").strip()
            }
        )
        return {
            "ok": True,
            "workflow_id": wf_id,
            "workflow_name": wf_name,
            "branches": branches,
            "branch_tags": branch_tags,
        }

    def restore_workflow_graph(
        self,
        workflow_id: str,
        nodes: list[dict[str, Any]],
        edges: list[dict[str, Any]],
        name: str = "",
    ) -> dict[str, Any]:
        with self._lock:
            wid = str(workflow_id or self._active_workflow_id).strip()
            wf = self._workflows.get(wid) or self._active_wf()
            wid = str(wf["id"])
            self._save_graph_snapshot_locked(wf, label="pre_team_rollback")
            wf["nodes"] = copy.deepcopy(nodes or [])
            wf["edges"] = copy.deepcopy(edges or [])
            if name:
                wf["name"] = str(name)
            wf["updated_ts"] = round(time.time(), 3)
            self._save_workflows()
        self._bump()
        return {"ok": True, "workflow_id": wid, "state": self.snapshot()}

    def _load_connectors(self) -> None:
        if os.path.isfile(self._connectors_path):
            try:
                data = json.loads(open(self._connectors_path, "r", encoding="utf-8").read())
                if isinstance(data, dict):
                    gk = str(data.get("gemini_api_key") or "").strip()
                    if gk:
                        self._gemini_api_key = gk
                    items = data.get("items")
                    if isinstance(items, list):
                        self._connectors = [
                            dict(c) for c in items
                            if isinstance(c, dict) and c.get("id")
                        ]
            except Exception as exc:
                print(f"[HeyDaniACP] load connectors warn: {exc}", flush=True)

    def _save_connectors(self) -> None:
        try:
            atomic_write_json(
                self._connectors_path,
                {"gemini_api_key": self._gemini_api_key, "items": self._connectors},
            )
        except Exception as exc:
            print(f"[HeyDaniACP] save connectors warn: {exc}", flush=True)

    def _normalize_loaded_workflow(
        self,
        wf: dict[str, Any],
        max_msg_id: int,
        live_nodes_by_id: dict[str, dict[str, Any]] | None = None,
    ) -> int:
        wid = str(wf.get("id") or "").strip() or ("wf_" + uuid.uuid4().hex[:8])
        wf["id"] = wid
        wf["name"] = str(wf.get("name") or wid).strip()[:120] or wid
        wf.setdefault("auto_approve", False)
        wf.setdefault("token_saver_mode", False)
        wf.setdefault("max_loops_user_override", False)
        wf["pure_orchestrator"] = False
        wf.setdefault("last_task_brief", "")
        wf["auto_fallback"] = _parse_bool(wf.get("auto_fallback"), True)
        try:
            has_wf_cd, wf_cd_val = _extract_cooldown_sec_from_payload(wf, allow_zero=False)
            wf["cooldown_sec"] = wf_cd_val if has_wf_cd else DEFAULT_COOLDOWN_SEC
        except Exception:
            wf["cooldown_sec"] = DEFAULT_COOLDOWN_SEC
        wf["fallback_cooldown_sec"] = int(wf["cooldown_sec"])
        wf_fb_raw = wf.get("fallback_chain")
        wf_fb_clean: list[dict[str, Any]] = []
        if isinstance(wf_fb_raw, list):
            for _idx, _item in enumerate(wf_fb_raw[:32]):
                try:
                    wf_fb_clean.append(normalize_fallback_entry(_item, _idx))
                except Exception:
                    continue
        wf["fallback_chain"] = wf_fb_clean
        wf["internal_protocol"] = normalize_internal_protocol(wf.get("internal_protocol"), DEFAULT_INTERNAL_PROTOCOL)
        wf["idle_reap_sec"] = normalize_idle_reap_sec(wf.get("idle_reap_sec"), DEFAULT_IDLE_REAP_SEC)
        wf["auto_escalate"] = _parse_bool(wf.get("auto_escalate"), False)
        wf["escalation_chain"] = normalize_escalation_chain(wf.get("escalation_chain"))
        wf["preflight_checks"] = normalize_preflight_checks(wf.get("preflight_checks"))
        try:
            wf["max_loops"] = max(1, int(wf.get("max_loops") or 3))
        except Exception:
            wf["max_loops"] = 3

        def _safe_int(val: Any, default: int = 0) -> int:
            try:
                return int(val) if val is not None else default
            except Exception:
                return default

        raw_nodes = wf.get("nodes")
        if not isinstance(raw_nodes, list):
            raw_nodes = []
        clean_nodes: list[dict[str, Any]] = []
        seen_node_ids: set[str] = set()
        for n in raw_nodes:
            if not isinstance(n, dict):
                continue
            raw_nid = str(n.get("id") or n.get("node_id") or n.get("ref") or "").strip()
            raw_type = str(n.get("type") or "").strip().lower()
            raw_title = str(n.get("title") or n.get("name") or "").strip()
            if (
                not raw_nid
                and not raw_type
                and not raw_title
                and not str(n.get("tool_id") or "").strip()
                and not str(n.get("system_prompt") or "").strip()
            ):
                continue
            nid = raw_nid or f"node_{len(clean_nodes) + 1}_{uuid.uuid4().hex[:6]}"
            if nid in seen_node_ids:
                nid = f"{nid}_{uuid.uuid4().hex[:4]}"
            seen_node_ids.add(nid)
            n["id"] = nid
            ntype = raw_type if raw_type in NODE_TYPE_MAP else "agent"
            n["type"] = ntype
            default_title = str((NODE_TYPE_MAP.get(ntype) or NODE_TYPE_MAP["agent"]).get("title") or nid)
            n["title"] = raw_title or default_title
            fx = _safe_finite_coord(n.get("x"))
            fy = _safe_finite_coord(n.get("y"))
            n["x"] = fx if fx is not None else 100.0
            n["y"] = fy if fy is not None else 100.0

            raw_msgs = n.get("messages")
            clean_msgs: list[dict[str, Any]] = []
            if isinstance(raw_msgs, list):
                for m in raw_msgs[-120:]:
                    if isinstance(m, dict):
                        mc = dict(m)
                        mc["streaming"] = False
                        mid = _safe_int(mc.get("id"), 0)
                        if mid > max_msg_id:
                            max_msg_id = mid
                        clean_msgs.append(mc)
            n["messages"] = clean_msgs
            n.setdefault("cwd", "")
            n.setdefault("branch_tag", "")
            n["group_id"] = str(n.get("group_id") or "").strip()[:48] or None
            n["gate_mode"] = normalize_gate_mode(n.get("gate_mode"))
            n["enabled"] = _parse_bool(n.get("enabled"), True)
            n["auto_restart"] = _parse_bool(n.get("auto_restart"), False)
            if not n["enabled"]:
                n["timer_armed"] = False
                n["timer_target_ts"] = 0.0
            else:
                n["timer_armed"] = _parse_bool(n.get("timer_armed"), False)
                n["timer_target_ts"] = _safe_timer_ts(n.get("timer_target_ts"))
            if not isinstance(n.get("tool_match"), list):
                n["tool_match"] = []
            tok_used = _safe_int(n.get("tokens_used"), 0)
            tok_comp = _safe_int(n.get("tokens_compacted"), 0)
            n["tokens_used"] = tok_used
            n["tokens_compacted"] = tok_comp
            n["tokens_total"] = max(_safe_int(n.get("tokens_total"), tok_used + tok_comp), tok_used + tok_comp)
            n["context_size"] = _safe_int(n.get("context_size"), 0)
            n.setdefault("last_preview", "")
            n.setdefault("status_text", "")
            n.setdefault("last_output", "")
            if not isinstance(n.get("last_media"), list):
                n["last_media"] = []
            if not isinstance(n.get("learned_rules"), list):
                n["learned_rules"] = []
            n["auto_fallback"] = None if n.get("auto_fallback") is None else _parse_bool(n.get("auto_fallback"), True)
            try:
                has_n_cd, n_cd_val = _extract_cooldown_sec_from_payload(n, allow_zero=True)
                n["cooldown_sec"] = n_cd_val if has_n_cd else 0
            except Exception:
                n["cooldown_sec"] = 0
            n["fallback_cooldown_sec"] = int(n["cooldown_sec"])
            n_fb_clean: list[dict[str, Any]] = []
            if isinstance(n.get("fallback_chain"), list):
                for _nidx, _nitem in enumerate(n["fallback_chain"][:32]):
                    try:
                        n_fb_clean.append(normalize_fallback_entry(_nitem, _nidx))
                    except Exception:
                        continue
            n["fallback_chain"] = n_fb_clean
            try:
                n["max_tool_steps"] = max(0, min(24, int(n.get("max_tool_steps") if n.get("max_tool_steps") is not None else DEFAULT_MAX_TOOL_STEPS)))
            except Exception:
                n["max_tool_steps"] = DEFAULT_MAX_TOOL_STEPS
            n.setdefault("last_model_label", "")
            n["last_fallback_used"] = bool(n.get("last_fallback_used", False))
            if not isinstance(n.get("fallback_history"), list):
                n["fallback_history"] = []
            n["preflight_checks"] = normalize_preflight_checks(n.get("preflight_checks"))
            n["script_command"] = str(n.get("script_command") or "").strip()
            try:
                n["script_timeout_sec"] = max(1, min(3600, int(n.get("script_timeout_sec") or DEFAULT_SCRIPT_TIMEOUT_SEC)))
            except Exception:
                n["script_timeout_sec"] = DEFAULT_SCRIPT_TIMEOUT_SEC
            raw_mcps = n.get("mcp_servers")
            if isinstance(raw_mcps, list):
                n["mcp_servers"] = [str(s).strip() for s in raw_mcps if str(s).strip()][:32]
            else:
                n["mcp_servers"] = []
            n["auto_escalate"] = None if n.get("auto_escalate") is None else _parse_bool(n.get("auto_escalate"), False)
            n["escalation_chain"] = normalize_escalation_chain(n.get("escalation_chain"))
            n["rolling_context"] = str(n.get("rolling_context") or "")
            if n.get("tool_id") in ("local_reflex", "passthrough"):
                n["tool_id"] = "agy_acp"
                n["model_id"] = "gemini-3.8-flash-medium"
            live_n = live_nodes_by_id.get(nid) if live_nodes_by_id else None
            if live_n and str(live_n.get("status") or "") in ("running", "waiting_permission", "waiting_gate", "waiting_timer"):
                n["status"] = live_n["status"]
                if live_n.get("status_text"):
                    n["status_text"] = live_n["status_text"]
            else:
                saved_st = str(n.get("last_run_status") or "").strip()
                if saved_st in ("done", "stopped", "error", "idle"):
                    n["status"] = saved_st
                elif saved_st in ("running", "waiting_permission", "waiting_gate", "waiting_timer"):
                    n["status"] = "stopped"
                else:
                    n["status"] = "idle"
            clean_nodes.append(n)
        wf["nodes"] = clean_nodes

        raw_edges = wf.get("edges")
        if not isinstance(raw_edges, list):
            raw_edges = []
        clean_edges: list[dict[str, Any]] = []
        seen_edge_ids: set[str] = set()
        seen_edge_keys: set[tuple[str, str, str, str]] = set()
        _alias_edge_keys = frozenset((
            "from",
            "to",
            "source",
            "target",
            "src",
            "dst",
            "source_port",
            "target_port",
            "sourceHandle",
            "targetHandle",
        ))
        for e in raw_edges:
            if not isinstance(e, dict):
                continue
            fn = str(e.get("from_node") or e.get("from") or e.get("source") or e.get("src") or "").strip()
            tn = str(e.get("to_node") or e.get("to") or e.get("target") or e.get("dst") or "").strip()
            if not fn or not tn or fn == tn:
                continue
            fp = str(e.get("from_port") or e.get("source_port") or e.get("sourceHandle") or "out").strip() or "out"
            tp = str(e.get("to_port") or e.get("target_port") or e.get("targetHandle") or "in").strip() or "in"
            ekey = (fn, fp, tn, tp)
            if ekey in seen_edge_keys:
                continue
            seen_edge_keys.add(ekey)
            eid = str(e.get("id") or "").strip()
            if not eid or eid in seen_edge_ids:
                eid = "e_" + uuid.uuid4().hex[:8]
            seen_edge_ids.add(eid)
            ec = {k: v for k, v in e.items() if k not in _alias_edge_keys}
            ec["id"] = eid
            ec["from_node"] = fn
            ec["from_port"] = fp
            ec["to_node"] = tn
            ec["to_port"] = tp
            clean_edges.append(ec)
        wf["edges"] = clean_edges
        return max_msg_id

    def _load_workflows(self) -> None:
        max_msg_id = 0
        wf_path = getattr(self, "_workflows_path", "")
        if wf_path:
            bak_path = f"{wf_path}.bak"
            main_ok, main_nodes, _ = _inspect_workflows_file(wf_path)
            if (not main_ok) or (main_nodes == 0):
                bak_ok, bak_nodes, bak_bytes = _inspect_workflows_file(bak_path)
                if bak_ok and bak_nodes > 0 and bak_bytes:
                    try:
                        if os.path.isfile(wf_path) and os.path.getsize(wf_path) > 0 and not main_ok:
                            corrupt_dst = f"{wf_path}.corrupt.{int(time.time())}"
                            try:
                                os.replace(wf_path, corrupt_dst)
                            except OSError:
                                pass
                        atomic_write_bytes(wf_path, bak_bytes)
                        print(
                            f"[HeyDaniACP] Auto-recovered {os.path.basename(wf_path)} from .bak "
                            f"(nodes={bak_nodes}, prev_ok={main_ok}, prev_nodes={main_nodes})",
                            flush=True,
                        )
                    except Exception as rec_exc:
                        print(f"[HeyDaniACP] .bak recovery warn: {rec_exc}", flush=True)
        if os.path.isfile(self._workflows_path):
            try:
                st = os.stat(self._workflows_path)
                with open(self._workflows_path, "rb") as _wf_fp:
                    raw_bytes = _wf_fp.read()
                sha_hex = hashlib.sha256(raw_bytes).hexdigest()
                data = json.loads(raw_bytes.decode("utf-8"))
                self._workflows_file_sig = (int(st.st_mtime_ns), int(st.st_size), sha_hex)
                if isinstance(data, dict):
                    wfs = data.get("workflows")
                    if isinstance(wfs, dict):
                        for wid, wf in wfs.items():
                            if isinstance(wf, dict) and isinstance(wf.get("nodes"), list):
                                wf.setdefault("id", str(wid))
                                max_msg_id = self._normalize_loaded_workflow(wf, max_msg_id)
                                self._workflows[wid] = wf
                    self._active_workflow_id = str(data.get("active_workflow_id") or "")
                    cw = data.get("client_workflows")
                    if isinstance(cw, dict):
                        self._client_workflows = {
                            str(cid).strip()[:128]: str(wid).strip()
                            for cid, wid in cw.items()
                            if str(cid).strip() and str(wid).strip() in self._workflows
                        }
                    rp = data.get("recent_projects")
                    if isinstance(rp, list):
                        self._recent_projects = [dict(x) for x in rp if isinstance(x, dict) and x.get("path")]
                    if data.get("direct_tool_id"):
                        self._direct_tool_id = str(data["direct_tool_id"])
                    if data.get("direct_model_id"):
                        self._direct_model_id = str(data["direct_model_id"])
                    tl = data.get("master_timeline")
                    if isinstance(tl, list):
                        for x in tl[-100:]:
                            if isinstance(x, dict):
                                mid = int(x.get("id") or 0)
                                if mid > max_msg_id:
                                    max_msg_id = mid
                                self._master_timeline.append(dict(x))
                    ds = data.get("direct_sessions")
                    if isinstance(ds, dict):
                        for tid_k, sess_list in ds.items():
                            if not isinstance(sess_list, list):
                                continue
                            clean_sess: list[dict[str, Any]] = []
                            for s_obj in sess_list:
                                if not isinstance(s_obj, dict) or not s_obj.get("id"):
                                    continue
                                sc = dict(s_obj)
                                s_msgs = []
                                for m in (sc.get("messages") or [])[-100:]:
                                    if isinstance(m, dict):
                                        mc = dict(m)
                                        mc["streaming"] = False
                                        mid = int(mc.get("id") or 0)
                                        if mid > max_msg_id:
                                            max_msg_id = mid
                                        s_msgs.append(mc)
                                sc["messages"] = s_msgs
                                clean_sess.append(sc)
                            if clean_sess:
                                self._direct_sessions[str(tid_k)] = clean_sess
                    if data.get("active_direct_session_id"):
                        self._active_direct_session_id = str(data["active_direct_session_id"])
                    # Re-bind live `_direct_messages` reference to persisted active direct session
                    cur_list = self._direct_sessions.get(self._direct_tool_id) or []
                    active_s = next((s for s in cur_list if s.get("id") == self._active_direct_session_id), None)
                    if active_s is None and cur_list:
                        active_s = cur_list[0]
                        self._active_direct_session_id = str(active_s.get("id") or "")
                    if active_s is not None:
                        self._direct_messages = active_s.setdefault("messages", [])
                    if data.get("last_summary"):
                        self._last_summary = str(data["last_summary"])
                    if data.get("last_error"):
                        self._last_error = str(data["last_error"])
            except Exception as exc:
                print(f"[HeyDaniACP] load workflows warn: {exc}", flush=True)

        if max_msg_id >= self._msg_seq:
            self._msg_seq = max_msg_id + 1

        if not self._workflows:
            starter_name = "Workflow mặc định" if self._get_lang() == "vi" else "Default Workflow"
            starter = self._create_default_starter_workflow(starter_name, blank=False)
            self._workflows[starter["id"]] = starter
            self._active_workflow_id = starter["id"]
            self._save_workflows()
        elif self._active_workflow_id not in self._workflows:
            self._active_workflow_id = next(iter(self._workflows.keys()))
        healed_any = False
        for wf_item in self._workflows.values():
            for n_item in list(wf_item.get("nodes") or []):
                if n_item.get("type") == "review":
                    if self._ensure_review_reject_wire_locked(wf_item, n_item):
                        healed_any = True
        if healed_any:
            self._save_workflows()
        self._seed_recent_projects()

    def maybe_reload_workflows(self, force: bool = False) -> dict[str, Any]:
        """Check mtime/size + SHA-256 of `acp_workflows.json` and hot-reload into RAM when changed externally."""
        if not os.path.isfile(self._workflows_path):
            return {"ok": True, "reloaded": False}
        try:
            st = os.stat(self._workflows_path)
        except OSError:
            return {"ok": True, "reloaded": False}

        mtime_ns = int(st.st_mtime_ns)
        size = int(st.st_size)
        prev_sig = self._workflows_file_sig
        if not force and prev_sig is not None and prev_sig[0] == mtime_ns and prev_sig[1] == size:
            return {"ok": True, "reloaded": False}

        try:
            with open(self._workflows_path, "rb") as f:
                raw_bytes = f.read()
        except OSError as exc:
            return {"ok": False, "reloaded": False, "error": str(exc)}

        sha_hex = hashlib.sha256(raw_bytes).hexdigest()
        if not force and prev_sig is not None and prev_sig[2] == sha_hex:
            self._workflows_file_sig = (mtime_ns, size, sha_hex)
            return {"ok": True, "reloaded": False}

        try:
            data = json.loads(raw_bytes.decode("utf-8"))
        except Exception as exc:
            return {"ok": False, "reloaded": False, "error": f"invalid_workflows_json: {exc}"}

        if not isinstance(data, dict) or not isinstance(data.get("workflows"), dict):
            return {"ok": False, "reloaded": False, "error": "invalid_workflows_structure"}

        reload_meta: dict[str, Any] = {}
        on_reloaded = None
        on_bump = None
        with self._cond:
            # Double-check inside lock to prevent duplicate reloads under concurrent callers
            if not force and self._workflows_file_sig is not None and self._workflows_file_sig[2] == sha_hex:
                self._workflows_file_sig = (mtime_ns, size, sha_hex)
                return {"ok": True, "reloaded": False}

            # Identify all currently active/running workflows whose live RAM state MUST NOT be overwritten
            running_wf_ids: set[str] = set()
            for r_info in self._active_runs_by_id.values():
                r_wid_k = str(r_info.get("workflow_id") or "")
                if r_wid_k in self._workflows and str(r_info.get("status") or "") in ("running", "awaiting_permission", "awaiting_gate", "waiting_timer"):
                    running_wf_ids.add(r_wid_k)
            for r_wid_k, r_info in self._active_runs.items():
                if r_wid_k in self._workflows and str(r_info.get("status") or "") in ("running", "awaiting_permission", "awaiting_gate", "waiting_timer"):
                    running_wf_ids.add(r_wid_k)
            if self._status in ("running", "awaiting_permission", "awaiting_gate") or self._active_nodes:
                if self._running_workflow_id and self._running_workflow_id in self._workflows:
                    running_wf_ids.add(self._running_workflow_id)
                elif self._active_workflow_id and self._active_workflow_id in self._workflows:
                    running_wf_ids.add(self._active_workflow_id)
            for old_wid, old_wf in self._workflows.items():
                if not isinstance(old_wf, dict):
                    continue
                if str(old_wf.get("status") or "") in ("running", "awaiting_permission", "awaiting_gate", "waiting_timer"):
                    running_wf_ids.add(old_wid)
                    continue
                for n in (old_wf.get("nodes") or []):
                    if not isinstance(n, dict):
                        continue
                    nid = str(n.get("id") or "")
                    if (
                        (nid and nid in self._active_nodes)
                        or str(n.get("status") or "") in ("running", "waiting_permission", "waiting_gate", "waiting_timer")
                        or any(isinstance(m, dict) and bool(m.get("streaming")) for m in (n.get("messages") or []))
                    ):
                        running_wf_ids.add(old_wid)
                        break

            merged_wfs: dict[str, dict[str, Any]] = {}
            skipped_running: list[str] = []
            max_msg_id = self._msg_seq - 1

            # 1) Preserve exact live object references for running workflows
            for r_wid in running_wf_ids:
                if r_wid in self._workflows:
                    merged_wfs[r_wid] = self._workflows[r_wid]
                    skipped_running.append(r_wid)

            # 2) Load new / update idle workflows from disk
            for wid, wf in data["workflows"].items():
                swid = str(wid)
                if swid in running_wf_ids and swid in merged_wfs:
                    continue
                if isinstance(wf, dict) and isinstance(wf.get("nodes"), list):
                    wf_copy = copy.deepcopy(wf)
                    wf_copy.setdefault("id", swid)
                    max_msg_id = self._normalize_loaded_workflow(wf_copy, max_msg_id)
                    merged_wfs[swid] = wf_copy

            if not merged_wfs:
                return {"ok": False, "reloaded": False, "error": "empty_workflows_ignored"}

            self._workflows = merged_wfs
            file_active = str(data.get("active_workflow_id") or "").strip()
            if self._active_workflow_id in running_wf_ids and self._active_workflow_id in self._workflows:
                pass  # Keep actively running workflow selected
            elif file_active and file_active in self._workflows:
                self._active_workflow_id = file_active
            elif self._active_workflow_id not in self._workflows:
                self._active_workflow_id = next(iter(self._workflows.keys()))

            cw = data.get("client_workflows")
            if isinstance(cw, dict):
                self._client_workflows = {
                    str(cid).strip()[:128]: str(wid).strip()
                    for cid, wid in cw.items()
                    if str(cid).strip() and str(wid).strip() in self._workflows
                }
            else:
                self._client_workflows = {
                    cid: wid for cid, wid in self._client_workflows.items() if wid in self._workflows
                }

            rp = data.get("recent_projects")
            if isinstance(rp, list):
                self._recent_projects = [dict(x) for x in rp if isinstance(x, dict) and x.get("path")]
            if data.get("direct_tool_id"):
                self._direct_tool_id = str(data["direct_tool_id"])
            if data.get("direct_model_id"):
                self._direct_model_id = str(data["direct_model_id"])

            if max_msg_id >= self._msg_seq:
                self._msg_seq = max_msg_id + 1

            self._seed_recent_projects()
            self._workflows_file_sig = (mtime_ns, size, sha_hex)
            self._workflows_reloaded_ts = round(time.time(), 3)
            self._seq += 1
            self._full_seq = self._seq
            self._cond.notify_all()

            reload_meta = {
                "event": "acp_workflows_reloaded",
                "workflow_ids": sorted(self._workflows.keys()),
                "active_workflow_id": self._active_workflow_id,
                "workflows_count": len(self._workflows),
                "skipped_running_workflow_ids": sorted(skipped_running),
                "reloaded_at": self._workflows_reloaded_ts,
                "seq": self._seq,
                "hash": sha_hex[:16],
            }
            on_reloaded = self._on_workflows_reloaded
            on_bump = self._on_state_bump

        self._hooks.emit("on_workflow_event", "workflows_reloaded", dict(reload_meta))
        if on_reloaded:
            try:
                on_reloaded(reload_meta)
            except Exception:
                pass
        elif on_bump:
            try:
                on_bump()
            except Exception:
                pass
        return {"ok": True, "reloaded": True, **reload_meta}

    def reload_workflows_from_disk(self, force: bool = False) -> dict[str, Any]:
        """Canonical alias for hot-reloading `acp_workflows.json` safely without disrupting running graphs."""
        return self.maybe_reload_workflows(force=force)

    def _seed_recent_projects(self) -> None:
        """Populate recent projects from active workflows + user default Documents directory."""
        candidates = [self._default_cwd]
        for wf in self._workflows.values():
            c = str(wf.get("cwd") or "").strip()
            if c:
                candidates.insert(0, c)
        existing_norm = {os.path.normcase(os.path.abspath(p["path"])) for p in self._recent_projects if p.get("path")}
        for c in candidates:
            if not c or not os.path.isdir(c):
                continue
            ab = os.path.abspath(c)
            nk = os.path.normcase(ab)
            if nk not in existing_norm:
                existing_norm.add(nk)
                self._recent_projects.append(
                    {
                        "name": os.path.basename(ab) or ab,
                        "path": ab,
                        "is_git": os.path.isdir(os.path.join(ab, ".git")),
                        "last_used_ts": round(time.time(), 3),
                    }
                )

    def _record_recent_project(self, path: str) -> None:
        if not path or not os.path.isdir(path):
            return
        ab = os.path.abspath(path)
        nk = os.path.normcase(ab)
        now = round(time.time(), 3)
        self._recent_projects = [
            p for p in self._recent_projects if os.path.normcase(os.path.abspath(p.get("path") or "")) != nk
        ]
        self._recent_projects.insert(
            0,
            {
                "name": os.path.basename(ab) or ab,
                "path": ab,
                "is_git": os.path.isdir(os.path.join(ab, ".git")),
                "last_used_ts": now,
            },
        )
        if len(self._recent_projects) > 25:
            self._recent_projects = self._recent_projects[:25]

    def list_projects(self) -> dict[str, Any]:
        with self._lock:
            wf = self._active_wf()
            cur = str(wf.get("cwd") or self._default_cwd)
            self._record_recent_project(cur)
            out = []
            for p in self._recent_projects:
                pth = str(p.get("path") or "")
                if pth and os.path.isdir(pth):
                    out.append(
                        {
                            "name": os.path.basename(pth) or pth,
                            "path": pth,
                            "is_git": os.path.isdir(os.path.join(pth, ".git")),
                            "is_current": os.path.normcase(os.path.abspath(pth)) == os.path.normcase(os.path.abspath(cur)),
                            "last_used_ts": p.get("last_used_ts", 0.0),
                        }
                    )
        return {
            "ok": True,
            "current_cwd": cur,
            "current_name": os.path.basename(cur) or cur,
            "recent_projects": out,
        }

    def browse_folders(self, raw_path: str = "") -> dict[str, Any]:
        req = str(raw_path or "").strip()
        if not req:
            # Return OS drives / roots + quick user folders
            drives = []
            home_dir = os.path.expanduser("~")
            home_docs = os.path.join(home_dir, "Documents")
            home_desk = os.path.join(home_dir, "Desktop")
            if os.path.isdir(home_docs):
                drives.append({"name": "Documents", "path": home_docs, "is_git": os.path.isdir(os.path.join(home_docs, ".git"))})
            if os.path.isdir(home_desk):
                drives.append({"name": "Desktop", "path": home_desk, "is_git": os.path.isdir(os.path.join(home_desk, ".git"))})
            if os.path.isdir(home_dir):
                drives.append({"name": "Home", "path": home_dir, "is_git": os.path.isdir(os.path.join(home_dir, ".git"))})
            if os.name == "nt":
                import string
                for d in string.ascii_uppercase:
                    dp = f"{d}:\\"
                    if os.path.isdir(dp):
                        drives.append({"name": self._t("drive_label", drive=d), "path": dp, "is_git": False})
            else:
                if os.path.isdir("/"):
                    drives.append({"name": "Root (/)", "path": "/", "is_git": False})
            return {"ok": True, "path": "", "parent": "", "folders": drives}
        target = os.path.abspath(req)
        if not os.path.isdir(target):
            return {"ok": False, "error": self._t("dir_not_found", path=req)}
        parent = os.path.dirname(target)
        if parent == target:
            parent = ""
        folders = []
        try:
            with os.scandir(target) as it:
                for entry in it:
                    if not entry.is_dir(follow_symlinks=False):
                        continue
                    if entry.name.startswith(".") and entry.name not in (".agents", ".gemini"):
                        continue
                    if entry.name.lower() in ("$recycle.bin", "system volume information", "node_modules", "__pycache__"):
                        continue
                    folders.append(
                        {
                            "name": entry.name,
                            "path": entry.path,
                            "is_git": os.path.isdir(os.path.join(entry.path, ".git")),
                        }
                    )
        except PermissionError:
            return {"ok": False, "error": self._t("dir_no_permission")}
        folders.sort(key=lambda x: x["name"].lower())
        return {
            "ok": True,
            "path": target,
            "name": os.path.basename(target) or target,
            "parent": parent,
            "is_git": os.path.isdir(os.path.join(target, ".git")),
            "folders": folders[:200],
        }

    def create_project_folder(self, parent_path: str, folder_name: str, select: bool = True) -> dict[str, Any]:
        base_p = str(parent_path or "").strip()
        if not base_p or not os.path.isdir(base_p):
            base_p = os.path.join(os.path.expanduser("~"), "Documents")
        safe_name = re.sub(r'[<>:"/\\|?*]+', "_", str(folder_name or "").strip()).strip(". ")
        if not safe_name:
            return {"ok": False, "error": self._t("invalid_folder_name")}
        new_path = os.path.abspath(os.path.join(base_p, safe_name))
        try:
            os.makedirs(new_path, exist_ok=True)
        except Exception as exc:
            return {"ok": False, "error": self._t("mkdir_failed", err=exc)}
        with self._lock:
            self._record_recent_project(new_path)
            if select:
                wf = self._active_wf()
                wf["cwd"] = new_path
                wf["git_checkpoint"] = os.path.isdir(os.path.join(new_path, ".git"))
                wf["updated_ts"] = round(time.time(), 3)
            self._save_workflows()
        self._bump()
        return {"ok": True, "path": new_path, "name": safe_name, "projects": self.list_projects(), "state": self.snapshot()}

    def _save_workflows(self) -> None:
        try:
            # Persist FULL workflow state including node messages, media attachments, auto_approve, timeline & direct chats!
            clean_wfs: dict[str, Any] = {}
            for wid, wf in self._workflows.items():
                saved_nodes = []
                for n in (wf.get("nodes") or []):
                    nc = {k: v for k, v in n.items() if k not in ("status", "messages")}
                    cur_st = str(n.get("status") or "idle")
                    nc["last_run_status"] = "stopped" if cur_st in ("running", "waiting_permission", "waiting_gate", "waiting_timer") else cur_st
                    nc["gate_mode"] = normalize_gate_mode(n.get("gate_mode"))
                    nc["auto_restart"] = _parse_bool(n.get("auto_restart"), False)
                    nc["timer_armed"] = _parse_bool(n.get("timer_armed"), False)
                    nc["timer_target_ts"] = _safe_timer_ts(n.get("timer_target_ts"))
                    if n.get("last_output"):
                        nc["last_output"] = str(n["last_output"])[:6000]
                    if isinstance(n.get("last_media"), list):
                        nc["last_media"] = [dict(x) for x in n["last_media"][:12] if isinstance(x, dict)]
                    msgs_out = []
                    for m in (n.get("messages") or [])[-80:]:
                        if isinstance(m, dict):
                            mc = dict(m)
                            mc["streaming"] = False
                            msgs_out.append(mc)
                    nc["messages"] = msgs_out
                    saved_nodes.append(nc)
                wcopy = {
                    "id": wf["id"],
                    "name": wf["name"],
                    "cwd": wf.get("cwd", self._default_cwd),
                    "git_checkpoint": bool(wf.get("git_checkpoint", False)),
                    "max_loops": int(wf.get("max_loops", 3)),
                    "auto_approve": bool(wf.get("auto_approve", False)),
                    "pure_orchestrator": bool(wf.get("pure_orchestrator", False)),
                    "last_task_brief": str(wf.get("last_task_brief") or "")[:3000],
                    "updated_ts": wf.get("updated_ts", round(time.time(), 3)),
                    "edges": [dict(e) for e in wf.get("edges") or []],
                    "nodes": saved_nodes,
                }
                if isinstance(wf.get("supervisor"), dict):
                    wcopy["supervisor"] = copy.deepcopy(wf["supervisor"])
                clean_wfs[wid] = wcopy

            saved_direct: dict[str, list[dict[str, Any]]] = {}
            for tid_k, sess_list in self._direct_sessions.items():
                out_list = []
                for s_obj in (sess_list or [])[:25]:
                    sc = {k: v for k, v in s_obj.items() if k != "messages"}
                    sc["messages"] = [
                        {**dict(m), "streaming": False}
                        for m in (s_obj.get("messages") or [])[-80:]
                        if isinstance(m, dict)
                    ]
                    out_list.append(sc)
                saved_direct[tid_k] = out_list

            saved_client_wfs = {
                str(cid).strip()[:128]: str(wid).strip()
                for cid, wid in self._client_workflows.items()
                if str(cid).strip() and str(wid).strip() in self._workflows
            }

            payload_obj = {
                "active_workflow_id": self._active_workflow_id,
                "client_workflows": saved_client_wfs,
                "direct_tool_id": self._direct_tool_id,
                "direct_model_id": self._direct_model_id,
                "active_direct_session_id": self._active_direct_session_id,
                "direct_sessions": saved_direct,
                "recent_projects": self._recent_projects[:25],
                "master_timeline": [dict(x) for x in self._master_timeline[-100:]],
                "last_summary": self._last_summary,
                "last_error": self._last_error,
                "workflows": clean_wfs,
            }
            bak_path = f"{self._workflows_path}.bak"
            # Rotate valid non-empty current file to `.bak` before replacing; NEVER overwrite `.bak` with 0-node/corrupt data
            cur_ok, cur_nodes, cur_raw = _inspect_workflows_file(self._workflows_path)
            if cur_ok and cur_nodes > 0 and cur_raw:
                try:
                    atomic_write_bytes(bak_path, cur_raw)
                except Exception as bak_exc:
                    print(f"[HeyDaniACP] save .bak warn: {bak_exc}", flush=True)
            payload_bytes = atomic_write_json(
                self._workflows_path,
                payload_obj,
            )
            if not os.path.isfile(bak_path) and _count_workflow_nodes_in_payload(payload_obj) > 0:
                try:
                    atomic_write_bytes(bak_path, payload_bytes)
                except Exception:
                    pass
            try:
                st = os.stat(self._workflows_path)
                self._workflows_file_sig = (
                    int(st.st_mtime_ns),
                    int(st.st_size),
                    hashlib.sha256(payload_bytes).hexdigest(),
                )
            except OSError:
                pass
        except Exception as exc:
            print(f"[HeyDaniACP] save workflows warn: {exc}", flush=True)

    @staticmethod
    def _sanitize_notebook_scope(raw_scope: str) -> tuple[str, str]:
        """Return (canonical_scope, safe_filename) or ('', '') if invalid."""
        s = str(raw_scope or "master").strip()
        if not s:
            s = "master"
        if ".." in s or "/" in s or "\\" in s or "\x00" in s:
            return "", ""
        if s.lower() == "master":
            return "master", "master.md"
        if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,96}", s):
            return "", ""
        fname = s.replace(":", "__") + ".md"
        return s, fname

    @staticmethod
    def _compact_notebook_markdown(text: str, max_chars: int = 8000) -> str:
        raw = str(text or "").replace("\r\n", "\n").replace("\r", "\n").strip()
        if not raw:
            return ""
        lines = raw.split("\n")
        cleaned: list[str] = []
        seen_bullets: set[str] = set()
        blank_run = 0
        for ln in lines:
            stripped = ln.rstrip()
            if not stripped:
                blank_run += 1
                if blank_run <= 1 and cleaned:
                    cleaned.append("")
                continue
            blank_run = 0
            low = stripped.strip().lower()
            if stripped.lstrip().startswith(("- ", "* ")):
                if low in seen_bullets:
                    continue
                seen_bullets.add(low)
            cleaned.append(stripped)
        out = "\n".join(cleaned).strip()
        if len(out) > max_chars:
            head_len = max(1200, int(max_chars * 0.35))
            tail_len = max(1200, max_chars - head_len - 48)
            out = (
                out[:head_len].rstrip()
                + "\n\n... [compacted older entries] ...\n\n"
                + out[-tail_len:].lstrip()
            )
        return out

    def acp_notebook(
        self,
        action: str = "list",
        scope: str = "master",
        content: str = "",
        auto_compact: bool = True,
    ) -> dict[str, Any]:
        """Manage Agent Studio markdown notebooks (`list` | `read` | `save` | `compact`) inside `<runtime_dir>/acp_notebooks/`."""
        act = str(action or "list").strip().lower()
        os.makedirs(self._notebooks_dir, exist_ok=True)
        if act == "list":
            entries: list[dict[str, Any]] = []
            try:
                for fn in sorted(os.listdir(self._notebooks_dir)):
                    if not fn.endswith(".md"):
                        continue
                    fp = os.path.join(self._notebooks_dir, fn)
                    if not os.path.isfile(fp):
                        continue
                    stem = fn[:-3]
                    sc = "master" if stem == "master" else stem.replace("__", ":")
                    st = os.stat(fp)
                    try:
                        with open(fp, "r", encoding="utf-8", errors="replace") as f:
                            txt = f.read()
                    except OSError:
                        txt = ""
                    entries.append(
                        {
                            "scope": sc,
                            "size_bytes": int(st.st_size),
                            "chars": len(txt),
                            "updated_ts": round(st.st_mtime, 3),
                            "preview": txt[:240],
                        }
                    )
            except OSError as exc:
                return {"ok": False, "error": str(exc)}
            return {"ok": True, "action": "list", "count": len(entries), "notebooks": entries}

        canon_scope, fname = self._sanitize_notebook_scope(scope)
        if not canon_scope or not fname:
            return {"ok": False, "error": "invalid_notebook_scope"}
        fpath = os.path.abspath(os.path.join(self._notebooks_dir, fname))
        nb_root = os.path.abspath(self._notebooks_dir)
        if os.path.commonpath([nb_root, fpath]) != nb_root:
            return {"ok": False, "error": "invalid_notebook_path"}

        if act == "read":
            if not os.path.isfile(fpath):
                return {"ok": True, "action": "read", "scope": canon_scope, "exists": False, "content": "", "chars": 0}
            try:
                with open(fpath, "r", encoding="utf-8", errors="replace") as f:
                    txt = f.read()
                st = os.stat(fpath)
                return {
                    "ok": True,
                    "action": "read",
                    "scope": canon_scope,
                    "exists": True,
                    "content": txt,
                    "chars": len(txt),
                    "size_bytes": int(st.st_size),
                    "updated_ts": round(st.st_mtime, 3),
                }
            except OSError as exc:
                return {"ok": False, "error": str(exc)}

        if act == "save":
            raw_text = str(content or "")
            compacted = False
            final_text = raw_text
            if bool(auto_compact) and len(raw_text) > 12000:
                final_text = self._compact_notebook_markdown(raw_text, max_chars=8000)
                compacted = final_text != raw_text
            tmp = fpath + ".tmp"
            try:
                with open(tmp, "w", encoding="utf-8") as f:
                    f.write(final_text)
                os.replace(tmp, fpath)
                st = os.stat(fpath)
                return {
                    "ok": True,
                    "action": "save",
                    "scope": canon_scope,
                    "compacted": compacted,
                    "chars": len(final_text),
                    "size_bytes": int(st.st_size),
                    "updated_ts": round(st.st_mtime, 3),
                }
            except OSError as exc:
                return {"ok": False, "error": str(exc)}

        if act == "compact":
            if not os.path.isfile(fpath):
                return {"ok": False, "error": "notebook_not_found", "scope": canon_scope}
            try:
                with open(fpath, "r", encoding="utf-8", errors="replace") as f:
                    before = f.read()
                after = self._compact_notebook_markdown(before, max_chars=8000)
                tmp = fpath + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    f.write(after)
                os.replace(tmp, fpath)
                st = os.stat(fpath)
                return {
                    "ok": True,
                    "action": "compact",
                    "scope": canon_scope,
                    "before_chars": len(before),
                    "after_chars": len(after),
                    "size_bytes": int(st.st_size),
                    "updated_ts": round(st.st_mtime, 3),
                    "content": after,
                }
            except OSError as exc:
                return {"ok": False, "error": str(exc)}

        return {"ok": False, "error": f"unsupported_notebook_action:{act}"}


def normalize_workflow_dict(
    wf: dict[str, Any],
    max_msg_id: int = 0,
    live_nodes_by_id: dict[str, dict[str, Any]] | None = None,
) -> int:
    """Standalone helper normalizing a workflow dict (nodes, edges, timers, fallback config) in place."""
    return AcpStorageMixin._normalize_loaded_workflow(None, wf, max_msg_id, live_nodes_by_id=live_nodes_by_id)
