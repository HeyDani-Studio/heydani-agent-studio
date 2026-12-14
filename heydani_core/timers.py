"""Hey Dani Core — Timer Spec Parser, Sleep-Slot Isolation, `unless-stopped` & Error Watchdog (v1.1.44).

Supports:
- `delay=<duration>` (e.g. `delay=30m`, `delay=1h30m`, `delay=45s`, `delay=0.2`) and `at=HH:MM[:SS]`.
- Sleeping Timer runs do not consume active `_max_concurrent_runs` execution slots until wake-up.
- Persistent `unless-stopped` auto-restart across boots and Error/Crash Watchdog with startup jitter.
- 100% Zero-PII, multi-OS (Windows / macOS / Linux).
"""

from __future__ import annotations

import datetime
import math
import random
import re
import threading
import time
from typing import Any, Callable

from .constants import _parse_bool, _short_preview

_TIMER_DELAY_PAIR_RE = re.compile(r"\bdelay\s*=\s*([0-9]+(?:\.[0-9]+)?(?:[a-z]+(?:[0-9]+(?:\.[0-9]+)?[a-z]+)*)?)", re.IGNORECASE)
_TIMER_DURATION_PART_RE = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s*(d|day|days|h|hr|hrs|hour|hours|m|min|mins|minute|minutes|s|sec|secs|second|seconds)?", re.IGNORECASE)
_TIMER_AT_PAIR_RE = re.compile(r"\bat\s*=\s*(\d{1,2})\s*:\s*(\d{2})(?:\s*:\s*(\d{2}))?", re.IGNORECASE)


def _safe_timer_ts(val: Any) -> float:
    try:
        f = float(val or 0.0)
        return f if (math.isfinite(f) and f > 0.0) else 0.0
    except Exception:
        return 0.0


def _parse_timer_spec(spec_text: str, now_ts: float | None = None) -> dict[str, Any]:
    """Parse `delay=<duration>` (e.g. `delay=30m`, `delay=1h30m`, `delay=45s`, `delay=0.2`) or `at=HH:MM` (local time)."""
    now = float(time.time() if now_ts is None else now_ts)
    raw = str(spec_text or "").strip()

    m_at = _TIMER_AT_PAIR_RE.search(raw)
    if m_at:
        hh = int(m_at.group(1))
        mm = int(m_at.group(2))
        ss = int(m_at.group(3) or 0)
        if 0 <= hh <= 23 and 0 <= mm <= 59 and 0 <= ss <= 59:
            dt_now = datetime.datetime.fromtimestamp(now)
            dt_tgt = dt_now.replace(hour=hh, minute=mm, second=ss, microsecond=0)
            if dt_tgt.timestamp() <= now:
                dt_tgt = dt_tgt + datetime.timedelta(days=1)
            tgt_ts = dt_tgt.timestamp()
            delay_sec = max(0.0, tgt_ts - now)
            at_lbl = f"{hh:02d}:{mm:02d}" + (f":{ss:02d}" if ss else "")
            return {
                "mode": "at",
                "at_time": at_lbl,
                "delay_sec": delay_sec,
                "target_ts": tgt_ts,
                "label": f"at={at_lbl}",
                "has_explicit_spec": True,
            }

    m_del = _TIMER_DELAY_PAIR_RE.search(raw)
    if m_del:
        expr = str(m_del.group(1) or "").strip().lower()
        total_sec = 0.0
        matched_any = False
        for part in _TIMER_DURATION_PART_RE.finditer(expr):
            if not part.group(1):
                continue
            val = float(part.group(1))
            unit = str(part.group(2) or "s").lower()
            if unit.startswith("d"):
                total_sec += val * 86400.0
            elif unit.startswith("h"):
                total_sec += val * 3600.0
            elif unit.startswith("m"):
                total_sec += val * 60.0
            else:
                total_sec += val
            matched_any = True
        if matched_any:
            delay_sec = max(0.0, total_sec)
            return {
                "mode": "delay",
                "delay_sec": delay_sec,
                "target_ts": now + delay_sec,
                "label": f"delay={expr}",
                "has_explicit_spec": True,
            }

    default_sec = 60.0
    return {
        "mode": "default",
        "delay_sec": default_sec,
        "target_ts": now + default_sec,
        "label": "delay=60s",
        "has_explicit_spec": False,
    }


def _format_timer_remaining(rem_sec: float) -> str:
    sec = max(0, int(math.ceil(float(rem_sec or 0.0))))
    if sec >= 3600:
        h, r = divmod(sec, 3600)
        m, s = divmod(r, 60)
        return f"{h}h{m:02d}m{s:02d}s"
    if sec >= 60:
        m, s = divmod(sec, 60)
        return f"{m}m{s:02d}s"
    return f"{sec}s"



parse_timer_spec = _parse_timer_spec


def compute_next_watchdog_target_ts(
    spec_text: str,
    *,
    now_ts: float | None = None,
    had_error: bool = False,
    jitter_range: tuple[float, float] = (15.0, 60.0),
) -> float:
    """Compute next target timestamp for `unless-stopped` cycles and Error/Crash Watchdog backoff."""
    now_re = float(time.time() if now_ts is None else now_ts)
    spec_re = _parse_timer_spec(str(spec_text or ""), now_ts=now_re)
    next_ts = float(spec_re["target_ts"])
    if had_error:
        j_lo, j_hi = jitter_range
        jitter_err = (
            random.uniform(float(j_lo), float(j_hi))
            if float(j_hi) > float(j_lo)
            else float(j_lo)
        )
        next_ts = max(next_ts, now_re + max(0.0, jitter_err))
    return round(next_ts, 3)


class AcpTimersMixin:
    """Mixin implementing sleeping-timer concurrency slot separation, boot resume, and Error Watchdog."""

    def _active_non_timer_run_count_locked(self) -> int:
        """Count active workflow runs consuming concurrency slots (hibernating/sleeping Timer runs excluded)."""
        cnt = 0
        for r in self._active_runs_by_id.values():
            st = str(r.get("status") or "")
            if st in ("running", "awaiting_gate", "awaiting_permission") and not bool(r.get("timer_sleeping", False)):
                cnt += 1
        return cnt

    def _set_run_timer_sleeping_locked(self, wf_id: str, sleeping: bool, run_id: str = "") -> None:
        rid = str(run_id or "").strip()
        run_rec = self._active_runs_by_id.get(rid) if rid else self._active_runs.get(str(wf_id or ""))
        if run_rec is not None:
            run_rec["timer_sleeping"] = bool(sleeping)
            self._sync_active_runs_view_locked()

    def _cancel_sleeping_timer_runs_locked(self, wf_id: str, node_id: str) -> int:
        """Immediately cancel any active run sleeping on or dedicated to `node_id` in `wf_id`."""
        wid = str(wf_id or "").strip()
        nid = str(node_id or "").strip()
        cancelled = 0
        if not wid or not nid:
            return 0
        for r in list(self._active_runs_by_id.values()):
            if str(r.get("workflow_id") or "") != wid:
                continue
            is_target = (
                str(r.get("timer_node_id") or "") == nid
                or (bool(r.get("timer_sleeping", False)) and nid in (r.get("active_nodes") or ()))
            )
            if is_target and isinstance(r.get("cancel_evt"), threading.Event):
                r["cancel_evt"].set()
                cancelled += 1
        return cancelled

    def _disarm_workflow_timers_locked(self, wf: dict[str, Any], node_id: str = "") -> list[str]:
        disarmed: list[str] = []
        want_nid = str(node_id or "").strip()
        stop_lbl = self._t("timer_status_stopped")
        for n in (wf.get("nodes") or []):
            if not isinstance(n, dict) or n.get("type") != "timer":
                continue
            if want_nid and n.get("id") != want_nid:
                continue
            if n.get("timer_armed") or _safe_timer_ts(n.get("timer_target_ts")) > 0.0:
                disarmed.append(str(n.get("id") or ""))
            n["timer_armed"] = False
            n["timer_target_ts"] = 0.0
            if n.get("status") == "waiting_timer":
                n["status"] = "stopped"
                n["status_text"] = stop_lbl
        return disarmed

    def _resume_persisted_timers_async(self) -> list[dict[str, Any]]:
        """On boot, scan persisted workflows for ALL armed `unless-stopped` Timer nodes and resume/reschedule them."""
        resumed: list[dict[str, Any]] = []
        now = time.time()
        to_launch: list[tuple[str, str, float, bool]] = []
        with self._lock:
            changed = False
            for wid, wf in list(self._workflows.items()):
                if not isinstance(wf, dict):
                    continue
                for n in (wf.get("nodes") or []):
                    if not isinstance(n, dict) or n.get("type") != "timer":
                        continue
                    nid = str(n.get("id") or "").strip()
                    if not nid:
                        continue
                    if not _parse_bool(n.get("enabled"), True):
                        if n.get("timer_armed") or _safe_timer_ts(n.get("timer_target_ts")) > 0.0:
                            n["timer_armed"] = False
                            n["timer_target_ts"] = 0.0
                            changed = True
                        continue
                    if not (_parse_bool(n.get("auto_restart"), False) and _parse_bool(n.get("timer_armed"), False)):
                        continue
                    # Skip only if THIS specific Timer node already has an active run
                    already_active = any(
                        str(r.get("workflow_id") or "") == wid
                        and (str(r.get("timer_node_id") or "") == nid or nid in (r.get("active_nodes") or ()))
                        for r in self._active_runs_by_id.values()
                    )
                    if already_active:
                        continue
                    saved_ts = _safe_timer_ts(n.get("timer_target_ts"))
                    if saved_ts > now:
                        # Still valid: continue counting down remaining time!
                        target_ts = saved_ts
                        was_overdue = False
                    else:
                        # Overdue or None/0: schedule a fresh cycle with 15-60s startup jitter!
                        spec = _parse_timer_spec(str(n.get("system_prompt") or ""), now_ts=now)
                        j_lo, j_hi = self._timer_resume_jitter_range
                        jitter = random.uniform(float(j_lo), float(j_hi)) if float(j_hi) > float(j_lo) else float(j_lo)
                        target_ts = round(float(spec["target_ts"]) + max(0.0, jitter), 3)
                        n["timer_target_ts"] = target_ts
                        changed = True
                        was_overdue = True
                    to_launch.append((wid, nid, target_ts, was_overdue))
            if changed:
                self._save_workflows()

        for wid, nid, target_ts, was_overdue in to_launch:
            res = self.start_run(
                task_text=f"Auto-resume Timer ({nid})",
                force_dispatch=True,
                workflow_id=wid,
                node_id=nid,
                auto_select=False,
                background_timer=True,
            )
            resumed.append({
                "workflow_id": wid,
                "node_id": nid,
                "timer_target_ts": target_ts,
                "was_overdue": was_overdue,
                "started": bool(res.get("ok")),
                "run_id": str(res.get("run_id") or ""),
            })
        return resumed


    def _execute_timer_node(
        self,
        *,
        nid: str,
        node: dict[str, Any],
        wf: dict[str, Any],
        eff_run_id: str,
        combined_in: str,
        combined_media: list[dict[str, Any]],
        handoff_lbl: str,
        cancel_evt: threading.Event,
        is_cancelled: Callable[[], bool],
        exec_lock: threading.Lock,
        executed_timer_ids: set[str],
        node_outputs: dict[str, str],
        node_media: dict[str, list[dict[str, Any]]],
        completed_nodes: set[str],
        final_outputs: list[str],
        outgoing_for_port: Callable[[str, str], list[dict[str, Any]]],
        save_node_checkpoint: Callable[[dict[str, Any], str, list[dict[str, Any]]], None],
        exec_result: dict[str, Any],
    ) -> str:
        """Execute a `timer` node (`delay=` or `at=HH:MM`) outside active concurrency slots while sleeping."""
        with exec_lock:
            executed_timer_ids.add(nid)
        now_t = time.time()
        spec_src = str(node.get("system_prompt") or "").strip() or combined_in
        spec = _parse_timer_spec(spec_src, now_ts=now_t)
        existing_ts = _safe_timer_ts(node.get("timer_target_ts"))
        if existing_ts > now_t:
            target_ts = existing_ts
        else:
            target_ts = float(spec["target_ts"])
        with self._lock:
            node["timer_armed"] = True
            node["timer_target_ts"] = round(target_ts, 3)
            self._set_run_timer_sleeping_locked(wf["id"], True, run_id=eff_run_id)
            self._save_workflows()
        rem_init = max(0.0, target_ts - time.time())
        self._set_node_status(
            nid,
            "waiting_timer",
            self._t(
                "timer_status_waiting",
                spec=spec["label"],
                remaining=_format_timer_remaining(rem_init),
            ),
            wf=wf,
        )
        self._append_node_msg(
            nid,
            "system",
            f"Timer armed ({spec['label']}, target_ts={round(target_ts, 3)}, auto_restart={bool(node.get('auto_restart', False))}).",
            wf=wf,
        )
        tick_sec = max(0.02, float(self._timer_sleep_tick_sec or 0.5))
        last_ui_tick = time.monotonic()
        while True:
            if is_cancelled() or not bool(node.get("enabled", True)) or not bool(node.get("timer_armed", False)):
                with self._lock:
                    node["timer_armed"] = False
                    node["timer_target_ts"] = 0.0
                    self._set_run_timer_sleeping_locked(wf["id"], False, run_id=eff_run_id)
                    self._save_workflows()
                raise InterruptedError(self._t("timer_stopped_msg", title=node["title"]))
            rem_now = target_ts - time.time()
            if rem_now <= 0.0:
                break
            cancel_evt.wait(timeout=min(tick_sec, rem_now))
            if time.monotonic() - last_ui_tick >= 1.0:
                last_ui_tick = time.monotonic()
                self._set_node_status(
                    nid,
                    "waiting_timer",
                    self._t(
                        "timer_status_waiting",
                        spec=spec["label"],
                        remaining=_format_timer_remaining(max(0.0, target_ts - time.time())),
                    ),
                    wf=wf,
                )
        # Wake from hibernation: acquire a non-timer concurrency slot before firing downstream
        while True:
            if is_cancelled() or not bool(node.get("enabled", True)) or not bool(node.get("timer_armed", False)):
                with self._lock:
                    node["timer_armed"] = False
                    node["timer_target_ts"] = 0.0
                    self._set_run_timer_sleeping_locked(wf["id"], False, run_id=eff_run_id)
                    self._save_workflows()
                raise InterruptedError(self._t("timer_stopped_msg", title=node["title"]))
            acquired_slot = False
            aborted_under_lock = False
            with self._lock:
                if is_cancelled() or not bool(node.get("enabled", True)) or not bool(node.get("timer_armed", False)):
                    node["timer_armed"] = False
                    node["timer_target_ts"] = 0.0
                    self._set_run_timer_sleeping_locked(wf["id"], False, run_id=eff_run_id)
                    self._save_workflows()
                    aborted_under_lock = True
                elif self._active_non_timer_run_count_locked() < self._max_concurrent_runs:
                    self._set_run_timer_sleeping_locked(wf["id"], False, run_id=eff_run_id)
                    node["timer_target_ts"] = 0.0
                    node["timer_armed"] = bool(node.get("auto_restart", False))
                    self._save_workflows()
                    acquired_slot = True
            if aborted_under_lock:
                raise InterruptedError(self._t("timer_stopped_msg", title=node["title"]))
            if acquired_slot:
                break
            cancel_evt.wait(timeout=min(0.2, tick_sec))
        fired_txt = combined_in or f"Timer `{node['title']}` triggered ({spec['label']})."
        self._append_node_msg(
            nid,
            "handoff",
            self._t("timer_handoff_fired", spec=spec["label"]),
            meta={"handoff_label": handoff_lbl},
            wf=wf,
        )
        self._set_node_status(
            nid,
            "done",
            self._t("timer_status_fired", spec=spec["label"]),
            wf=wf,
        )
        with exec_lock:
            node_outputs[nid] = fired_txt
            completed_nodes.add(nid)
            if combined_media:
                node_media[nid] = list(combined_media)
        out_edges = outgoing_for_port(nid, "out")
        if out_edges:
            exec_result["next_edges"].extend(out_edges)
        else:
            with exec_lock:
                final_outputs.append(fired_txt)
        save_node_checkpoint(node, fired_txt, combined_media)
        self._emit_after_node_output(
            node_id=nid,
            node_type="timer",
            text=fired_txt,
            media=combined_media,
            wf=wf,
            extra={"spec": spec["label"], "auto_restart": bool(node.get("auto_restart", False))},
        )
        return fired_txt

    def _collect_rearm_targets_locked(
        self,
        wf: dict[str, Any],
        executed_timer_ids: set[str],
        *,
        user_stopped: bool,
        cancelled: bool,
        had_error: bool,
    ) -> list[tuple[str, str, float, bool]]:
        """Compute `unless-stopped` & Error/Crash Watchdog re-arm schedule for timers executed in this run."""
        rearm_targets: list[tuple[str, str, float, bool]] = []
        if user_stopped or cancelled or not executed_timer_ids:
            return rearm_targets
        changed_rearm = False
        for tn in (wf.get("nodes") or []):
            if (
                isinstance(tn, dict)
                and tn.get("type") == "timer"
                and str(tn.get("id") or "") in executed_timer_ids
                and _parse_bool(tn.get("enabled"), True)
                and _parse_bool(tn.get("auto_restart"), False)
                and _parse_bool(tn.get("timer_armed"), False)
            ):
                next_ts = compute_next_watchdog_target_ts(
                    str(tn.get("system_prompt") or ""),
                    had_error=had_error,
                    jitter_range=self._timer_error_jitter_range,
                )
                tn["timer_target_ts"] = round(next_ts, 3)
                tn["timer_armed"] = True
                changed_rearm = True
                rearm_targets.append((wf["id"], str(tn["id"]), tn["timer_target_ts"], had_error))
        if changed_rearm:
            self._save_workflows()
        return rearm_targets

    def _dispatch_rearm_targets(
        self,
        rearm_targets: list[tuple[str, str, float, bool]],
        final_error_msg: str = "",
    ) -> None:
        """Launch scheduled `unless-stopped` / Error Watchdog timer runs after the previous cycle exits."""
        for r_wid, r_nid, r_ts, is_err_watchdog in rearm_targets:
            reason_lbl = (
                f"Timer Error/Crash Watchdog · Tự hẹn lại sau lỗi ({_short_preview(final_error_msg, 80)})"
                if is_err_watchdog
                else "Timer unless-stopped · Hẹn chu kỳ kế tiếp"
            )
            self._append_timeline("system", reason_lbl, f"Node `{r_nid}` hẹn lại lúc {round(r_ts, 1)}.")
            self.start_run(
                task_text=f"Auto-restart Timer ({r_nid})",
                force_dispatch=True,
                workflow_id=r_wid,
                node_id=r_nid,
                auto_select=False,
                background_timer=True,
            )

