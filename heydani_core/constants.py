"""
Hey Dani Core — Constants, 12-Type Node Catalog, Models & 7-Language i18n (v1.1.44-nodegraph)
=============================================================================================
Standardized 12-Type Node Catalog shared across Desktop Public, Desktop Private, and Mobile:
    1. trigger  — Đầu vào · Hey Dani (Smart Root Conductor & Open Graph Architect)
    2. lead     — Điều phối nhánh (Domain Lead with dynamic ROUTE_CHILDREN fan-out)
    3. agent    — Thực thi nhánh (Antigravity 2.0 IDE or ACP CLI with per-node cwd/Model)
    4. tool     — Công cụ & MCP (Passive Tool/MCP attachment with live prompt injection & audit)
    5. review   — Kiểm duyệt & Lặp (QA Logic + Visual Verification; `approved` & `reject` ports)
    6. build    — Đóng gói & Build (Release packaging after QA Approved)
    7. gate     — Kiểm duyệt tay (Human Gate pause/continue anywhere in the graph)
    8. output   — Đầu ra · Tổng kết (Collects final outputs + media + optional voice readout)
    9. image    — Sinh ảnh (Storyboard & visual generation via CLI or Image API)
   10. api      — API Bên thứ 3 (Gemini API Key, OpenAI-compatible LLM, Voice/TTS, Image, HTTP)
   11. timer    — Hẹn giờ · Đếm ngược (delay= / at=HH:MM, unless-stopped auto-restart & watchdog)
   12. custom   — Node Tùy biến (Flexible custom node with user-defined prompt, cwd & runner)

100% Zero-PII, multi-OS (Windows / macOS / Linux), 7 languages (`en`, `vi`, `fr`, `de`, `ja`, `ko`, `zh`).
"""

from __future__ import annotations

import collections
import contextvars
import logging
import math
import os
import re
import signal
import subprocess
import threading
import time
from typing import Any

from .i18n_bridge import CORE_SUPPORTED_LANGS, core_t, normalize_core_lang
from .llm_fallback import FallbackValidationError, _validate_cooldown_sec

CORE_VERSION = "1.1.44"
CORE_ENGINE_VERSION = "1.1.44-nodegraph"

VALID_GATE_MODES: tuple[str, ...] = ("inherit", "auto", "heydani", "human")


def normalize_gate_mode(raw: Any) -> str:
    """Normalize a node's `gate_mode` to one of (`inherit`, `auto`, `heydani`, `human`)."""
    val = str(raw or "").strip().lower()
    return val if val in VALID_GATE_MODES else "inherit"


def _extract_cooldown_sec_from_payload(payload: dict[str, Any], *, allow_zero: bool = False) -> tuple[bool, int]:
    """Extract validated cooldown seconds from cooldown_sec, fallback_cooldown_sec, or cooldown_minutes."""
    if "cooldown_sec" in payload and payload.get("cooldown_sec") is not None:
        return True, _validate_cooldown_sec(payload["cooldown_sec"], allow_zero=allow_zero)
    if "fallback_cooldown_sec" in payload and payload.get("fallback_cooldown_sec") is not None:
        return True, _validate_cooldown_sec(payload["fallback_cooldown_sec"], allow_zero=allow_zero)
    if "cooldown_minutes" in payload and payload.get("cooldown_minutes") is not None:
        raw_cm = payload["cooldown_minutes"]
        if isinstance(raw_cm, bool):
            raise FallbackValidationError("cooldown_minutes must be an integer.", code="INVALID_COOLDOWN")
        try:
            cm_int = int(raw_cm)
        except Exception:
            raise FallbackValidationError("cooldown_minutes must be an integer.", code="INVALID_COOLDOWN")
        return True, _validate_cooldown_sec(cm_int * 60, allow_zero=allow_zero)
    return False, 0

logger = logging.getLogger("heydani_acp")

_ACP_WORKER_CID_LOCK = threading.Lock()
_ACP_WORKER_CIDS: set[str] = set()
_ACP_WORKER_CID_PREFIXES = ("acp_", "acp-", "acp_worker_", "node_")


# Token-Saving Inter-Node Communication Constants
ACP_COMPACT_TOKEN_THRESHOLD = 150_000
ACP_COMPACT_CHECKPOINT_CHARS = 1500
ACP_HANDOFF_MULTI_CAP = 1400
ACP_HANDOFF_SINGLE_CAP = 2200
ACP_MAX_FORWARD_MEDIA = 4
ACP_MAX_FINAL_MEDIA = 12
ACP_LANE_CACHE_MAX_CHARS = 2400
ACP_LANE_INDEX_MAX_CHARS = 950
ACP_LANE_CONTRACT_MAX_CHARS = 1100
ACP_LANE_HANDOFF_ITEM_CHARS = 280

# Token Saver Mode & CI/QA Optimization Constants (v1.1.32-nodegraph)

# Per-request device/tab workspace scope (auto-propagates into asyncio.to_thread)
ACP_REQ_CLIENT_ID: contextvars.ContextVar[str] = contextvars.ContextVar("acp_req_client_id", default="")
ACP_REQ_WORKFLOW_ID: contextvars.ContextVar[str] = contextvars.ContextVar("acp_req_workflow_id", default="")
ACP_REQ_RUN_ID: contextvars.ContextVar[str] = contextvars.ContextVar("acp_req_run_id", default="")
ACP_REQ_CANCEL_EVT: contextvars.ContextVar[threading.Event | None] = contextvars.ContextVar("acp_req_cancel_evt", default=None)


def set_acp_request_scope(client_id: str = "", workflow_id: str = "") -> tuple[contextvars.Token[str], contextvars.Token[str]]:
    t_cid = ACP_REQ_CLIENT_ID.set(str(client_id or "").strip()[:128])
    t_wid = ACP_REQ_WORKFLOW_ID.set(str(workflow_id or "").strip()[:128])
    return t_cid, t_wid


def reset_acp_request_scope(tokens: tuple[contextvars.Token[str], contextvars.Token[str]]) -> None:
    try:
        ACP_REQ_CLIENT_ID.reset(tokens[0])
    except Exception:
        pass
    try:
        ACP_REQ_WORKFLOW_ID.reset(tokens[1])
    except Exception:
        pass
TOKEN_SAVER_MAX_LOOPS = 2
TOKEN_SAVER_FLASH_MODEL_BY_TOOL: dict[str, str] = {
    "agy_acp": "gemini-3.8-flash-medium",
    "antigravity_ide": "gemini-3.8-flash-medium",
    "gemini_cli": "gemini-2.5-flash",
    "claude_cli": "claude-haiku-4-5",
    "codex_cli": "o4-mini",
}
ACP_CI_POLLING_GUIDANCE = (
    "\n\n=== QUY TẮC THEO DÕI CI / BUILD TIẾT KIỆM TOKEN ===\n"
    "- Khi chờ CI / GitHub Actions (`gh run view` / `gh run list` / remote build), TUYỆT ĐỐI KHÔNG gọi lặp lại từng tool-call ngắn mỗi 10-20s.\n"
    "- Thay vào đó, gom việc chờ vào ĐÚNG 1 vòng lặp shell duy nhất kiểm tra định kỳ mỗi 60-90s "
    "(ví dụ: `while true; do ...; sleep 75; done`) cho tới khi CI hoàn tất hoặc báo lỗi rồi mới trả kết quả."
)


def register_acp_worker_cid(cid: str | None) -> None:
    """Register a conversation/session ID owned by a background ACP graph worker."""
    clean = str(cid or "").strip()
    if not clean or clean in ("default", "new", "ui_active"):
        return
    with _ACP_WORKER_CID_LOCK:
        if len(_ACP_WORKER_CIDS) > 2048:
            _ACP_WORKER_CIDS.clear()
        _ACP_WORKER_CIDS.add(clean)


def is_acp_worker_cid(cid: str | None) -> bool:
    """Return True if `cid` belongs to a background ACP worker session (isolates TTS & music ducking)."""
    clean = str(cid or "").strip()
    if not clean:
        return False
    if clean.lower().startswith(_ACP_WORKER_CID_PREFIXES):
        return True
    with _ACP_WORKER_CID_LOCK:
        return clean in _ACP_WORKER_CIDS


CREATE_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000) if os.name == "nt" else 0


def _win_creation_kwargs() -> dict[str, Any]:
    return {"creationflags": CREATE_NO_WINDOW} if (os.name == "nt" and CREATE_NO_WINDOW) else {}


def _npm_bin_paths(names: list[str]) -> list[str]:
    out: list[str] = []
    appdata = os.environ.get("APPDATA", "")
    if appdata:
        for n in names:
            out.append(os.path.join(appdata, "npm", n))
    home = os.path.expanduser("~")
    for base in (
        os.path.join(home, ".npm-global", "bin"),
        os.path.join(home, ".local", "bin"),
        "/usr/local/bin",
        "/opt/homebrew/bin",
    ):
        for n in names:
            if not n.lower().endswith((".cmd", ".exe", ".bat")):
                out.append(os.path.join(base, n))
    return out

NODE_TYPE_CATALOG: list[dict[str, Any]] = [
    {
        "type": "trigger",
        "title": "Đầu vào · Hey Dani",
        "short_title": "Đầu vào",
        "icon": "trigger",
        "description": "Node gốc nhận lệnh giọng nói/chữ, tự dựng sơ đồ và định tuyến tổng",
        "inputs": [],
        "outputs": [{"id": "out", "label": "Nhiệm vụ"}],
        "singleton": True,
    },
    {
        "type": "lead",
        "title": "Điều phối nhánh (Lead)",
        "short_title": "Điều phối nhánh",
        "icon": "lead",
        "description": "Trưởng nhánh chia việc chi tiết cho các Node con (Core, UI, API...) và tự định tuyến nhánh con cần chạy",
        "inputs": [{"id": "in", "label": "Đầu vào"}],
        "outputs": [{"id": "out", "label": "Giao nhánh con"}],
    },
    {
        "type": "agent",
        "title": "Thực thi nhánh (Agent)",
        "short_title": "Thực thi nhánh",
        "icon": "agent",
        "description": "Chạy Antigravity 2.0 IDE hoặc CLI chuẩn ACP với thư mục cwd và Model riêng",
        "inputs": [{"id": "in", "label": "Đầu vào"}],
        "outputs": [{"id": "out", "label": "Kết quả"}],
    },
    {
        "type": "tool",
        "title": "Công cụ & MCP (Tool)",
        "short_title": "Công cụ / MCP",
        "icon": "tool",
        "description": "Gắn MCP, CI/CD, Playwright, Build CLI... vào Node thực thi/Build và tự xác minh có gọi thật không",
        "inputs": [{"id": "in", "label": "Gắn từ Node"}],
        "outputs": [],
    },
    {
        "type": "review",
        "title": "Kiểm duyệt & Lặp (QA)",
        "short_title": "Kiểm duyệt",
        "icon": "review",
        "description": "Kiểm thử logic + BẮT BUỘC chụp và mở xem ảnh thực tế (.png); Đạt đẩy sang Build/Đầu ra, Chưa đạt lặp sửa",
        "inputs": [{"id": "in", "label": "Đầu vào"}],
        "outputs": [
            {"id": "approved", "label": "Đạt"},
            {"id": "reject", "label": "Chưa đạt (Lặp)"},
        ],
    },
    {
        "type": "build",
        "title": "Đóng gói & Build",
        "short_title": "Đóng gói / Build",
        "icon": "build",
        "description": "Biên dịch và đóng gói bản phát hành (.exe, .dmg, .deb, .apk, Web...) sau khi QA Đạt",
        "inputs": [{"id": "in", "label": "Từ QA Đạt"}],
        "outputs": [{"id": "out", "label": "Bản Build"}],
    },
    {
        "type": "gate",
        "title": "Kiểm duyệt tay (Gate)",
        "short_title": "Kiểm duyệt tay",
        "icon": "gate",
        "description": "Tạm dừng luồng chờ bạn xác nhận trực tiếp trước khi phát hành / xuất bản",
        "inputs": [{"id": "in", "label": "Đầu vào"}],
        "outputs": [{"id": "out", "label": "Tiếp tục"}],
    },
    {
        "type": "output",
        "title": "Đầu ra · Tổng kết",
        "short_title": "Đầu ra",
        "icon": "output",
        "description": "Gom kết quả cuối cùng của Workflow, danh sách bản Build/ảnh kiểm chứng và đọc báo cáo tóm tắt",
        "inputs": [{"id": "in", "label": "Đầu vào"}],
        "outputs": [],
    },
    {
        "type": "image",
        "title": "Sinh ảnh (Image)",
        "short_title": "Sinh ảnh",
        "icon": "image",
        "description": "Chuyên tạo ảnh & storyboard qua Antigravity CLI (image-generator), Gemini API hoặc Image API",
        "inputs": [{"id": "in", "label": "Mô tả ảnh"}],
        "outputs": [{"id": "out", "label": "Ảnh & Đường dẫn"}],
    },
    {
        "type": "api",
        "title": "API Bên thứ 3",
        "short_title": "API Bên thứ 3",
        "icon": "api",
        "description": "Gọi API Key bên thứ 3: LLM, Voice/TTS, Tạo ảnh hoặc Webhook HTTP",
        "inputs": [{"id": "in", "label": "Đầu vào"}],
        "outputs": [{"id": "out", "label": "Kết quả"}],
    },
    {
        "type": "timer",
        "title": "Hẹn giờ · Đếm ngược (Timer)",
        "short_title": "Hẹn giờ",
        "icon": "timer",
        "description": "Đếm ngược theo delay= hoặc at=HH:MM rồi kích hoạt nhánh phía sau (hỗ trợ tự chạy lại unless-stopped)",
        "inputs": [{"id": "in", "label": "Đầu vào"}],
        "outputs": [{"id": "out", "label": "Khi đến giờ"}],
    },
    {
        "type": "custom",
        "title": "Node Tùy biến (Custom)",
        "short_title": "Tùy biến",
        "icon": "custom",
        "description": "Node mở rộng tùy biến theo yêu cầu riêng với prompt, thư mục cwd và công cụ linh hoạt",
        "inputs": [{"id": "in", "label": "Đầu vào"}],
        "outputs": [{"id": "out", "label": "Kết quả"}],
    },
]

NODE_TYPE_MAP = {item["type"]: item for item in NODE_TYPE_CATALOG}


def _parse_bool(val: Any, default: bool = False) -> bool:
    if val is None:
        return bool(default)
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        return bool(val)
    if isinstance(val, str):
        s = val.strip().lower()
        if s in ("false", "0", "off", "no", "n", "none", "null", ""):
            return False
        if s in ("true", "1", "on", "yes", "y"):
            return True
        return bool(default)
    return bool(val)


_ACP_CATALOG_I18N: dict[str, dict[str, dict[str, Any]]] = {
    "en": {
        "trigger": {
            "title": "Root Trigger · Hey Dani",
            "short_title": "Trigger",
            "description": "Root node receiving voice/text commands, auto-building the graph and routing tasks",
            "outputs": [{"id": "out", "label": "Task"}],
        },
        "lead": {
            "title": "Branch Lead (Lead)",
            "short_title": "Branch Lead",
            "description": "Domain lead breaking tasks down for child nodes (Core, UI, API...) and routing active branches",
            "inputs": [{"id": "in", "label": "Input"}],
            "outputs": [{"id": "out", "label": "Dispatch"}],
        },
        "agent": {
            "title": "Branch Worker (Agent)",
            "short_title": "Branch Worker",
            "description": "Runs Antigravity 2.0 IDE or ACP-compatible CLI with dedicated cwd and model",
            "inputs": [{"id": "in", "label": "Input"}],
            "outputs": [{"id": "out", "label": "Result"}],
        },
        "tool": {
            "title": "Tool & MCP (Tool)",
            "short_title": "Tool / MCP",
            "description": "Attaches MCP, CI/CD, Playwright, Build CLI... to Worker/Build nodes and verifies usage",
            "inputs": [{"id": "in", "label": "Attached"}],
        },
        "review": {
            "title": "Review & Loop (QA)",
            "short_title": "Review QA",
            "description": "Logic + visual screenshot verification (.png); Approved advances to Build/Output, Reject loops back",
            "inputs": [{"id": "in", "label": "Input"}],
            "outputs": [{"id": "approved", "label": "Approved"}, {"id": "reject", "label": "Reject (Loop)"}],
        },
        "build": {
            "title": "Package & Build",
            "short_title": "Package / Build",
            "description": "Compiles and packages release artifacts (.exe, .dmg, .deb, .apk, Web...) after QA Approved",
            "inputs": [{"id": "in", "label": "From QA"}],
            "outputs": [{"id": "out", "label": "Build"}],
        },
        "gate": {
            "title": "Human Gate (Gate)",
            "short_title": "Human Gate",
            "description": "Pauses the workflow for manual confirmation before releasing or publishing",
            "inputs": [{"id": "in", "label": "Input"}],
            "outputs": [{"id": "out", "label": "Continue"}],
        },
        "output": {
            "title": "Output · Summary",
            "short_title": "Output",
            "description": "Collects final workflow results, build artifacts/screenshots and optional summary readout",
            "inputs": [{"id": "in", "label": "Input"}],
        },
        "image": {
            "title": "Image Generator (Image)",
            "short_title": "Image Gen",
            "description": "Generates images & storyboards via Antigravity CLI (image-generator), Gemini API or Image API",
            "inputs": [{"id": "in", "label": "Prompt"}],
            "outputs": [{"id": "out", "label": "Image & Path"}],
        },
        "api": {
            "title": "Third-Party API",
            "short_title": "Third-Party API",
            "description": "Calls external API keys: LLM, Voice/TTS, Image generation or HTTP Webhook",
            "inputs": [{"id": "in", "label": "Input"}],
            "outputs": [{"id": "out", "label": "Result"}],
        },
        "timer": {
            "title": "Timer · Countdown (Timer)",
            "short_title": "Timer",
            "description": "Waits for delay= or at=HH:MM then triggers downstream nodes (supports unless-stopped auto-restart)",
            "inputs": [{"id": "in", "label": "Input"}],
            "outputs": [{"id": "out", "label": "On Trigger"}],
        },
        "custom": {
            "title": "Custom Node (Custom)",
            "short_title": "Custom",
            "description": "Flexible custom node with user-defined prompt, workspace cwd, and selectable runner",
            "inputs": [{"id": "in", "label": "Input"}],
            "outputs": [{"id": "out", "label": "Result"}],
        },
    },
    "fr": {
        "trigger": {
            "title": "Entrée · Hey Dani",
            "short_title": "Entrée",
            "description": "Noeud racine recevant les commandes vocales/texte, construisant le graphe et routant les tâches",
            "outputs": [{"id": "out", "label": "Tâche"}],
        },
        "lead": {
            "title": "Chef de branche (Lead)",
            "short_title": "Chef de branche",
            "description": "Répartit les tâches vers les noeuds enfants (Core, UI, API...) et route les branches actives",
            "inputs": [{"id": "in", "label": "Entrée"}],
            "outputs": [{"id": "out", "label": "Déléguer"}],
        },
        "agent": {
            "title": "Exécuteur (Agent)",
            "short_title": "Exécuteur",
            "description": "Exécute Antigravity 2.0 IDE ou un CLI compatible ACP avec dossier cwd et modèle dédiés",
            "inputs": [{"id": "in", "label": "Entrée"}],
            "outputs": [{"id": "out", "label": "Résultat"}],
        },
        "tool": {
            "title": "Outil & MCP (Tool)",
            "short_title": "Outil / MCP",
            "description": "Associe MCP, CI/CD, Playwright, Build CLI... aux noeuds d'exécution et vérifie leur usage",
            "inputs": [{"id": "in", "label": "Attaché"}],
        },
        "review": {
            "title": "Revue & Boucle (QA)",
            "short_title": "Revue QA",
            "description": "Contrôle logique + captures d'écran (.png) ; Validé poursuit vers Build/Sortie, Rejeté boucle",
            "inputs": [{"id": "in", "label": "Entrée"}],
            "outputs": [{"id": "approved", "label": "Validé"}, {"id": "reject", "label": "Rejeté (Boucle)"}],
        },
        "build": {
            "title": "Empaquetage & Build",
            "short_title": "Build",
            "description": "Compile et empaquette les livrables (.exe, .dmg, .deb, .apk, Web...) après validation QA",
            "inputs": [{"id": "in", "label": "Depuis QA"}],
            "outputs": [{"id": "out", "label": "Livrable"}],
        },
        "gate": {
            "title": "Validation manuelle (Gate)",
            "short_title": "Validation",
            "description": "Met le flux en pause en attendant votre confirmation avant la publication",
            "inputs": [{"id": "in", "label": "Entrée"}],
            "outputs": [{"id": "out", "label": "Continuer"}],
        },
        "output": {
            "title": "Sortie · Résumé",
            "short_title": "Sortie",
            "description": "Rassemble les résultats finaux du workflow, livrables et captures de contrôle",
            "inputs": [{"id": "in", "label": "Entrée"}],
        },
        "image": {
            "title": "Générateur d'images (Image)",
            "short_title": "Image",
            "description": "Crée des images et storyboards via Antigravity CLI (image-generator), Gemini API ou Image API",
            "inputs": [{"id": "in", "label": "Description"}],
            "outputs": [{"id": "out", "label": "Image & Chemin"}],
        },
        "api": {
            "title": "API tierce",
            "short_title": "API tierce",
            "description": "Appelle une API externe : LLM, Voix/TTS, génération d'images ou Webhook HTTP",
            "inputs": [{"id": "in", "label": "Entrée"}],
            "outputs": [{"id": "out", "label": "Résultat"}],
        },
        "timer": {
            "title": "Minuteur · Compte à rebours (Timer)",
            "short_title": "Minuteur",
            "description": "Attend delay= ou at=HH:MM puis déclenche les noeuds suivants (redémarrage auto unless-stopped)",
            "inputs": [{"id": "in", "label": "Entrée"}],
            "outputs": [{"id": "out", "label": "Au déclenchement"}],
        },
        "custom": {
            "title": "Noeud personnalisé (Custom)",
            "short_title": "Personnalisé",
            "description": "Noeud personnalisable avec prompt, répertoire cwd et outil au choix",
            "inputs": [{"id": "in", "label": "Entrée"}],
            "outputs": [{"id": "out", "label": "Résultat"}],
        },
    },
    "de": {
        "trigger": {
            "title": "Startknoten · Hey Dani",
            "short_title": "Start",
            "description": "Wurzelknoten für Sprach-/Textbefehle, automatischen Graphaufbau und Routing",
            "outputs": [{"id": "out", "label": "Aufgabe"}],
        },
        "lead": {
            "title": "Bereichsleitung (Lead)",
            "short_title": "Leitung",
            "description": "Verteilt Detailaufgaben an Unterknoten (Core, UI, API...) und steuert aktive Zweige",
            "inputs": [{"id": "in", "label": "Eingang"}],
            "outputs": [{"id": "out", "label": "Zuweisen"}],
        },
        "agent": {
            "title": "Ausführung (Agent)",
            "short_title": "Agent",
            "description": "Startet Antigravity 2.0 IDE oder ACP-kompatibles CLI mit eigenem cwd und Modell",
            "inputs": [{"id": "in", "label": "Eingang"}],
            "outputs": [{"id": "out", "label": "Ergebnis"}],
        },
        "tool": {
            "title": "Werkzeug & MCP (Tool)",
            "short_title": "Tool / MCP",
            "description": "Bindet MCP, CI/CD, Playwright, Build-CLI... an Arbeitsknoten und prüft die Nutzung",
            "inputs": [{"id": "in", "label": "Verbunden"}],
        },
        "review": {
            "title": "Prüfung & Schleife (QA)",
            "short_title": "QA-Prüfung",
            "description": "Logik- und Screenshot-Prüfung (.png); Freigegeben geht weiter, Abgelehnt wiederholt",
            "inputs": [{"id": "in", "label": "Eingang"}],
            "outputs": [{"id": "approved", "label": "Freigegeben"}, {"id": "reject", "label": "Abgelehnt (Schleife)"}],
        },
        "build": {
            "title": "Paketierung & Build",
            "short_title": "Build",
            "description": "Kompiliert und paketiert Releases (.exe, .dmg, .deb, .apk, Web...) nach QA-Freigabe",
            "inputs": [{"id": "in", "label": "Von QA"}],
            "outputs": [{"id": "out", "label": "Build"}],
        },
        "gate": {
            "title": "Manuelle Freigabe (Gate)",
            "short_title": "Freigabe",
            "description": "Pausiert den Workflow bis zur manuellen Bestätigung vor dem Release",
            "inputs": [{"id": "in", "label": "Eingang"}],
            "outputs": [{"id": "out", "label": "Weiter"}],
        },
        "output": {
            "title": "Ausgabe · Zusammenfassung",
            "short_title": "Ausgabe",
            "description": "Sammelt Endergebnisse, Build-Artefakte und Screenshots des Workflows",
            "inputs": [{"id": "in", "label": "Eingang"}],
        },
        "image": {
            "title": "Bildgenerator (Image)",
            "short_title": "Bild",
            "description": "Erstellt Bilder & Storyboards per Antigravity CLI (image-generator), Gemini API oder Image API",
            "inputs": [{"id": "in", "label": "Prompt"}],
            "outputs": [{"id": "out", "label": "Bild & Pfad"}],
        },
        "api": {
            "title": "Drittanbieter-API",
            "short_title": "Externe API",
            "description": "Ruft externe API-Schlüssel auf: LLM, Stimme/TTS, Bilderzeugung oder HTTP-Webhook",
            "inputs": [{"id": "in", "label": "Eingang"}],
            "outputs": [{"id": "out", "label": "Ergebnis"}],
        },
        "timer": {
            "title": "Timer · Countdown (Timer)",
            "short_title": "Timer",
            "description": "Wartet gemäß delay= oder at=HH:MM und startet Folgeknoten (Auto-Neustart unless-stopped)",
            "inputs": [{"id": "in", "label": "Eingang"}],
            "outputs": [{"id": "out", "label": "Bei Auslösung"}],
        },
        "custom": {
            "title": "Benutzerdefinierter Knoten (Custom)",
            "short_title": "Benutzerdef.",
            "description": "Flexibler benutzerdefinierter Knoten mit eigenem Prompt, cwd und Tool",
            "inputs": [{"id": "in", "label": "Eingabe"}],
            "outputs": [{"id": "out", "label": "Ergebnis"}],
        },
    },
    "ja": {
        "trigger": {
            "title": "入力トリガー · Hey Dani",
            "short_title": "トリガー",
            "description": "音声・テキスト指示を受け取り、グラフ構築と全体ルーティングを行うルートノード",
            "outputs": [{"id": "out", "label": "タスク"}],
        },
        "lead": {
            "title": "ブランチ統括 (Lead)",
            "short_title": "統括",
            "description": "子ノード (Core, UI, API...) に作業を分解し、実行ブランチを自動ルーティング",
            "inputs": [{"id": "in", "label": "入力"}],
            "outputs": [{"id": "out", "label": "割当"}],
        },
        "agent": {
            "title": "実行ワーカー (Agent)",
            "short_title": "ワーカー",
            "description": "専用 cwd とモデルで Antigravity 2.0 IDE または ACP 互換 CLI を実行",
            "inputs": [{"id": "in", "label": "入力"}],
            "outputs": [{"id": "out", "label": "結果"}],
        },
        "tool": {
            "title": "ツール & MCP (Tool)",
            "short_title": "ツール / MCP",
            "description": "MCP、CI/CD、Playwright、Build CLI 等を実行ノードに接続し利用履歴を監査",
            "inputs": [{"id": "in", "label": "接続元"}],
        },
        "review": {
            "title": "レビュー & ループ (QA)",
            "short_title": "レビュー QA",
            "description": "ロジック検証＋画面キャプチャ確認 (.png)。承認で次工程へ、差戻しで再修正ループ",
            "inputs": [{"id": "in", "label": "入力"}],
            "outputs": [{"id": "approved", "label": "承認"}, {"id": "reject", "label": "差戻し (ループ)"}],
        },
        "build": {
            "title": "パッケージ & ビルド",
            "short_title": "ビルド",
            "description": "QA 承認後にリリース成果物 (.exe, .dmg, .deb, .apk, Web...) をビルド",
            "inputs": [{"id": "in", "label": "QA 承認"}],
            "outputs": [{"id": "out", "label": "ビルド"}],
        },
        "gate": {
            "title": "手動承認ゲート (Gate)",
            "short_title": "承認ゲート",
            "description": "公開・リリース前にユーザー確認のためワークフローを一時停止",
            "inputs": [{"id": "in", "label": "入力"}],
            "outputs": [{"id": "out", "label": "続行"}],
        },
        "output": {
            "title": "出力 · サマリー",
            "short_title": "出力",
            "description": "最終結果、ビルド成果物、検証スクリーンショットを集約して要約",
            "inputs": [{"id": "in", "label": "入力"}],
        },
        "image": {
            "title": "画像生成 (Image)",
            "short_title": "画像生成",
            "description": "Antigravity CLI (image-generator)、Gemini API、または Image API で画像を生成",
            "inputs": [{"id": "in", "label": "プロンプト"}],
            "outputs": [{"id": "out", "label": "画像とパス"}],
        },
        "api": {
            "title": "外部 API",
            "short_title": "外部 API",
            "description": "外部 API キーで LLM、音声/TTS、画像生成、または HTTP Webhook を呼び出し",
            "inputs": [{"id": "in", "label": "入力"}],
            "outputs": [{"id": "out", "label": "結果"}],
        },
        "timer": {
            "title": "タイマー · カウントダウン (Timer)",
            "short_title": "タイマー",
            "description": "delay= または at=HH:MM まで待機してから後続ノードを起動 (unless-stopped 自動再予約対応)",
            "inputs": [{"id": "in", "label": "入力"}],
            "outputs": [{"id": "out", "label": "発火時"}],
        },
        "custom": {
            "title": "カスタムノード (Custom)",
            "short_title": "カスタム",
            "description": "独自のプロンプト・作業ディレクトリ・ツールを設定できる拡張ノード",
            "inputs": [{"id": "in", "label": "入力"}],
            "outputs": [{"id": "out", "label": "結果"}],
        },
    },
    "ko": {
        "trigger": {
            "title": "루트 트리거 · Hey Dani",
            "short_title": "트리거",
            "description": "음성/텍스트 명령을 받아 그래프를 구성하고 작업을 라우팅하는 루트 노드",
            "outputs": [{"id": "out", "label": "작업"}],
        },
        "lead": {
            "title": "브랜치 리더 (Lead)",
            "short_title": "브랜치 리더",
            "description": "하위 노드(Core, UI, API...)로 작업을 분배하고 실행 브랜치를 자동 라우팅",
            "inputs": [{"id": "in", "label": "입력"}],
            "outputs": [{"id": "out", "label": "배정"}],
        },
        "agent": {
            "title": "실행 워커 (Agent)",
            "short_title": "실행 워커",
            "description": "전용 cwd 및 모델로 Antigravity 2.0 IDE 또는 ACP 호환 CLI 실행",
            "inputs": [{"id": "in", "label": "입력"}],
            "outputs": [{"id": "out", "label": "결과"}],
        },
        "tool": {
            "title": "도구 & MCP (Tool)",
            "short_title": "도구 / MCP",
            "description": "MCP, CI/CD, Playwright, Build CLI 등을 실행 노드에 연결하고 호출 여부를 검증",
            "inputs": [{"id": "in", "label": "연결됨"}],
        },
        "review": {
            "title": "검수 & 루프 (QA)",
            "short_title": "검수 QA",
            "description": "로직 검증 및 실제 화면 캡처 확인(.png). 승인 시 다음 단계, 반려 시 자동 수정 루프",
            "inputs": [{"id": "in", "label": "입력"}],
            "outputs": [{"id": "approved", "label": "승인"}, {"id": "reject", "label": "반려 (루프)"}],
        },
        "build": {
            "title": "패키징 & 빌드",
            "short_title": "빌드",
            "description": "QA 승인 후 릴리스 패키지(.exe, .dmg, .deb, .apk, Web...) 컴파일 및 패키징",
            "inputs": [{"id": "in", "label": "QA 승인"}],
            "outputs": [{"id": "out", "label": "빌드"}],
        },
        "gate": {
            "title": "수동 승인 게이트 (Gate)",
            "short_title": "승인 게이트",
            "description": "배포/출시 전 사용자 직접 확인을 위해 워크플로를 일시 중지",
            "inputs": [{"id": "in", "label": "입력"}],
            "outputs": [{"id": "out", "label": "계속"}],
        },
        "output": {
            "title": "출력 · 요약",
            "short_title": "출력",
            "description": "최종 워크플로 결과, 빌드 산출물 및 검수 스크린샷을 종합",
            "inputs": [{"id": "in", "label": "입력"}],
        },
        "image": {
            "title": "이미지 생성 (Image)",
            "short_title": "이미지 생성",
            "description": "Antigravity CLI (image-generator), Gemini API 또는 Image API로 이미지 생성",
            "inputs": [{"id": "in", "label": "프롬프트"}],
            "outputs": [{"id": "out", "label": "이미지 및 경로"}],
        },
        "api": {
            "title": "서드파티 API",
            "short_title": "서드파티 API",
            "description": "외부 API 키 호출: LLM, 음성/TTS, 이미지 생성 또는 HTTP 웹훅",
            "inputs": [{"id": "in", "label": "입력"}],
            "outputs": [{"id": "out", "label": "결과"}],
        },
        "timer": {
            "title": "타이머 · 카운트다운 (Timer)",
            "short_title": "타이머",
            "description": "delay= 또는 at=HH:MM 대기 후 하위 노드를 실행 (unless-stopped 자동 재시작 지원)",
            "inputs": [{"id": "in", "label": "입력"}],
            "outputs": [{"id": "out", "label": "실행 시"}],
        },
        "custom": {
            "title": "사용자 정의 노드 (Custom)",
            "short_title": "사용자 정의",
            "description": "사용자 프롬프트, 작업 디렉터리 및 도구를 유연하게 설정하는 확장 노드",
            "inputs": [{"id": "in", "label": "입력"}],
            "outputs": [{"id": "out", "label": "결과"}],
        },
    },
    "zh": {
        "trigger": {
            "title": "根触发器 · Hey Dani",
            "short_title": "触发器",
            "description": "接收语音/文本指令、自动构建流程图并调度总路由的根节点",
            "outputs": [{"id": "out", "label": "任务"}],
        },
        "lead": {
            "title": "分支调度 (Lead)",
            "short_title": "分支调度",
            "description": "向子节点 (Core、UI、API...) 拆分任务并自动路由需要执行的分支",
            "inputs": [{"id": "in", "label": "输入"}],
            "outputs": [{"id": "out", "label": "派发"}],
        },
        "agent": {
            "title": "分支执行 (Agent)",
            "short_title": "分支执行",
            "description": "使用独立工作目录和模型运行 Antigravity 2.0 IDE 或兼容 ACP 的 CLI",
            "inputs": [{"id": "in", "label": "输入"}],
            "outputs": [{"id": "out", "label": "结果"}],
        },
        "tool": {
            "title": "工具与 MCP (Tool)",
            "short_title": "工具 / MCP",
            "description": "为执行/构建节点挂载 MCP、CI/CD、Playwright、Build CLI 并校验实际调用",
            "inputs": [{"id": "in", "label": "已挂载"}],
        },
        "review": {
            "title": "审查与循环 (QA)",
            "short_title": "审查 QA",
            "description": "逻辑检查与实景截图验收 (.png)；通过进入构建/输出，未通过自动循环修复",
            "inputs": [{"id": "in", "label": "输入"}],
            "outputs": [{"id": "approved", "label": "通过"}, {"id": "reject", "label": "打回 (循环)"}],
        },
        "build": {
            "title": "打包与构建",
            "short_title": "构建",
            "description": "QA 通过后编译并打包发布产物 (.exe、.dmg、.deb、.apk、Web...)",
            "inputs": [{"id": "in", "label": "来自 QA"}],
            "outputs": [{"id": "out", "label": "构建产物"}],
        },
        "gate": {
            "title": "人工审批 (Gate)",
            "short_title": "人工审批",
            "description": "在发布或部署前暂停流程，等待用户手动确认继续",
            "inputs": [{"id": "in", "label": "输入"}],
            "outputs": [{"id": "out", "label": "继续"}],
        },
        "output": {
            "title": "输出 · 总结",
            "short_title": "输出",
            "description": "汇总工作流最终结果、构建产物列表与验收截图",
            "inputs": [{"id": "in", "label": "输入"}],
        },
        "image": {
            "title": "图像生成 (Image)",
            "short_title": "图像生成",
            "description": "通过 Antigravity CLI (image-generator)、Gemini API 或 Image API 生成图像与分镜",
            "inputs": [{"id": "in", "label": "提示词"}],
            "outputs": [{"id": "out", "label": "图像与路径"}],
        },
        "api": {
            "title": "第三方 API",
            "short_title": "第三方 API",
            "description": "调用外部 API 密钥：LLM、语音/TTS、图像生成或 HTTP Webhook",
            "inputs": [{"id": "in", "label": "输入"}],
            "outputs": [{"id": "out", "label": "结果"}],
        },
        "timer": {
            "title": "定时器 · 倒计时 (Timer)",
            "short_title": "定时器",
            "description": "按 delay= 或 at=HH:MM 倒计时后触发下游节点（支持 unless-stopped 自动重启）",
            "inputs": [{"id": "in", "label": "输入"}],
            "outputs": [{"id": "out", "label": "触发时"}],
        },
        "custom": {
            "title": "自定义节点 (Custom)",
            "short_title": "自定义",
            "description": "可自由配置提示词、工作目录与执行工具的自定义扩展节点",
            "inputs": [{"id": "in", "label": "输入"}],
            "outputs": [{"id": "out", "label": "结果"}],
        },
    },
}

_ACP_TEXT_I18N: dict[str, dict[str, str]] = {
    "vi": {
        "status_connected": "Đang nối",
        "status_installed_closed": "Đã cài · Chưa mở",
        "status_not_installed": "Chưa cài",
        "status_acp_ready_key": "ACP sẵn sàng (API Key)",
        "status_need_gemini_key": "Cần gắn Gemini API Key",
        "status_acp_ready": "ACP sẵn sàng",
        "status_api_key_ready": "API Key sẵn sàng",
        "status_api_ready": "API sẵn sàng",
        "status_api_key_missing": "Thiếu API Key",
        "desc_ide": "IDE Antigravity 2.0 đang mở trên PC",
        "desc_agy_acp": "ACP chuẩn từ Antigravity CLI (Claude 5.5, Gemini 4, GPT-OSS)",
        "desc_gemini_acp": "Google Gemini CLI chạy qua GEMINI_API_KEY",
        "desc_claude_acp": "Anthropic Claude Code qua ACP adapter",
        "desc_codex_acp": "OpenAI Codex CLI qua ACP adapter",
        "desc_opencode_acp": "OpenCode chuẩn ACP",
        "desc_goose_acp": "Block Goose chuẩn ACP",
        "desc_auggie_acp": "Augment Auggie chuẩn ACP",
        "name_gemini_direct": "Gemini API (Trực tiếp)",
        "desc_gemini_direct": "Gọi trực tiếp Google Gemini REST API bằng GEMINI_API_KEY",
        "desc_third_party_api": "API bên thứ 3 ({kind})",
        "timeline_title": "Dòng chỉ huy tổng",
        "direct_chat_suffix": "Trò chuyện 1-1",
        "node_not_found": "Không tìm thấy Node: {node_id}",
        "drive_label": "Ổ đĩa {drive}:",
        "dir_not_found": "Thư mục không tồn tại: {path}",
        "dir_no_permission": "Không có quyền đọc thư mục này.",
        "invalid_folder_name": "Tên thư mục không hợp lệ.",
        "mkdir_failed": "Không tạo được thư mục: {err}",
        "invalid_payload": "Dữ liệu không hợp lệ.",
        "missing_connector_id": "Thiếu connector_id.",
        "connector_not_found": "Không tìm thấy kết nối.",
        "cannot_delete_builtin_connector": "Không thể xóa kết nối mặc định cục bộ.",
        "connector_not_found_id": "Không tìm thấy kết nối: {cid}",
        "wf_running_before_create": "Đang có Workflow chạy, hãy dừng trước khi tạo mới.",
        "wf_running_before_switch": "Hãy dừng Workflow đang chạy trước khi chuyển.",
        "wf_not_found": "Không tìm thấy Workflow.",
        "wf_running_before_delete": "Hãy dừng Workflow trước khi xóa.",
        "wf_keep_at_least_one": "Cần giữ ít nhất 1 Workflow.",
        "missing_payload": "Thiếu dữ liệu.",
        "node_not_found_short": "Không tìm thấy Node.",
        "cannot_delete_trigger": "Không thể xóa Node Đầu vào gốc.",
        "cannot_self_connect": "Không thể tự nối một Node vào chính nó.",
        "edge_nodes_missing": "Node nguồn hoặc đích không tồn tại.",
        "cannot_connect_to_trigger": "Không thể nối dây vào cổng vào của Node Đầu vào gốc.",
        "node_no_output_port": "Node Đầu ra hoặc Công cụ không có cổng xuất.",
        "perm_expired": "Yêu cầu duyệt không còn hiệu lực.",
        "no_pending_gate": "Hiện không có chốt duyệt nào đang chờ.",
        "task_empty": "Nội dung nhiệm vụ đang trống.",
        "wf_running_stop_first": "Workflow đang chạy dở. Hãy bấm Dừng trước khi giao việc mới.",
        "wf_running_before_resume": "Workflow đang chạy. Hãy dừng trước khi tiếp tục.",
        "no_valid_resume_node": "Không tìm thấy Node hợp lệ để chạy tiếp.",
        "no_pending_resume_step": "Không có bước dang dở nào để tiếp tục. Bạn có thể chọn chạy từ một Node cụ thể.",
        "no_graph_undo_snap": "Chưa có mốc hoàn tác sơ đồ nào trong phiên này.",
        "message_empty": "Nội dung tin nhắn đang trống.",
        "group_cycle_detected": "Phát hiện vòng lặp lồng Nhóm Điều phối khi gán '{node_id}' vào '{target_id}'.",
        "invalid_group_id": "Không tìm thấy Nhóm Điều phối đích: {target_id}",
        "invalid_group_target": "Không thể dùng Node Đầu vào gốc làm Nhóm Điều phối.",
        "timer_status_waiting": "Đang hẹn giờ ({spec} · còn {remaining})",
        "timer_status_stopped": "Đã dừng hẹn giờ",
        "timer_status_disabled": "Đã tắt hẹn giờ",
        "timer_status_fired": "Đã kích hoạt ({spec})",
        "timer_handoff_fired": "Đã đến giờ ({spec}) -> kích hoạt nhánh phía sau.",
        "timer_stopped_msg": "Đã dừng hẹn giờ {title}.",
    },
    "en": {
        "status_connected": "Connected",
        "status_installed_closed": "Installed · Closed",
        "status_not_installed": "Not installed",
        "status_acp_ready_key": "ACP ready (API Key)",
        "status_need_gemini_key": "Gemini API Key required",
        "status_acp_ready": "ACP ready",
        "status_api_key_ready": "API Key ready",
        "status_api_ready": "API ready",
        "status_api_key_missing": "API Key missing",
        "desc_ide": "Antigravity 2.0 IDE running on PC",
        "desc_agy_acp": "Native ACP via Antigravity CLI (Claude 5.5, Gemini 4, GPT-OSS)",
        "desc_gemini_acp": "Google Gemini CLI powered by GEMINI_API_KEY",
        "desc_claude_acp": "Anthropic Claude Code via ACP adapter",
        "desc_codex_acp": "OpenAI Codex CLI via ACP adapter",
        "desc_opencode_acp": "OpenCode native ACP CLI",
        "desc_goose_acp": "Block Goose native ACP CLI",
        "desc_auggie_acp": "Augment Auggie native ACP CLI",
        "name_gemini_direct": "Gemini API (Direct)",
        "desc_gemini_direct": "Direct Google Gemini REST API via GEMINI_API_KEY",
        "desc_third_party_api": "Third-party API ({kind})",
        "timeline_title": "Command Timeline",
        "direct_chat_suffix": "Direct 1-on-1 Chat",
        "node_not_found": "Node not found: {node_id}",
        "drive_label": "Drive {drive}:",
        "dir_not_found": "Folder not found: {path}",
        "dir_no_permission": "Permission denied to read this folder.",
        "invalid_folder_name": "Invalid folder name.",
        "mkdir_failed": "Failed to create folder: {err}",
        "invalid_payload": "Invalid request payload.",
        "missing_connector_id": "Missing connector_id.",
        "connector_not_found": "Connection not found.",
        "cannot_delete_builtin_connector": "Cannot delete built-in local connection.",
        "connector_not_found_id": "Connection not found: {cid}",
        "wf_running_before_create": "A Workflow is running. Please stop it before creating a new one.",
        "wf_running_before_switch": "Please stop the running Workflow before switching.",
        "wf_not_found": "Workflow not found.",
        "wf_running_before_delete": "Please stop the Workflow before deleting.",
        "wf_keep_at_least_one": "At least one Workflow must be kept.",
        "missing_payload": "Missing payload.",
        "node_not_found_short": "Node not found.",
        "cannot_delete_trigger": "Cannot delete the Root Trigger node.",
        "cannot_self_connect": "Cannot connect a node to itself.",
        "edge_nodes_missing": "Source or target node does not exist.",
        "cannot_connect_to_trigger": "Cannot connect an edge into the Root Trigger input port.",
        "node_no_output_port": "Output or Tool nodes do not have an output port.",
        "perm_expired": "Approval request is no longer active.",
        "no_pending_gate": "No approval gate is currently pending.",
        "task_empty": "Task content is empty.",
        "wf_running_stop_first": "Workflow is currently running. Please stop it before starting a new task.",
        "wf_running_before_resume": "Workflow is running. Please stop it before resuming.",
        "no_valid_resume_node": "No valid node found to resume from.",
        "no_pending_resume_step": "No pending step to resume. You can select a specific node to run from.",
        "no_graph_undo_snap": "No graph undo snapshot is available in this session yet.",
        "message_empty": "Message content is empty.",
        "group_cycle_detected": "Circular Node Group nesting detected when assigning '{node_id}' to '{target_id}'.",
        "invalid_group_id": "Target Node Group not found: {target_id}",
        "invalid_group_target": "Root Trigger node cannot be used as a Node Group container.",
        "timer_status_waiting": "Scheduled ({spec} · {remaining} left)",
        "timer_status_stopped": "Timer stopped",
        "timer_status_disabled": "Timer disabled",
        "timer_status_fired": "Triggered ({spec})",
        "timer_handoff_fired": "Timer reached ({spec}) -> triggering downstream branch.",
        "timer_stopped_msg": "Timer {title} stopped.",
    },
    "fr": {
        "status_connected": "Connecté",
        "status_installed_closed": "Installé · Fermé",
        "status_not_installed": "Non installé",
        "status_acp_ready_key": "ACP prêt (Clé API)",
        "status_need_gemini_key": "Clé API Gemini requise",
        "status_acp_ready": "ACP prêt",
        "status_api_key_ready": "Clé API prête",
        "status_api_ready": "API prête",
        "status_api_key_missing": "Clé API manquante",
        "desc_ide": "IDE Antigravity 2.0 ouvert sur le PC",
        "desc_agy_acp": "ACP natif via Antigravity CLI (Claude 5.5, Gemini 4, GPT-OSS)",
        "desc_gemini_acp": "Google Gemini CLI via GEMINI_API_KEY",
        "desc_claude_acp": "Anthropic Claude Code via adaptateur ACP",
        "desc_codex_acp": "OpenAI Codex CLI via adaptateur ACP",
        "desc_opencode_acp": "OpenCode CLI ACP natif",
        "desc_goose_acp": "Block Goose CLI ACP natif",
        "desc_auggie_acp": "Augment Auggie CLI ACP natif",
        "name_gemini_direct": "Gemini API (Direct)",
        "desc_gemini_direct": "Appel direct API REST Google Gemini via GEMINI_API_KEY",
        "desc_third_party_api": "API tierce ({kind})",
        "timeline_title": "Chronologie de commande",
        "direct_chat_suffix": "Discussion directe",
        "node_not_found": "Noeud introuvable : {node_id}",
        "drive_label": "Disque {drive}:",
        "dir_not_found": "Dossier introuvable : {path}",
        "dir_no_permission": "Accès refusé pour lire ce dossier.",
        "invalid_folder_name": "Nom de dossier invalide.",
        "mkdir_failed": "Impossible de créer le dossier : {err}",
        "invalid_payload": "Données de requête invalides.",
        "missing_connector_id": "Identifiant connector_id manquant.",
        "connector_not_found": "Connexion introuvable.",
        "cannot_delete_builtin_connector": "Impossible de supprimer la connexion locale intégrée.",
        "connector_not_found_id": "Connexion introuvable : {cid}",
        "wf_running_before_create": "Un Workflow est en cours. Arrêtez-le avant d'en créer un nouveau.",
        "wf_running_before_switch": "Arrêtez le Workflow en cours avant de changer.",
        "wf_not_found": "Workflow introuvable.",
        "wf_running_before_delete": "Arrêtez le Workflow avant de le supprimer.",
        "wf_keep_at_least_one": "Au moins un Workflow doit être conservé.",
        "missing_payload": "Données manquantes.",
        "node_not_found_short": "Noeud introuvable.",
        "cannot_delete_trigger": "Impossible de supprimer le noeud Déclencheur racine.",
        "cannot_self_connect": "Impossible de connecter un noeud à lui-même.",
        "edge_nodes_missing": "Le noeud source ou cible n'existe pas.",
        "cannot_connect_to_trigger": "Impossible de connecter un lien à l'entrée du Déclencheur racine.",
        "node_no_output_port": "Les noeuds Sortie ou Outil n'ont pas de port de sortie.",
        "perm_expired": "La demande d'approbation n'est plus active.",
        "no_pending_gate": "Aucune étape de validation n'est en attente.",
        "task_empty": "Le contenu de la tâche est vide.",
        "wf_running_stop_first": "Un Workflow est en cours. Arrêtez-le avant de lancer une nouvelle tâche.",
        "wf_running_before_resume": "Le Workflow est en cours. Arrêtez-le avant de reprendre.",
        "no_valid_resume_node": "Aucun noeud valide trouvé pour reprendre.",
        "no_pending_resume_step": "Aucune étape en attente à reprendre. Vous pouvez sélectionner un noeud précis.",
        "no_graph_undo_snap": "Aucun point d'annulation de graphe n'est disponible dans cette session.",
        "message_empty": "Le contenu du message est vide.",
        "group_cycle_detected": "Boucle détectée dans l'imbrication de Groupe de noeuds entre '{node_id}' et '{target_id}'.",
        "invalid_group_id": "Groupe de noeuds cible introuvable : {target_id}",
        "invalid_group_target": "Le Déclencheur racine ne peut pas servir de Groupe de noeuds.",
        "timer_status_waiting": "Programmé ({spec} · {remaining} restant)",
        "timer_status_stopped": "Minuteur arrêté",
        "timer_status_disabled": "Minuteur désactivé",
        "timer_status_fired": "Déclenché ({spec})",
        "timer_handoff_fired": "Heure atteinte ({spec}) -> déclenchement de la branche suivante.",
        "timer_stopped_msg": "Minuteur {title} arrêté.",
    },
    "de": {
        "status_connected": "Verbunden",
        "status_installed_closed": "Installiert · Geschlossen",
        "status_not_installed": "Nicht installiert",
        "status_acp_ready_key": "ACP bereit (API-Key)",
        "status_need_gemini_key": "Gemini-API-Key erforderlich",
        "status_acp_ready": "ACP bereit",
        "status_api_key_ready": "API-Key bereit",
        "status_api_ready": "API bereit",
        "status_api_key_missing": "API-Key fehlt",
        "desc_ide": "Antigravity 2.0 IDE auf dem PC aktiv",
        "desc_agy_acp": "Natives ACP über Antigravity CLI (Claude 5.5, Gemini 4, GPT-OSS)",
        "desc_gemini_acp": "Google Gemini CLI mit GEMINI_API_KEY",
        "desc_claude_acp": "Anthropic Claude Code über ACP-Adapter",
        "desc_codex_acp": "OpenAI Codex CLI über ACP-Adapter",
        "desc_opencode_acp": "OpenCode natives ACP-CLI",
        "desc_goose_acp": "Block Goose natives ACP-CLI",
        "desc_auggie_acp": "Augment Auggie natives ACP-CLI",
        "name_gemini_direct": "Gemini API (Direkt)",
        "desc_gemini_direct": "Direkter Aufruf der Google Gemini REST-API via GEMINI_API_KEY",
        "desc_third_party_api": "Drittanbieter-API ({kind})",
        "timeline_title": "Befehlsverlauf",
        "direct_chat_suffix": "Direktchat",
        "node_not_found": "Knoten nicht gefunden: {node_id}",
        "drive_label": "Laufwerk {drive}:",
        "dir_not_found": "Ordner nicht gefunden: {path}",
        "dir_no_permission": "Keine Leseberechtigung für diesen Ordner.",
        "invalid_folder_name": "Ungültiger Ordnername.",
        "mkdir_failed": "Ordner konnte nicht erstellt werden: {err}",
        "invalid_payload": "Ungültige Anfragedaten.",
        "missing_connector_id": "Fehlende connector_id.",
        "connector_not_found": "Verbindung nicht gefunden.",
        "cannot_delete_builtin_connector": "Integrierte lokale Verbindung kann nicht gelöscht werden.",
        "connector_not_found_id": "Verbindung nicht gefunden: {cid}",
        "wf_running_before_create": "Ein Workflow läuft. Bitte zuerst stoppen, bevor ein neuer erstellt wird.",
        "wf_running_before_switch": "Bitte den laufenden Workflow vor dem Wechseln stoppen.",
        "wf_not_found": "Workflow nicht gefunden.",
        "wf_running_before_delete": "Bitte den Workflow vor dem Löschen stoppen.",
        "wf_keep_at_least_one": "Mindestens ein Workflow muss erhalten bleiben.",
        "missing_payload": "Fehlende Daten.",
        "node_not_found_short": "Knoten nicht gefunden.",
        "cannot_delete_trigger": "Der Startknoten kann nicht gelöscht werden.",
        "cannot_self_connect": "Ein Knoten kann nicht mit sich selbst verbunden werden.",
        "edge_nodes_missing": "Quell- oder Zielknoten existiert nicht.",
        "cannot_connect_to_trigger": "Eine Verbindung zum Eingang des Startknotens ist nicht möglich.",
        "node_no_output_port": "Ausgabe- oder Werkzeugknoten haben keinen Ausgangsport.",
        "perm_expired": "Freigabeanfrage ist nicht mehr aktiv.",
        "no_pending_gate": "Derzeit wartet kein Freigabeschritt.",
        "task_empty": "Aufgabeninhalt ist leer.",
        "wf_running_stop_first": "Workflow läuft derzeit. Bitte zuerst stoppen, bevor eine neue Aufgabe gestartet wird.",
        "wf_running_before_resume": "Workflow läuft. Bitte vor dem Fortsetzen stoppen.",
        "no_valid_resume_node": "Kein gültiger Knoten zum Fortsetzen gefunden.",
        "no_pending_resume_step": "Kein offener Schritt zum Fortsetzen. Wählen Sie einen bestimmten Knoten aus.",
        "no_graph_undo_snap": "In dieser Sitzung ist noch kein Graph-Wiederherstellungspunkt verfügbar.",
        "message_empty": "Nachrichteninhalt ist leer.",
        "group_cycle_detected": "Zyklische Verschachtelung der Knotengruppe zwischen '{node_id}' und '{target_id}' erkannt.",
        "invalid_group_id": "Ziel-Knotengruppe nicht gefunden: {target_id}",
        "invalid_group_target": "Der Startknoten kann nicht als Knotengruppe verwendet werden.",
        "timer_status_waiting": "Geplant ({spec} · noch {remaining})",
        "timer_status_stopped": "Timer gestoppt",
        "timer_status_disabled": "Timer deaktiviert",
        "timer_status_fired": "Ausgelöst ({spec})",
        "timer_handoff_fired": "Zeit erreicht ({spec}) -> nachgelagerter Zweig wird ausgelöst.",
        "timer_stopped_msg": "Timer {title} gestoppt.",
    },
    "ja": {
        "status_connected": "接続済み",
        "status_installed_closed": "導入済み · 未起動",
        "status_not_installed": "未インストール",
        "status_acp_ready_key": "ACP 準備完了 (API キー)",
        "status_need_gemini_key": "Gemini API キーが必要",
        "status_acp_ready": "ACP 準備完了",
        "status_api_key_ready": "API キー準備完了",
        "status_api_ready": "API 準備完了",
        "status_api_key_missing": "API キー未設定",
        "desc_ide": "PC で起動中の Antigravity 2.0 IDE",
        "desc_agy_acp": "Antigravity CLI 標準 ACP (Claude 5.5, Gemini 4, GPT-OSS)",
        "desc_gemini_acp": "GEMINI_API_KEY で動作する Google Gemini CLI",
        "desc_claude_acp": "ACP アダプタ経由の Anthropic Claude Code",
        "desc_codex_acp": "ACP アダプタ経由の OpenAI Codex CLI",
        "desc_opencode_acp": "OpenCode 標準 ACP CLI",
        "desc_goose_acp": "Block Goose 標準 ACP CLI",
        "desc_auggie_acp": "Augment Auggie 標準 ACP CLI",
        "name_gemini_direct": "Gemini API (直接)",
        "desc_gemini_direct": "GEMINI_API_KEY で Google Gemini REST API を直接呼び出し",
        "desc_third_party_api": "外部 API ({kind})",
        "timeline_title": "コマンドタイムライン",
        "direct_chat_suffix": "1対1チャット",
        "node_not_found": "ノードが見つかりません: {node_id}",
        "drive_label": "ドライブ {drive}:",
        "dir_not_found": "フォルダが見つかりません: {path}",
        "dir_no_permission": "このフォルダを読み取る権限がありません。",
        "invalid_folder_name": "フォルダ名が無効です。",
        "mkdir_failed": "フォルダを作成できませんでした: {err}",
        "invalid_payload": "リクエストデータが無効です。",
        "missing_connector_id": "connector_id が指定されていません。",
        "connector_not_found": "接続が見つかりません。",
        "cannot_delete_builtin_connector": "組み込みのローカル接続は削除できません。",
        "connector_not_found_id": "接続が見つかりません: {cid}",
        "wf_running_before_create": "ワークフロー実行中です。新規作成する前に停止してください。",
        "wf_running_before_switch": "切り替える前に実行中のワークフローを停止してください。",
        "wf_not_found": "ワークフローが見つかりません。",
        "wf_running_before_delete": "削除する前にワークフローを停止してください。",
        "wf_keep_at_least_one": "少なくとも1つのワークフローを保持する必要があります。",
        "missing_payload": "データが不足しています。",
        "node_not_found_short": "ノードが見つかりません。",
        "cannot_delete_trigger": "ルートトリガーノードは削除できません。",
        "cannot_self_connect": "ノードを自分自身に接続することはできません。",
        "edge_nodes_missing": "接続元または接続先のノードが存在しません。",
        "cannot_connect_to_trigger": "ルートトリガーの入力ポートには接続できません。",
        "node_no_output_port": "出力ノードおよびツールノードには出力ポートがありません。",
        "perm_expired": "承認リクエストはすでに期限切れです。",
        "no_pending_gate": "現在待機中の承認ゲートはありません。",
        "task_empty": "タスク内容が空です。",
        "wf_running_stop_first": "ワークフロー実行中です。新しいタスクを開始する前に停止してください。",
        "wf_running_before_resume": "ワークフロー実行中です。再開する前に停止してください。",
        "no_valid_resume_node": "再開可能な有効なノードが見つかりません。",
        "no_pending_resume_step": "再開可能な中断ステップがありません。特定のノードを選択して実行できます。",
        "no_graph_undo_snap": "このセッションで元に戻せるグラフ履歴はまだありません。",
        "message_empty": "メッセージ内容が空です。",
        "group_cycle_detected": "ノード '{node_id}' を '{target_id}' に割り当てるとノードグループの循環参照が発生します。",
        "invalid_group_id": "対象のノードグループが見つかりません: {target_id}",
        "invalid_group_target": "ルートトリガーノードはノードグループとして使用できません。",
        "timer_status_waiting": "タイマー待機中 ({spec} · 残り {remaining})",
        "timer_status_stopped": "タイマーを停止しました",
        "timer_status_disabled": "タイマーを無効化しました",
        "timer_status_fired": "トリガー済み ({spec})",
        "timer_handoff_fired": "設定時刻に到達 ({spec}) -> 後続ブランチを起動します。",
        "timer_stopped_msg": "タイマー {title} を停止しました。",
    },
    "ko": {
        "status_connected": "연결됨",
        "status_installed_closed": "설치됨 · 닫힘",
        "status_not_installed": "미설치",
        "status_acp_ready_key": "ACP 준비됨 (API 키)",
        "status_need_gemini_key": "Gemini API 키 필요",
        "status_acp_ready": "ACP 준비됨",
        "status_api_key_ready": "API 키 준비됨",
        "status_api_ready": "API 준비됨",
        "status_api_key_missing": "API 키 누락",
        "desc_ide": "PC에서 실행 중인 Antigravity 2.0 IDE",
        "desc_agy_acp": "Antigravity CLI 표준 ACP (Claude 5.5, Gemini 4, GPT-OSS)",
        "desc_gemini_acp": "GEMINI_API_KEY 기반 Google Gemini CLI",
        "desc_claude_acp": "ACP 어댑터 기반 Anthropic Claude Code",
        "desc_codex_acp": "ACP 어댑터 기반 OpenAI Codex CLI",
        "desc_opencode_acp": "OpenCode 표준 ACP CLI",
        "desc_goose_acp": "Block Goose 표준 ACP CLI",
        "desc_auggie_acp": "Augment Auggie 표준 ACP CLI",
        "name_gemini_direct": "Gemini API (직접)",
        "desc_gemini_direct": "GEMINI_API_KEY로 Google Gemini REST API 직접 호출",
        "desc_third_party_api": "서드파티 API ({kind})",
        "timeline_title": "명령 타임라인",
        "direct_chat_suffix": "1:1 직접 채팅",
        "node_not_found": "노드를 찾을 수 없음: {node_id}",
        "drive_label": "드라이브 {drive}:",
        "dir_not_found": "폴더를 찾을 수 없습니다: {path}",
        "dir_no_permission": "이 폴더를 읽을 권한이 없습니다.",
        "invalid_folder_name": "잘못된 폴더 이름입니다.",
        "mkdir_failed": "폴더를 생성할 수 없습니다: {err}",
        "invalid_payload": "잘못된 요청 데이터입니다.",
        "missing_connector_id": "connector_id가 누락되었습니다.",
        "connector_not_found": "연결을 찾을 수 없습니다.",
        "cannot_delete_builtin_connector": "기본 로컬 연결은 삭제할 수 없습니다.",
        "connector_not_found_id": "연결을 찾을 수 없습니다: {cid}",
        "wf_running_before_create": "워크플로가 실행 중입니다. 새로 만들기 전에 중지하세요.",
        "wf_running_before_switch": "전환하기 전에 실행 중인 워크플로를 중지하세요.",
        "wf_not_found": "워크플로를 찾을 수 없습니다.",
        "wf_running_before_delete": "삭제하기 전에 워크플로를 중지하세요.",
        "wf_keep_at_least_one": "최소 1개의 워크플로를 유지해야 합니다.",
        "missing_payload": "데이터가 누락되었습니다.",
        "node_not_found_short": "노드를 찾을 수 없습니다.",
        "cannot_delete_trigger": "루트 트리거 노드는 삭제할 수 없습니다.",
        "cannot_self_connect": "노드를 자기 자신에게 연결할 수 없습니다.",
        "edge_nodes_missing": "원본 또는 대상 노드가 존재하지 않습니다.",
        "cannot_connect_to_trigger": "루트 트리거의 입력 포트에는 연결할 수 없습니다.",
        "node_no_output_port": "출력 또는 도구 노드에는 출력 포트가 없습니다.",
        "perm_expired": "승인 요청이 더 이상 유효하지 않습니다.",
        "no_pending_gate": "현재 대기 중인 승인 게이트가 없습니다.",
        "task_empty": "작업 내용이 비어 있습니다.",
        "wf_running_stop_first": "워크플로가 실행 중입니다. 새 작업을 시작하기 전에 중지하세요.",
        "wf_running_before_resume": "워크플로가 실행 중입니다. 재개하기 전에 중지하세요.",
        "no_valid_resume_node": "재개할 유효한 노드를 찾을 수 없습니다.",
        "no_pending_resume_step": "재개할 중단 단계가 없습니다. 특정 노드를 선택해 실행할 수 있습니다.",
        "no_graph_undo_snap": "이 세션에서 되돌릴 그래프 스냅샷이 아직 없습니다.",
        "message_empty": "메시지 내용이 비어 있습니다.",
        "group_cycle_detected": "노드 '{node_id}'을(를) '{target_id}'에 할당하면 노드 그룹 순환 참조가 발생합니다.",
        "invalid_group_id": "대상 노드 그룹을 찾을 수 없습니다: {target_id}",
        "invalid_group_target": "루트 트리거 노드는 노드 그룹으로 사용할 수 없습니다.",
        "timer_status_waiting": "타이머 대기 중 ({spec} · {remaining} 남음)",
        "timer_status_stopped": "타이머가 중지됨",
        "timer_status_disabled": "타이머가 비활성화됨",
        "timer_status_fired": "트리거됨 ({spec})",
        "timer_handoff_fired": "예약 시간 도달 ({spec}) -> 하위 브랜치를 실행합니다.",
        "timer_stopped_msg": "타이머 {title} 중지됨.",
    },
    "zh": {
        "status_connected": "已连接",
        "status_installed_closed": "已安装 · 未启动",
        "status_not_installed": "未安装",
        "status_acp_ready_key": "ACP 就绪 (API 密钥)",
        "status_need_gemini_key": "需要 Gemini API 密钥",
        "status_acp_ready": "ACP 就绪",
        "status_api_key_ready": "API 密钥就绪",
        "status_api_ready": "API 就绪",
        "status_api_key_missing": "缺少 API 密钥",
        "desc_ide": "PC 上正在运行的 Antigravity 2.0 IDE",
        "desc_agy_acp": "Antigravity CLI 原生 ACP (Claude 5.5、Gemini 4、GPT-OSS)",
        "desc_gemini_acp": "通过 GEMINI_API_KEY 运行 Google Gemini CLI",
        "desc_claude_acp": "通过 ACP 适配器运行 Anthropic Claude Code",
        "desc_codex_acp": "通过 ACP 适配器运行 OpenAI Codex CLI",
        "desc_opencode_acp": "OpenCode 原生 ACP CLI",
        "desc_goose_acp": "Block Goose 原生 ACP CLI",
        "desc_auggie_acp": "Augment Auggie 原生 ACP CLI",
        "name_gemini_direct": "Gemini API (直连)",
        "desc_gemini_direct": "使用 GEMINI_API_KEY 直接调用 Google Gemini REST API",
        "desc_third_party_api": "第三方 API ({kind})",
        "timeline_title": "总控时间线",
        "direct_chat_suffix": "一对一直聊",
        "node_not_found": "未找到节点: {node_id}",
        "drive_label": "磁盘 {drive}:",
        "dir_not_found": "未找到文件夹: {path}",
        "dir_no_permission": "没有读取此文件夹的权限。",
        "invalid_folder_name": "文件夹名称无效。",
        "mkdir_failed": "创建文件夹失败: {err}",
        "invalid_payload": "请求数据无效。",
        "missing_connector_id": "缺少 connector_id。",
        "connector_not_found": "未找到连接。",
        "cannot_delete_builtin_connector": "无法删除内置本地连接。",
        "connector_not_found_id": "未找到连接: {cid}",
        "wf_running_before_create": "当前有工作流正在运行，请先停止后再创建。",
        "wf_running_before_switch": "请先停止正在运行的工作流再切换。",
        "wf_not_found": "未找到工作流。",
        "wf_running_before_delete": "请先停止工作流再删除。",
        "wf_keep_at_least_one": "至少需要保留 1 个工作流。",
        "missing_payload": "缺少请求数据。",
        "node_not_found_short": "未找到节点。",
        "cannot_delete_trigger": "无法删除根触发节点。",
        "cannot_self_connect": "无法将节点连接到自身。",
        "edge_nodes_missing": "源节点或目标节点不存在。",
        "cannot_connect_to_trigger": "无法连线到根触发节点的输入端口。",
        "node_no_output_port": "输出节点或工具节点没有输出端口。",
        "perm_expired": "审批请求已失效。",
        "no_pending_gate": "当前没有等待中的审批关卡。",
        "task_empty": "任务内容为空。",
        "wf_running_stop_first": "工作流正在运行中，请先停止后再下发新任务。",
        "wf_running_before_resume": "工作流正在运行，请先停止后再继续。",
        "no_valid_resume_node": "未找到可继续执行的有效节点。",
        "no_pending_resume_step": "没有可继续的未完成步骤，您可以选择从指定节点开始执行。",
        "no_graph_undo_snap": "当前会话中暂无可撤销的节点图快照。",
        "message_empty": "消息内容为空。",
        "group_cycle_detected": "将节点 '{node_id}' 分配给 '{target_id}' 时检测到节点组循环嵌套。",
        "invalid_group_id": "未找到目标节点组: {target_id}",
        "invalid_group_target": "根触发节点不能作为节点组容器。",
        "timer_status_waiting": "定时等待中 ({spec} · 剩余 {remaining})",
        "timer_status_stopped": "定时器已停止",
        "timer_status_disabled": "定时器已禁用",
        "timer_status_fired": "已触发 ({spec})",
        "timer_handoff_fired": "到达定时 ({spec}) -> 触发下游分支。",
        "timer_stopped_msg": "定时器 {title} 已停止。",
    },
}


def _norm_acp_lang(lang: str | None) -> str:
    code = normalize_core_lang(lang)
    return code if code in _ACP_TEXT_I18N else "en"


def _acp_t(lang: str | None, key: str, *, hooks: Any = None, **kwargs: Any) -> str:
    code = _norm_acp_lang(lang)
    override = None
    if hooks is not None and hasattr(hooks, "resolve_first"):
        override = hooks.resolve_first("translate", code, key, dict(kwargs))
    if isinstance(override, str) and override:
        try:
            return override.format(**kwargs) if kwargs else override
        except Exception:
            return override
    table = _ACP_TEXT_I18N.get(code) or _ACP_TEXT_I18N["en"]
    tpl = table.get(key) or _ACP_TEXT_I18N["en"].get(key) or key
    return tpl.format(**kwargs) if kwargs else tpl


def _safe_finite_coord(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(f):
        return None
    return max(-100000.0, min(100000.0, round(f, 1)))


def _safe_finite_cursor_coord(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(f):
        return None
    return max(-100000.0, min(100000.0, round(f, 4)))


def _localized_node_type_catalog(lang: str | None) -> list[dict[str, Any]]:
    code = _norm_acp_lang(lang)
    if code == "vi":
        return [
            {
                **dict(item),
                "inputs": [dict(p) for p in item.get("inputs") or []],
                "outputs": [dict(p) for p in item.get("outputs") or []],
            }
            for item in NODE_TYPE_CATALOG
        ]
    ov_map = _ACP_CATALOG_I18N.get(code) or _ACP_CATALOG_I18N["en"]
    out: list[dict[str, Any]] = []
    for item in NODE_TYPE_CATALOG:
        ov = ov_map.get(item["type"]) or _ACP_CATALOG_I18N["en"].get(item["type"]) or {}
        entry = {
            **dict(item),
            "title": ov.get("title", item["title"]),
            "short_title": ov.get("short_title", item["short_title"]),
            "description": ov.get("description", item["description"]),
            "inputs": [dict(p) for p in ov.get("inputs", item.get("inputs") or [])],
            "outputs": [dict(p) for p in ov.get("outputs", item.get("outputs") or [])],
        }
        out.append(entry)
    return out


def _localized_node_type_map(lang: str | None) -> dict[str, dict[str, Any]]:
    return {item["type"]: item for item in _localized_node_type_catalog(lang)}


_ALL_DEFAULT_NODE_TITLES: dict[str, set[str]] = collections.defaultdict(set)
_ALL_DEFAULT_NODE_DESCS: dict[str, set[str]] = collections.defaultdict(set)
for _lg_code in _ACP_TEXT_I18N.keys():
    for _cat_item in _localized_node_type_catalog(_lg_code):
        _nt = _cat_item["type"]
        if _cat_item.get("title"):
            _ALL_DEFAULT_NODE_TITLES[_nt].add(str(_cat_item["title"]).strip())
        if _cat_item.get("short_title"):
            _ALL_DEFAULT_NODE_TITLES[_nt].add(str(_cat_item["short_title"]).strip())
        if _cat_item.get("description"):
            _ALL_DEFAULT_NODE_DESCS[_nt].add(str(_cat_item["description"]).strip())
_ALL_DEFAULT_NODE_TITLES["agent"].update({"Zweig-Ausführer (Agent)", "Branch Executor (Agent)"})


def _find_non_overlapping_slot(
    existing_nodes: list[dict[str, Any]],
    target_x: float,
    target_y: float,
    min_dx: float = 320.0,
    min_dy: float = 225.0,
) -> tuple[float, float]:
    """Return the nearest collision-free (x, y) slot so added nodes never stack or overlap existing nodes."""
    base_x = max(40.0, round(float(target_x), 1))
    base_y = max(40.0, round(float(target_y), 1))

    def _collides(cx: float, cy: float) -> bool:
        for ex in existing_nodes:
            ex_x = float(ex.get("x", 0.0))
            ex_y = float(ex.get("y", 0.0))
            if abs(ex_x - cx) < min_dx and abs(ex_y - cy) < min_dy:
                return True
        return False

    if not _collides(base_x, base_y):
        return base_x, base_y

    col_step = 340.0
    row_step = 235.0
    col_deltas = [0, 1, -1, 2, -2, 3, -3, 4, 5, 6]
    row_deltas = [1, 2, 3, 0, -1, 4, -2, 5]
    for dc in col_deltas:
        cx = round(base_x + dc * col_step, 1)
        if cx < 40.0:
            continue
        for dr in row_deltas:
            if dc == 0 and dr == 0:
                continue
            cy = round(base_y + dr * row_step, 1)
            if cy < 40.0:
                continue
            if not _collides(cx, cy):
                return cx, cy

    max_x = max((float(ex.get("x", 60.0)) for ex in existing_nodes), default=60.0)
    return round(max_x + col_step, 1), base_y


DEFAULT_AGY_MODELS: list[dict[str, str]] = [
    {"id": "claude-opus-5-5-high", "name": "Claude Opus 5.5 (High)"},
    {"id": "claude-opus-5-5-medium", "name": "Claude Opus 5.5 (Medium)"},
    {"id": "claude-opus-5-5-low", "name": "Claude Opus 5.5 (Low)"},
    {"id": "claude-sonnet-5-5-high", "name": "Claude Sonnet 5.5 (High)"},
    {"id": "claude-sonnet-5-5-medium", "name": "Claude Sonnet 5.5 (Medium)"},
    {"id": "claude-sonnet-5-5-low", "name": "Claude Sonnet 5.5 (Low)"},
    {"id": "gemini-4-neon-xhigh", "name": "Gemini 4 Neon (XHigh)"},
    {"id": "gemini-4-neon-high", "name": "Gemini 4 Neon (High)"},
    {"id": "gemini-4-neon-medium", "name": "Gemini 4 Neon (Medium)"},
    {"id": "gemini-4-neon-low", "name": "Gemini 4 Neon (Low)"},
    {"id": "gemini-4-carbon-high", "name": "Gemini 4 Carbon (High)"},
    {"id": "gemini-4-carbon-medium", "name": "Gemini 4 Carbon (Medium)"},
    {"id": "gemini-4-argon-high", "name": "Gemini 4 Argon (High)"},
    {"id": "gemini-4-hydrogen-high", "name": "Gemini 4 Hydrogen (High)"},
    {"id": "gemini-pro-orchestrator-neon", "name": "Orchestrator (Neon)"},
    {"id": "gemini-pro-orchestrator", "name": "Orchestrator (Carbon)"},
    {"id": "gemini-pro-orchestrator-argon", "name": "Orchestrator (Argon)"},
    {"id": "gemini-3.8-flash-high", "name": "Gemini 3.8 Flash (High)"},
    {"id": "gemini-3.8-flash-medium", "name": "Gemini 3.8 Flash (Medium)"},
    {"id": "gemini-3.8-flash-low", "name": "Gemini 3.8 Flash (Low)"},
    {"id": "gpt-oss-120b-medium", "name": "GPT-OSS 120B (Medium)"},
]

DEFAULT_IDE_MODELS: list[dict[str, str]] = [
    {"id": "pro", "name": "Antigravity Pro (IDE Default)"},
    {"id": "flash", "name": "Antigravity Flash"},
    {"id": "claude-opus-5-5-high", "name": "Claude Opus 5.5 (High)"},
    {"id": "gemini-4-neon-high", "name": "Gemini 4 Neon (High)"},
]

DEFAULT_GEMINI_CLI_MODELS: list[dict[str, str]] = [
    {"id": "auto", "name": "Gemini Auto (API Key)"},
    {"id": "gemini-2.5-pro", "name": "Gemini 2.5 Pro"},
    {"id": "gemini-2.5-flash", "name": "Gemini 2.5 Flash"},
]

COMPATIBLE_ACP_CLIS: list[dict[str, Any]] = [
    {
        "id": "agy_acp",
        "name": "Antigravity CLI (agy)",
        "short_name": "agy acp",
        "candidates": ["agy.exe", "agy"],
        "extra_paths": [
            os.path.expanduser("~/.gemini/bin/agy.exe"),
            os.path.expanduser("~/.gemini/bin/agy"),
            "/usr/local/bin/agy",
            "/opt/homebrew/bin/agy",
        ],
        "args": ["acp"],
        "default_models": DEFAULT_AGY_MODELS,
        "default_model_id": "gemini-4-neon-high",
        "description": "ACP chuẩn từ Antigravity CLI (Claude 5.5, Gemini 4, GPT-OSS)",
    },
    {
        "id": "gemini_acp",
        "name": "Gemini CLI (API Key)",
        "short_name": "gemini --acp",
        "candidates": ["gemini.cmd", "gemini.exe", "gemini"],
        "extra_paths": _npm_bin_paths(["gemini.cmd", "gemini"]),
        "args": ["--acp"],
        "default_models": DEFAULT_GEMINI_CLI_MODELS,
        "default_model_id": "auto",
        "description": "Google Gemini CLI chạy qua GEMINI_API_KEY",
    },
    {
        "id": "claude_acp",
        "name": "Claude Code (ACP)",
        "short_name": "claude acp",
        "candidates": ["claude-agent-acp.cmd", "claude-agent-acp", "claude-code-acp.cmd", "claude-code-acp"],
        "extra_paths": _npm_bin_paths(["claude-agent-acp.cmd", "claude-code-acp.cmd", "claude-agent-acp", "claude-code-acp"]),
        "args": [],
        "default_models": [
            {"id": "default", "name": "Claude Code Default"},
            {"id": "claude-sonnet-4-5", "name": "Claude Sonnet"},
            {"id": "claude-opus-4-5", "name": "Claude Opus"},
        ],
        "default_model_id": "default",
        "description": "Anthropic Claude Code qua ACP adapter",
    },
    {
        "id": "codex_acp",
        "name": "Codex CLI (ACP)",
        "short_name": "codex acp",
        "candidates": ["codex-acp.cmd", "codex-acp", "codex-acp.exe"],
        "extra_paths": _npm_bin_paths(["codex-acp.cmd", "codex-acp"]),
        "args": [],
        "default_models": [{"id": "default", "name": "Codex Default"}],
        "default_model_id": "default",
        "description": "OpenAI Codex CLI qua ACP adapter",
    },
    {
        "id": "opencode_acp",
        "name": "OpenCode CLI",
        "short_name": "opencode acp",
        "candidates": ["opencode.exe", "opencode.cmd", "opencode"],
        "extra_paths": [],
        "args": ["acp"],
        "default_models": [{"id": "default", "name": "OpenCode Default"}],
        "default_model_id": "default",
        "description": "OpenCode chuẩn ACP",
    },
    {
        "id": "goose_acp",
        "name": "Goose CLI",
        "short_name": "goose acp",
        "candidates": ["goose.exe", "goose"],
        "extra_paths": [],
        "args": ["acp"],
        "default_models": [{"id": "default", "name": "Goose Default"}],
        "default_model_id": "default",
        "description": "Block Goose chuẩn ACP",
    },
    {
        "id": "auggie_acp",
        "name": "Auggie CLI",
        "short_name": "auggie --acp",
        "candidates": ["auggie.cmd", "auggie.exe", "auggie"],
        "extra_paths": _npm_bin_paths(["auggie.cmd", "auggie"]),
        "args": ["--acp"],
        "default_models": [{"id": "default", "name": "Auggie Default"}],
        "default_model_id": "default",
        "description": "Augment Auggie chuẩn ACP",
    },
]

CASUAL_GREETING_RE = re.compile(
    r"^(?:xin\s+chào|chào(?:\s+(?:bạn|dani|hey\s*dani|em|anh|nhé|nha|buổi\s+\w+))?|"
    r"hello|hi|hey(?:\s+dani)?|alo+|a\s*lô+|test(?:\s+thử)?|có\s+nghe\s+không|"
    r"bạn\s+(?:khỏe|ổn|đang\s+làm\s+gì|nghe\s+rõ)\s*(?:không|ko|chứ)?|"
    r"ok|oke|okay|cảm\s+ơn|thanks|thank\s+you)[\s!?.…]*$",
    re.IGNORECASE,
)


def _mask_secret(val: str) -> str:
    s = str(val or "").strip()
    if not s:
        return ""
    if len(s) <= 8:
        return "***"
    return s[:4] + "…" + s[-4:]


def _short_preview(text: str, limit: int = 120) -> str:
    s = re.sub(r"\s+", " ", str(text or "")).strip()
    if len(s) <= limit:
        return s
    return s[: max(10, limit - 1)].rstrip() + "…"


# ---------------------------------------------------------------------------
# Unified Cross-Platform Process Tree Cleanup (Job Object / Process Group)
# ---------------------------------------------------------------------------
_WIN_K32_LOCK = threading.Lock()
_WIN_K32_API: dict[str, Any] | None = None


def _get_win_process_api() -> dict[str, Any] | None:
    """Lazy-init 64-bit-safe kernel32 bindings for Job Objects & Toolhelp32 snapshots."""
    global _WIN_K32_API
    if os.name != "nt":
        return None
    if _WIN_K32_API is not None:
        return _WIN_K32_API
    with _WIN_K32_LOCK:
        if _WIN_K32_API is not None:
            return _WIN_K32_API
        try:
            import ctypes
            import ctypes.wintypes as wt

            class _IO_COUNTERS(ctypes.Structure):
                _fields_ = [
                    ("ReadOperationCount", ctypes.c_uint64),
                    ("WriteOperationCount", ctypes.c_uint64),
                    ("OtherOperationCount", ctypes.c_uint64),
                    ("ReadTransferCount", ctypes.c_uint64),
                    ("WriteTransferCount", ctypes.c_uint64),
                    ("OtherTransferCount", ctypes.c_uint64),
                ]

            class _JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
                _fields_ = [
                    ("PerProcessUserTimeLimit", ctypes.c_int64),
                    ("PerJobUserTimeLimit", ctypes.c_int64),
                    ("LimitFlags", wt.DWORD),
                    ("MinimumWorkingSetSize", ctypes.c_size_t),
                    ("MaximumWorkingSetSize", ctypes.c_size_t),
                    ("ActiveProcessLimit", wt.DWORD),
                    ("Affinity", ctypes.c_size_t),
                    ("PriorityClass", wt.DWORD),
                    ("SchedulingClass", wt.DWORD),
                ]

            class _JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
                _fields_ = [
                    ("BasicLimitInformation", _JOBOBJECT_BASIC_LIMIT_INFORMATION),
                    ("IoInfo", _IO_COUNTERS),
                    ("ProcessMemoryLimit", ctypes.c_size_t),
                    ("JobMemoryLimit", ctypes.c_size_t),
                    ("PeakProcessMemoryUsed", ctypes.c_size_t),
                    ("PeakJobMemoryUsed", ctypes.c_size_t),
                ]

            class _PROCESSENTRY32W(ctypes.Structure):
                _fields_ = [
                    ("dwSize", wt.DWORD),
                    ("cntUsage", wt.DWORD),
                    ("th32ProcessID", wt.DWORD),
                    ("th32DefaultHeapID", ctypes.c_size_t),
                    ("th32ModuleID", wt.DWORD),
                    ("cntThreads", wt.DWORD),
                    ("th32ParentProcessID", wt.DWORD),
                    ("pcPriClassBase", wt.LONG),
                    ("dwFlags", wt.DWORD),
                    ("szExeFile", wt.WCHAR * 260),
                ]

            k32 = ctypes.WinDLL("kernel32", use_last_error=True)
            k32.CreateJobObjectW.argtypes = [wt.LPVOID, wt.LPCWSTR]
            k32.CreateJobObjectW.restype = wt.HANDLE
            k32.SetInformationJobObject.argtypes = [wt.HANDLE, ctypes.c_int, wt.LPVOID, wt.DWORD]
            k32.SetInformationJobObject.restype = wt.BOOL
            k32.AssignProcessToJobObject.argtypes = [wt.HANDLE, wt.HANDLE]
            k32.AssignProcessToJobObject.restype = wt.BOOL
            k32.TerminateJobObject.argtypes = [wt.HANDLE, wt.UINT]
            k32.TerminateJobObject.restype = wt.BOOL
            k32.CloseHandle.argtypes = [wt.HANDLE]
            k32.CloseHandle.restype = wt.BOOL
            k32.CreateToolhelp32Snapshot.argtypes = [wt.DWORD, wt.DWORD]
            k32.CreateToolhelp32Snapshot.restype = wt.HANDLE
            k32.Process32FirstW.argtypes = [wt.HANDLE, ctypes.POINTER(_PROCESSENTRY32W)]
            k32.Process32FirstW.restype = wt.BOOL
            k32.Process32NextW.argtypes = [wt.HANDLE, ctypes.POINTER(_PROCESSENTRY32W)]
            k32.Process32NextW.restype = wt.BOOL
            k32.OpenProcess.argtypes = [wt.DWORD, wt.BOOL, wt.DWORD]
            k32.OpenProcess.restype = wt.HANDLE
            k32.GetExitCodeProcess.argtypes = [wt.HANDLE, ctypes.POINTER(wt.DWORD)]
            k32.GetExitCodeProcess.restype = wt.BOOL
            k32.TerminateProcess.argtypes = [wt.HANDLE, wt.UINT]
            k32.TerminateProcess.restype = wt.BOOL
            k32.WaitForSingleObject.argtypes = [wt.HANDLE, wt.DWORD]
            k32.WaitForSingleObject.restype = wt.DWORD

            _WIN_K32_API = {
                "ctypes": ctypes,
                "wt": wt,
                "k32": k32,
                "JOBOBJECT_EXTENDED_LIMIT_INFORMATION": _JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
                "PROCESSENTRY32W": _PROCESSENTRY32W,
                "INVALID_HANDLE_VALUE": ctypes.c_void_p(-1).value,
            }
        except Exception:
            _WIN_K32_API = {}
        return _WIN_K32_API


def is_pid_alive(pid: int) -> bool:
    """Return True if an OS process with `pid` is currently still running."""
    try:
        ip = int(pid)
    except (TypeError, ValueError):
        return False
    if ip <= 0:
        return False
    if os.name == "nt":
        api = _get_win_process_api()
        if api and api.get("k32"):
            k32 = api["k32"]
            ctypes = api["ctypes"]
            wt = api["wt"]
            # SYNCHRONIZE (0x00100000) | PROCESS_QUERY_LIMITED_INFORMATION (0x00001000)
            h = k32.OpenProcess(0x00101000, False, ip)
            if not h:
                err = ctypes.get_last_error()
                return err == 5  # ERROR_ACCESS_DENIED => process exists
            try:
                ec = wt.DWORD(0)
                if not k32.GetExitCodeProcess(h, ctypes.byref(ec)):
                    return False
                if ec.value != 259:  # STILL_ACTIVE
                    return False
                # Disambiguate rare process that exited with code 259
                return k32.WaitForSingleObject(h, 0) == 0x00000102  # WAIT_TIMEOUT
            finally:
                k32.CloseHandle(h)
        return False
    try:
        os.kill(ip, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def list_descendant_pids(root_pid: int) -> list[int]:
    """Return live descendant PIDs of `root_pid` in deepest-first order (excluding `root_pid` and self)."""
    try:
        rpid = int(root_pid)
    except (TypeError, ValueError):
        return []
    if rpid <= 0:
        return []
    own_pid = os.getpid()
    children_map: dict[int, list[int]] = {}

    if os.name == "nt":
        api = _get_win_process_api()
        if api and api.get("k32"):
            k32 = api["k32"]
            ctypes = api["ctypes"]
            PE32 = api["PROCESSENTRY32W"]
            snap = k32.CreateToolhelp32Snapshot(0x00000002, 0)  # TH32CS_SNAPPROCESS
            if snap and snap != api["INVALID_HANDLE_VALUE"]:
                try:
                    pe = PE32()
                    pe.dwSize = ctypes.sizeof(PE32)
                    ok = k32.Process32FirstW(snap, ctypes.byref(pe))
                    while ok:
                        ppid = int(pe.th32ParentProcessID)
                        cpid = int(pe.th32ProcessID)
                        if cpid > 0:
                            children_map.setdefault(ppid, []).append(cpid)
                        ok = k32.Process32NextW(snap, ctypes.byref(pe))
                finally:
                    k32.CloseHandle(snap)
    else:
        used_psutil = False
        try:
            import psutil  # type: ignore

            no_such = getattr(psutil, "NoSuchProcess", LookupError)
            try:
                parent = psutil.Process(rpid)
                descs = [int(ch.pid) for ch in parent.children(recursive=True) if int(ch.pid) not in (rpid, own_pid, 0)]
                descs.reverse()
                return descs
            except no_such:
                return []
        except Exception:
            used_psutil = False
        if not used_psutil:
            try:
                p = subprocess.run(
                    ["ps", "-eo", "pid=,ppid="],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                    text=True,
                    timeout=3.0,
                )
                for ln in (p.stdout or "").splitlines():
                    parts = ln.split()
                    if len(parts) >= 2:
                        try:
                            cpid = int(parts[0])
                            ppid = int(parts[1])
                            if cpid > 0:
                                children_map.setdefault(ppid, []).append(cpid)
                        except ValueError:
                            continue
            except Exception:
                return []

    out: list[int] = []
    seen: set[int] = {rpid, own_pid, 0}

    def _dfs(curr: int) -> None:
        for ch in children_map.get(curr, ()):
            if ch in seen:
                continue
            seen.add(ch)
            _dfs(ch)
            out.append(ch)

    _dfs(rpid)
    return out


class ProcessTreeGuard:
    """Tracks a spawned subprocess tree via Windows Job Object or POSIX process group."""

    def __init__(self, root_pid: int = 0, *, job_handle: int = 0, pgid: int = 0) -> None:
        self.root_pid: int = int(root_pid or 0)
        self._job_handle: int = int(job_handle or 0)
        self.pgid: int = int(pgid or 0)
        self._lock = threading.Lock()

    @classmethod
    def attach(
        cls,
        proc: subprocess.Popen | None,
        *,
        kill_on_close: bool = True,
        new_session: bool = True,
    ) -> "ProcessTreeGuard":
        if proc is None:
            return cls(0)
        rpid = int(getattr(proc, "pid", 0) or 0)
        if os.name == "nt":
            h_job = 0
            api = _get_win_process_api()
            proc_handle = getattr(proc, "_handle", None)
            if api and api.get("k32") and proc_handle:
                k32 = api["k32"]
                ctypes = api["ctypes"]
                JobInfoCls = api["JOBOBJECT_EXTENDED_LIMIT_INFORMATION"]
                try:
                    raw_h = k32.CreateJobObjectW(None, None)
                    if raw_h:
                        info = JobInfoCls()
                        # JOB_OBJECT_LIMIT_BREAKAWAY_OK (0x0800) + optional KILL_ON_JOB_CLOSE (0x2000)
                        flags = 0x00000800 | (0x00002000 if kill_on_close else 0)
                        info.BasicLimitInformation.LimitFlags = flags
                        k32.SetInformationJobObject(raw_h, 9, ctypes.byref(info), ctypes.sizeof(info))
                        if k32.AssignProcessToJobObject(raw_h, int(proc_handle)):
                            h_job = int(raw_h)
                        else:
                            k32.CloseHandle(raw_h)
                except Exception:
                    if h_job:
                        try:
                            k32.CloseHandle(h_job)
                        except Exception:
                            pass
                        h_job = 0
            return cls(rpid, job_handle=h_job)

        pgid = 0
        if new_session and rpid > 0:
            pgid = rpid
        elif rpid > 0 and hasattr(os, "getpgid") and hasattr(os, "getpgrp"):
            try:
                cand = os.getpgid(rpid)
                if cand > 0 and cand != os.getpgrp():
                    pgid = cand
            except Exception:
                pgid = 0
        return cls(rpid, pgid=pgid)

    def terminate_job(self) -> bool:
        """Atomically terminate all processes in the Windows Job Object and close its handle."""
        with self._lock:
            h = self._job_handle
            self._job_handle = 0
        if not h or os.name != "nt":
            return False
        api = _get_win_process_api()
        if not api or not api.get("k32"):
            return False
        k32 = api["k32"]
        ok = False
        try:
            ok = bool(k32.TerminateJobObject(h, 1))
        except Exception:
            ok = False
        finally:
            try:
                k32.CloseHandle(h)
            except Exception:
                pass
        return ok

    def release(self) -> None:
        """Close Job Object handle without explicit TerminateJobObject (for normal non-kill exit)."""
        with self._lock:
            h = self._job_handle
            self._job_handle = 0
        if not h or os.name != "nt":
            return
        api = _get_win_process_api()
        if api and api.get("k32"):
            try:
                api["k32"].CloseHandle(h)
            except Exception:
                pass

    def __del__(self) -> None:
        try:
            self.release()
        except Exception:
            pass


def _wait_pids_dead(pids: list[int], timeout: float = 1.5) -> list[int]:
    """Wait up to `timeout` seconds for all `pids` to exit; return any PIDs still alive."""
    remaining = [int(p) for p in pids if int(p or 0) > 0]
    if not remaining:
        return []
    deadline = time.monotonic() + max(0.05, float(timeout))
    while remaining:
        remaining = [p for p in remaining if is_pid_alive(p)]
        if not remaining or time.monotonic() >= deadline:
            break
        time.sleep(0.015)
    return remaining


def _win_terminate_single_pid(pid: int) -> None:
    if os.name != "nt" or pid <= 0 or pid == os.getpid():
        return
    api = _get_win_process_api()
    if api and api.get("k32"):
        k32 = api["k32"]
        # PROCESS_TERMINATE (0x0001)
        h = k32.OpenProcess(0x0001, False, int(pid))
        if h:
            try:
                k32.TerminateProcess(h, 1)
            except Exception:
                pass
            finally:
                try:
                    k32.CloseHandle(h)
                except Exception:
                    pass
    if is_pid_alive(pid):
        try:
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(int(pid))],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=4.0,
                **_win_creation_kwargs(),
            )
        except Exception:
            pass


def close_proc_pipes(proc: subprocess.Popen | None) -> None:
    """Close stdio pipes safely AFTER the process tree has already been terminated."""
    if proc is None:
        return
    for strm in (getattr(proc, "stdin", None), getattr(proc, "stdout", None), getattr(proc, "stderr", None)):
        if strm is not None:
            try:
                strm.close()
            except Exception:
                pass


def terminate_process_tree(
    proc: subprocess.Popen | None = None,
    *,
    pid: int = 0,
    guard: ProcessTreeGuard | None = None,
    wait_timeout: float = 2.0,
) -> None:
    """Kill a subprocess and ALL of its descendants (children + grandchildren) reliably across OSes.

    MUST be called BEFORE closing `proc.stdin` so fast-exiting stdio servers cannot race away and
    orphan their grandchildren before the process tree is terminated.
    """
    own_pid = os.getpid()
    target_pid = int(
        getattr(proc, "pid", 0)
        or pid
        or (guard.root_pid if guard is not None else 0)
        or 0
    )
    if target_pid == own_pid:
        target_pid = 0

    # Snapshot live descendants FIRST while parent/stdin are still intact.
    desc_pids: list[int] = []
    if target_pid > 0:
        desc_pids = [p for p in list_descendant_pids(target_pid) if p > 0 and p != own_pid and p != target_pid]

    if os.name == "nt":
        job_killed = guard.terminate_job() if guard is not None else False
        if proc is not None and proc.poll() is None:
            if job_killed:
                try:
                    proc.wait(timeout=0.5)
                except Exception:
                    pass
            if proc.poll() is None and target_pid > 0:
                try:
                    subprocess.run(
                        ["taskkill", "/F", "/T", "/PID", str(target_pid)],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=5.0,
                        **_win_creation_kwargs(),
                    )
                except Exception:
                    pass
            if proc.poll() is None:
                try:
                    proc.kill()
                except Exception:
                    pass
        elif proc is None and target_pid > 0 and is_pid_alive(target_pid):
            try:
                subprocess.run(
                    ["taskkill", "/F", "/T", "/PID", str(target_pid)],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=5.0,
                    **_win_creation_kwargs(),
                )
            except Exception:
                pass
            if is_pid_alive(target_pid):
                _win_terminate_single_pid(target_pid)

        # Wait briefly for Job Object / taskkill async teardown of captured descendants.
        surviving = _wait_pids_dead(desc_pids, timeout=min(1.2, max(0.3, float(wait_timeout))))
        if surviving:
            # Also catch any deeper descendants spawned right before termination.
            expanded: list[int] = []
            seen_exp: set[int] = {own_pid, 0}
            for sp in surviving:
                for deeper in list_descendant_pids(sp):
                    if deeper not in seen_exp:
                        seen_exp.add(deeper)
                        expanded.append(deeper)
                if sp not in seen_exp:
                    seen_exp.add(sp)
                    expanded.append(sp)
            for dpid in expanded:
                if is_pid_alive(dpid):
                    _win_terminate_single_pid(dpid)
            _wait_pids_dead(expanded, timeout=0.8)

        if proc is not None:
            try:
                proc.wait(timeout=max(0.2, float(wait_timeout)))
            except Exception:
                pass
        return

    # POSIX (macOS / Linux): kill process group even if `proc` already exited!
    sigkill = getattr(signal, "SIGKILL", 9)
    pgid = int(getattr(guard, "pgid", 0) or 0)
    if pgid <= 0 and target_pid > 0 and hasattr(os, "getpgid"):
        try:
            pgid = os.getpgid(target_pid)
        except Exception:
            pgid = 0
    if pgid > 0 and hasattr(os, "killpg") and hasattr(os, "getpgrp"):
        try:
            if pgid != os.getpgrp():
                os.killpg(pgid, sigkill)
        except Exception:
            pass

    for dpid in desc_pids:
        try:
            os.kill(dpid, sigkill)
        except Exception:
            pass

    if proc is not None and proc.poll() is None:
        try:
            proc.kill()
        except Exception:
            pass
    elif proc is None and target_pid > 0:
        try:
            os.kill(target_pid, sigkill)
        except Exception:
            pass

    if proc is not None:
        try:
            proc.wait(timeout=max(0.2, float(wait_timeout)))
        except Exception:
            pass
    _wait_pids_dead(desc_pids, timeout=min(1.0, max(0.2, float(wait_timeout))))
    if guard is not None:
        guard.release()



