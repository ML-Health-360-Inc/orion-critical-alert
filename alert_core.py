"""
Shared logic: read an Orion v5 result, decide if it is critical, build the Teams card.

Orion v5 pipeline_results.json (deployment_cxr_v5/deployment/onprem/pipeline_study_runner.py):

    [{
      "original_study_instance_uid": "...",
      "study_status": "normal" | "abnormal",
      "models": {
        "detector": {"active_classes": [...], "per_image": {...}},   # M8 detector
        "overlay_findings": {png: [{"class", "score", "zone", "bbox_xywh"}]},
        "ptx": {...}, "spine": {...}, "bc_gate": {...}
      }
    }]

Class = models.detector.active_classes (M8 detector taxonomy).
Confidence = highest models.overlay_findings[*][].score for that class. Orion only
keeps boxes above the clinical threshold there. If zone mapping failed, Orion
leaves overlay_findings empty and the card says "Not available".
Modality is not in pipeline_results.json; the relay reads it from the DICOM.
"""

from __future__ import annotations

import json
import re
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

# Orion M8 detector class -> name shown on the card, most urgent first.
CRITICAL_CLASSES: dict[str, str] = {
    "Pneumothorax": "Pneumothorax",
    "Effusion": "Pleural Effusion",
}


# --------------------------------------------------------------------------
# Orion output
# --------------------------------------------------------------------------


def safe_dir_name(uid: str) -> str:
    """Same rule as Orion v5 run_cxr_study_job._safe_dir_name."""
    return re.sub(r"[^\w.\-]+", "_", uid)[:200] or "study"


def study_dir(data_dir: str, study_id: str) -> Path:
    return Path(data_dir) / "cxr_study_jobs" / safe_dir_name(study_id)


def load_results(path: Path) -> list[dict[str, Any]]:
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, dict):
        data = [data]
    if not isinstance(data, list):
        raise ValueError(f"Unexpected pipeline_results.json shape in {path}")
    return data


def find_critical(study: dict[str, Any]) -> list[dict[str, Any]]:
    """Critical classes for one v5 study row, with detector confidence (or None)."""
    models = study.get("models") or {}
    active = set((models.get("detector") or {}).get("active_classes") or [])

    best: dict[str, float] = {}
    for boxes in (models.get("overlay_findings") or {}).values():
        for box in boxes or []:
            cls, score = box.get("class"), box.get("score")
            if cls in CRITICAL_CLASSES and isinstance(score, (int, float)):
                best[cls] = max(best.get(cls, 0.0), float(score))

    hits = []
    for cls, label in CRITICAL_CLASSES.items():
        if cls in active or cls in best:
            conf = round(best[cls], 4) if cls in best else None
            hits.append({"name": label, "confidence": conf})
    return hits


def build_alert(
    results: list[dict[str, Any]], study_id: str, modality: str
) -> dict[str, Any] | None:
    """One alert for the study (all critical classes in one card), or None."""
    hits: dict[str, dict[str, Any]] = {}
    uid = ""
    for study in results:
        uid = uid or (study.get("original_study_instance_uid") or "").strip()
        for h in find_critical(study):
            old = hits.get(h["name"])
            if old is None or (h["confidence"] or 0) > (old["confidence"] or 0):
                hits[h["name"]] = h
    if not hits:
        return None
    order = list(CRITICAL_CLASSES.values())
    return {
        "study_id": uid or study_id,
        "modality": modality,
        "critical_classes": sorted(hits.values(), key=lambda h: order.index(h["name"])),
    }


# --------------------------------------------------------------------------
# Teams card
# --------------------------------------------------------------------------


def _fmt_conf(conf: float | None) -> str:
    return f"{conf * 100:.1f}%" if conf is not None else "Not available"


def build_card(alert: dict[str, Any]) -> dict[str, Any]:
    """Teams Workflow webhook body: message with one Adaptive Card attachment."""
    classes = alert["critical_classes"]
    if len(classes) == 1:
        conf_text = _fmt_conf(classes[0].get("confidence"))
    else:
        conf_text = " | ".join(f"{c['name']}: {_fmt_conf(c.get('confidence'))}" for c in classes)
    facts = [
        {"title": "Study ID", "value": alert.get("study_id") or "-"},
        {"title": "Critical Class", "value": ", ".join(c["name"] for c in classes)},
        {"title": "Modality", "value": alert.get("modality") or "-"},
        {"title": "Model Confidence", "value": conf_text},
    ]
    card = {
        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
        "type": "AdaptiveCard",
        "version": "1.4",
        "msteams": {"width": "Full"},
        "body": [
            {
                "type": "TextBlock",
                "text": "Critical finding detected",
                "weight": "Bolder",
                "size": "Large",
                "color": "Attention",
                "wrap": True,
            },
            {"type": "FactSet", "facts": facts},
        ],
    }
    return {
        "type": "message",
        "attachments": [
            {
                "contentType": "application/vnd.microsoft.card.adaptive",
                "contentUrl": None,
                "content": card,
            }
        ],
    }


def validate_alert(alert: Any) -> dict[str, Any]:
    """Check a payload_json alert before building a card from it."""
    if not isinstance(alert, dict):
        raise ValueError("alert must be a JSON object")
    classes = alert.get("critical_classes")
    if not isinstance(classes, list) or not classes:
        raise ValueError("alert.critical_classes must be a non-empty list")
    for c in classes:
        if not isinstance(c, dict) or not c.get("name"):
            raise ValueError("each critical class needs a name")
        conf = c.get("confidence")
        if conf is not None and not isinstance(conf, (int, float)):
            raise ValueError("confidence must be a number or null")
    return alert


# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------


def post_json(url: str, body: dict[str, Any], retries: int = 2, timeout: float = 10.0) -> None:
    data = json.dumps(body).encode("utf-8")
    last_err: Exception | None = None
    for attempt in range(retries + 1):
        req = urllib.request.Request(
            url, data=data, headers={"Content-Type": "application/json"}, method="POST"
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                if 200 <= resp.status < 300:
                    return
                last_err = RuntimeError(f"HTTP {resp.status}")
        except urllib.error.HTTPError as e:
            last_err = RuntimeError(f"HTTP {e.code}: {e.read()[:300]!r}")
            if 400 <= e.code < 500 and e.code != 429:
                break  # bad payload / bad URL: retry won't help
        except Exception as e:  # network / timeout
            last_err = e
        if attempt < retries:
            time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"Teams webhook POST failed: {last_err}")
