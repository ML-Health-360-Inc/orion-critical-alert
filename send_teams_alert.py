#!/usr/bin/env python3
"""
Orion critical-finding alert (CPU task).

Runs right after the Orion GPU task in the same Databricks job. Reads the
pipeline_results.json that Orion already wrote for the study, and if a
critical class was found, posts one Adaptive Card per study to a Teams
Workflow webhook.

No DB calls, no model re-run: one local JSON read + one HTTP POST.

Confidence = detector box confidence (max across images/zones) taken from
pipeline_results.json "findings". If the classifier flagged the class but
the detector did not localize it, there is no box confidence and the card
says "Not localized".

Usage:
  python send_teams_alert.py --study-id <UID> --data-dir <CXR_DATA_DIR> [--dry-run]
  python send_teams_alert.py --results-path samples/both_critical.json --dry-run

Webhook URL (first one found wins):
  --webhook-url  |  env TEAMS_WEBHOOK_URL  |  Databricks secret --secret-scope/--secret-key
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("orion_critical_alert")

# Orion detector/MLC class name -> name shown on the card.
CRITICAL_CLASSES: dict[str, str] = {
    "Pneumothorax": "Pneumothorax",
    "Effusion": "Pleural Effusion",
}
# Card order: most urgent first.
_CLASS_ORDER = ["Pneumothorax", "Effusion"]


# --------------------------------------------------------------------------
# Locate + read Orion output
# --------------------------------------------------------------------------


def safe_dir_name(uid: str) -> str:
    """Same rule Orion uses for cxr_study_jobs/<study> (run_cxr_study_job._safe_dir_name)."""
    return re.sub(r"[^\w.\-]+", "_", uid)[:200] or "study"


def results_path_for(data_dir: str, study_id: str) -> Path:
    return (
        Path(data_dir)
        / "cxr_study_jobs"
        / safe_dir_name(study_id)
        / "results"
        / "pipeline_results.json"
    )


def load_results(path: Path) -> list[dict[str, Any]]:
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, list):
        raise ValueError(f"Expected a list of studies in {path}, got {type(data).__name__}")
    return data


# --------------------------------------------------------------------------
# Critical detection
# --------------------------------------------------------------------------


def find_critical(study: dict[str, Any], fallback_study_id: str = "") -> dict[str, Any] | None:
    """Return one alert dict for the study, or None if no critical class."""
    present = set(study.get("active_classes") or [])
    present |= set(study.get("nonlocalized_pathologies") or [])

    best_conf: dict[str, float] = {}
    for f in study.get("findings") or []:
        cls = f.get("pathology")
        if not cls:
            continue
        present.add(cls)
        conf = f.get("confidence")
        if isinstance(conf, (int, float)):
            best_conf[cls] = max(best_conf.get(cls, 0.0), float(conf))

    hits = []
    for cls in _CLASS_ORDER:
        if cls in present:
            hits.append(
                {
                    "name": CRITICAL_CLASSES[cls],
                    "confidence": round(best_conf[cls], 4) if cls in best_conf else None,
                }
            )
    if not hits:
        return None

    return {
        "study_id": (study.get("original_study_instance_uid") or "").strip() or fallback_study_id,
        "modality": study.get("primary_modality") or "",
        "critical_classes": hits,
    }


def build_alerts(
    results: list[dict[str, Any]], fallback_study_id: str = ""
) -> list[dict[str, Any]]:
    alerts = []
    for study in results:
        a = find_critical(study, fallback_study_id)
        if a:
            alerts.append(a)
    return alerts


# --------------------------------------------------------------------------
# Teams card
# --------------------------------------------------------------------------


def _fmt_conf(conf: float | None) -> str:
    return f"{conf * 100:.1f}%" if conf is not None else "Not localized"


def build_card(alert: dict[str, Any]) -> dict[str, Any]:
    """Teams Workflow webhook body: message with one Adaptive Card attachment."""
    classes = alert["critical_classes"]
    facts = [
        {"title": "Study ID", "value": alert["study_id"] or "-"},
        {"title": "Critical Class", "value": ", ".join(c["name"] for c in classes)},
        {"title": "Modality", "value": alert["modality"] or "-"},
    ]
    if len(classes) == 1:
        facts.append({"title": "Model Confidence", "value": _fmt_conf(classes[0]["confidence"])})
    else:
        facts.append(
            {
                "title": "Model Confidence",
                "value": " | ".join(f"{c['name']}: {_fmt_conf(c['confidence'])}" for c in classes),
            }
        )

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


# --------------------------------------------------------------------------
# Send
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


def resolve_webhook_url(args: argparse.Namespace) -> str | None:
    if args.webhook_url:
        return args.webhook_url
    if os.environ.get("TEAMS_WEBHOOK_URL"):
        return os.environ["TEAMS_WEBHOOK_URL"]
    if args.secret_scope and args.secret_key:
        try:
            from databricks.sdk.runtime import dbutils  # available on Databricks compute

            return dbutils.secrets.get(scope=args.secret_scope, key=args.secret_key)
        except Exception as e:
            logger.error("Could not read secret %s/%s: %s", args.secret_scope, args.secret_key, e)
    return None


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Orion critical-finding Teams alert")
    p.add_argument("--study-id", default="", help="Study Instance UID passed to the Orion job")
    p.add_argument(
        "--data-dir",
        default=os.environ.get("CXR_DATA_DIR", ""),
        help="Orion CXR_DATA_DIR (pipeline.data_dir)",
    )
    p.add_argument("--results-path", default=None, help="Read this pipeline_results.json directly")
    p.add_argument("--webhook-url", default=None)
    p.add_argument("--secret-scope", default="orion-alerts")
    p.add_argument("--secret-key", default="teams_workflow_url")
    p.add_argument("--dry-run", action="store_true", help="Print card JSON, do not POST")
    return p.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)

    if args.results_path:
        path = Path(args.results_path)
    elif args.study_id and args.data_dir:
        path = results_path_for(args.data_dir, args.study_id)
    else:
        logger.error("Give --results-path, or --study-id with --data-dir")
        return 1

    if not path.is_file():
        logger.error(
            "pipeline_results.json not found: %s (is pipeline.save_study_outputs true?)", path
        )
        return 1

    alerts = build_alerts(load_results(path), fallback_study_id=args.study_id)
    if not alerts:
        logger.info("No critical class in %s, nothing to send", path)
        return 0

    cards = [build_card(a) for a in alerts]
    if args.dry_run:
        print(json.dumps(cards, indent=2))
        return 0

    url = resolve_webhook_url(args)
    if not url:
        logger.error("No Teams webhook URL (--webhook-url, TEAMS_WEBHOOK_URL or secret scope)")
        return 1

    for a, card in zip(alerts, cards, strict=True):
        post_json(url, card)
        logger.info(
            "Alert sent: study=%s classes=%s",
            a["study_id"],
            [c["name"] for c in a["critical_classes"]],
        )
    return 0


if __name__ == "__main__":
    # Same pattern as Orion: Databricks flags sys.exit(0) as a failure, so exit only on error.
    _rc = main()
    if _rc:
        sys.exit(_rc)
