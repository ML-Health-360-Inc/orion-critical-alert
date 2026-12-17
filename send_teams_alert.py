#!/usr/bin/env python3
"""
Alert job (separate Databricks job, on Orion's all-purpose cluster).

Takes the alert as payload_json (set by critical_relay.py) and posts one
Adaptive Card to a Teams Workflow webhook. No file reads, no DB calls.

payload_json:
  {"study_id": "...", "modality": "DX",
   "critical_classes": [{"name": "Pneumothorax", "confidence": 0.8731},
                        {"name": "Pleural Effusion", "confidence": 0.7124}]}

Usage:
  python send_teams_alert.py --payload-json '<json>' [--dry-run]
  python send_teams_alert.py --payload-file samples/alert_both.json --dry-run

Webhook URL (first one found wins):
  --webhook-url  |  env TEAMS_WEBHOOK_URL  |  Databricks secret --secret-scope/--secret-key
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys

from alert_core import build_card, post_json, validate_alert

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("orion_critical_alert")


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


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Orion critical-finding Teams alert")
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument("--payload-json", help="Alert JSON (job parameter payload_json)")
    src.add_argument("--payload-file", help="Read the alert JSON from a file (local testing)")
    p.add_argument("--webhook-url", default=None)
    p.add_argument("--secret-scope", default="orion-alerts")
    p.add_argument("--secret-key", default="teams_workflow_url")
    p.add_argument("--dry-run", action="store_true", help="Print card JSON, do not POST")
    return p.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    try:
        if args.payload_file:
            with open(args.payload_file, encoding="utf-8") as f:
                alert = validate_alert(json.load(f))
        else:
            alert = validate_alert(json.loads(args.payload_json))
    except (ValueError, OSError) as e:
        logger.error("Bad payload_json: %s", e)
        return 1

    card = build_card(alert)
    if args.dry_run:
        print(json.dumps(card, indent=2))
        return 0

    url = resolve_webhook_url(args)
    if not url:
        logger.error("No Teams webhook URL (--webhook-url, TEAMS_WEBHOOK_URL or secret scope)")
        return 1

    post_json(url, card)
    logger.info(
        "Alert sent: study=%s classes=%s",
        alert.get("study_id"),
        [c["name"] for c in alert["critical_classes"]],
    )
    return 0


if __name__ == "__main__":
    # Databricks flags sys.exit(0) as a failure, so exit only on error (same as Orion).
    _rc = main()
    if _rc:
        sys.exit(_rc)
