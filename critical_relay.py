#!/usr/bin/env python3
"""
Relay task (runs in the Orion job, on the same GPU cluster, after the Orion task).

Orion v5 writes pipeline_results.json to the cluster's local disk
(/data/cxr_study_jobs/<study>/results/), which no other cluster can see. This task
reads it there, and if Pneumothorax or Pleural Effusion was found, starts the
separate CPU alert job with the alert as payload_json. It does not wait for the
alert job, so the Orion run is not held up.

Normal study: logs and exits 0, nothing triggered.

Usage:
  python critical_relay.py --study-id <UID> --alert-job-id <ID> [--data-dir /data] [--dry-run]
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path
from typing import Any

from alert_core import build_alert, load_results, study_dir

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("orion_critical_relay")

_MAX_DICOM_TRIES = 25


def read_modality(dicom_root: Path) -> str:
    """Modality from the first readable DICOM under pacs_download (header only)."""
    if not dicom_root.is_dir():
        return ""
    try:
        import pydicom
    except ImportError:
        logger.warning("pydicom not installed, modality left blank")
        return ""
    tries = 0
    for p in sorted(dicom_root.rglob("*")):
        if not p.is_file():
            continue
        tries += 1
        try:
            ds = pydicom.dcmread(p, stop_before_pixels=True, specific_tags=["Modality"])
            mod = str(getattr(ds, "Modality", "") or "").strip()
            if mod:
                return mod
        except Exception:
            pass
        if tries >= _MAX_DICOM_TRIES:
            break
    return ""


def trigger_alert_job(job_id: int, alert: dict[str, Any]) -> int:
    """Start the alert job without waiting for it. Returns the run id."""
    from databricks.sdk import WorkspaceClient  # preinstalled on Databricks Runtime

    w = WorkspaceClient()
    waiter = w.jobs.run_now(job_id=job_id, job_parameters={"payload_json": json.dumps(alert)})
    return waiter.run_id


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Orion v5 -> critical alert job relay")
    p.add_argument("--study-id", required=True, help="Same study UID the Orion task got")
    p.add_argument(
        "--data-dir",
        default="/data",
        help="Orion CXR_DATA_DIR (v5 default /data when pipeline.data_dir is unset)",
    )
    p.add_argument("--alert-job-id", type=int, default=None, help="orion-critical-alert job ID")
    p.add_argument("--dry-run", action="store_true", help="Print payload_json, do not trigger")
    return p.parse_args(argv)


def main(argv=None, trigger=trigger_alert_job) -> int:
    args = parse_args(argv)
    sdir = study_dir(args.data_dir, args.study_id)
    results_path = sdir / "results" / "pipeline_results.json"

    if not results_path.is_file():
        logger.error("Not found: %s (did the Orion task finish on this cluster?)", results_path)
        return 1

    modality = read_modality(sdir / "pacs_download")
    alert = build_alert(load_results(results_path), args.study_id, modality)
    if alert is None:
        logger.info("No critical class for study %s, nothing to send", args.study_id)
        return 0

    logger.info(
        "Critical: study=%s modality=%s classes=%s",
        alert["study_id"],
        alert["modality"] or "-",
        [c["name"] for c in alert["critical_classes"]],
    )
    if args.dry_run:
        print(json.dumps(alert, indent=2))
        return 0
    if args.alert_job_id is None:
        logger.error("--alert-job-id is required unless --dry-run")
        return 1

    run_id = trigger(args.alert_job_id, alert)
    logger.info("Alert job %s started, run_id=%s", args.alert_job_id, run_id)
    return 0


if __name__ == "__main__":
    # Databricks flags sys.exit(0) as a failure, so exit only on error (same as Orion).
    _rc = main()
    if _rc:
        sys.exit(_rc)
