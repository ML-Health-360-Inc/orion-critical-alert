#!/usr/bin/env python3
"""
Relay task (runs in the Orion job, on the same GPU cluster, after the Orion task).

Orion v5 writes pipeline_results.json to the cluster's local disk
(/data/cxr_study_jobs/<study>/results/), which no other cluster can see. This task
reads it there, and if Pneumothorax or Pleural Effusion was found, starts the
separate alert job with the alert as payload_json, through the Jobs REST API
(standard library only, so nothing is installed on Orion's cluster). It does not wait for the
alert job, so the Orion run is not held up.

Normal study: logs and exits 0, nothing triggered.

Usage:
  python critical_relay.py --study-id <UID> --alert-job-id <ID> [--data-dir /data] [--dry-run]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
import urllib.error
import urllib.request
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


def _dbutils():
    """dbutils on a Databricks cluster, or None (local runs, tests)."""
    try:
        from databricks.sdk.runtime import dbutils  # bundled with Databricks Runtime

        return dbutils
    except Exception:
        pass
    try:
        from pyspark.dbutils import DBUtils
        from pyspark.sql import SparkSession

        return DBUtils(SparkSession.builder.getOrCreate())
    except Exception:
        return None


def _workspace_url_from_spark() -> str:
    try:
        from pyspark.sql import SparkSession

        url = SparkSession.builder.getOrCreate().conf.get("spark.databricks.workspaceUrl")
        return f"https://{url}" if url and not url.startswith("http") else (url or "")
    except Exception:
        return ""


def databricks_credentials(secret_scope: str, token_key: str) -> tuple[str, str, str]:
    """(host, token, source) for the Jobs API, without databricks-sdk auth.

    Order: env DATABRICKS_HOST/DATABRICKS_TOKEN, then the run's own context token,
    then a token stored in the secret scope. Nothing is installed or changed on the
    cluster. The token is never logged.
    """
    host = os.environ.get("DATABRICKS_HOST", "").rstrip("/")
    token = os.environ.get("DATABRICKS_TOKEN", "")
    source = "env" if token else ""
    dbu = None if (host and token) else _dbutils()
    if dbu is not None and not token:
        try:
            ctx = dbu.notebook.entry_point.getDbutils().notebook().getContext()
            token = ctx.apiToken().get() or ""
            host = host or (ctx.apiUrl().get() or "").rstrip("/")
            source = "run context" if token else ""
        except Exception as e:
            logger.info("Run context token not available (%s)", type(e).__name__)
    if dbu is not None and not token:
        try:
            token = dbu.secrets.get(scope=secret_scope, key=token_key) or ""
            source = f"secret {secret_scope}/{token_key}" if token else ""
        except Exception as e:
            logger.info(
                "Secret %s/%s not available (%s)", secret_scope, token_key, type(e).__name__
            )
    host = host or _workspace_url_from_spark().rstrip("/")
    return host, token, source


def run_now(
    host: str, token: str, job_id: int, alert: dict[str, Any], timeout: float = 15.0
) -> int:
    """POST /api/2.1/jobs/run-now. Returns the run id. Retries only 429/5xx."""
    body = json.dumps(
        {"job_id": job_id, "job_parameters": {"payload_json": json.dumps(alert)}}
    ).encode("utf-8")
    last_err = ""
    for attempt in range(3):
        req = urllib.request.Request(
            f"{host}/api/2.1/jobs/run-now",
            data=body,
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return int(json.loads(resp.read().decode("utf-8"))["run_id"])
        except urllib.error.HTTPError as e:
            last_err = f"HTTP {e.code}: {e.read()[:300]!r}"
            if e.code != 429 and e.code < 500:
                break  # bad job id / no permission: retrying won't help
        if attempt < 2:
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"jobs/run-now failed: {last_err}")


def trigger_alert_job(
    job_id: int,
    alert: dict[str, Any],
    secret_scope: str = "orion-alerts",
    token_key: str = "databricks_token",
) -> int:
    """Start the alert job without waiting for it. Returns the run id."""
    host, token, source = databricks_credentials(secret_scope, token_key)
    if not host or not token:
        raise RuntimeError(
            "No Databricks host/token: run context token unavailable and secret "
            f"{secret_scope}/{token_key} not set"
        )
    logger.info("Jobs API auth: %s", source)
    return run_now(host, token, job_id, alert)


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Orion v5 -> critical alert job relay")
    p.add_argument("--study-id", required=True, help="Same study UID the Orion task got")
    p.add_argument(
        "--data-dir",
        default="/data",
        help="Orion CXR_DATA_DIR (v5 default /data when pipeline.data_dir is unset)",
    )
    p.add_argument("--alert-job-id", type=int, default=None, help="orion-critical-alert job ID")
    p.add_argument("--secret-scope", default="orion-alerts", help="Scope for the fallback token")
    p.add_argument(
        "--token-secret-key",
        default="databricks_token",
        help="Fallback API token key, used only if the run context has no token",
    )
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

    run_id = trigger(args.alert_job_id, alert, args.secret_scope, args.token_secret_key)
    logger.info("Alert job %s started, run_id=%s", args.alert_job_id, run_id)
    return 0


if __name__ == "__main__":
    # Databricks flags sys.exit(0) as a failure, so exit only on error (same as Orion).
    _rc = main()
    if _rc:
        sys.exit(_rc)
