#!/usr/bin/env python3
"""
DB poller: sends the Teams alert from Orion's governance database.

Orion v5 writes every finished study to Postgres `orion_governance` at the end of
its run (orion_job_tat.job_end_time, and in the same second its detections in
orion_detection_output). This task polls that database, so nothing in the Orion
job or the Orion cluster changes.

Per study:
  Study ID         orion_job_tat.study_guid (the original StudyInstanceUID)
  Critical class   orion_detection_output rows of class Pneumothorax / Effusion.
                   Orion stores only boxes above its clinical threshold there:
                   every such study's AI report mentions the class.
  Confidence       highest box_confidence for that class
  Modality         orion_instance_input.modality

Each poll re-reads the last --lookback-minutes of finished studies and skips
studies already alerted, so a late insert or a restart does not lose or repeat
an alert. Sent study IDs are kept in --state-file.

Runs for --max-minutes, then returns; run it as a Databricks *continuous* job so
it starts again at once. Reads only (read-only session). Standard library plus
the Postgres driver already on Databricks Runtime (psycopg2, or Spark JDBC).

Usage:
  python db_poller.py [--interval 60] [--lookback-minutes 15] [--max-minutes 60]
                      [--secret-scope orion-alerts] [--state-file PATH] [--dry-run] [--once]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from collections.abc import Callable, Iterable
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from alert_core import CRITICAL_CLASSES, build_card, post_json

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("orion_db_poller")

DEFAULT_STATE_FILE = "/Workspace/Shared/orion-critical-alert-state/sent_studies.json"
STATE_KEEP_DAYS = 3

# One row per (study, critical class). {since} is a UTC timestamp literal that this
# module formats itself (never user input). Orion stores naive UTC timestamps.
CRITICAL_SQL = """
with done as (
    select study_guid, max(job_end_time) as job_end_time
    from orion_job_tat
    where job_end_time > timestamp '{since}'
    group by study_guid
)
select done.study_guid,
       done.job_end_time,
       c.class_name,
       max(d.box_confidence) as confidence,
       (select min(i.modality) from orion_instance_input i
         where i.study_guid = done.study_guid and i.modality is not null) as modality
from done
join orion_detection_output d on d.study_guid = done.study_guid
join classes_registry c on c.class_id = d.class_id
where c.class_name in ({classes})
group by done.study_guid, done.job_end_time, c.class_name
order by done.job_end_time
"""


def build_query(since: datetime) -> str:
    classes = ", ".join("'" + c.replace("'", "''") + "'" for c in CRITICAL_CLASSES)
    return CRITICAL_SQL.format(since=since.strftime("%Y-%m-%d %H:%M:%S"), classes=classes)


# --------------------------------------------------------------------------
# Rows -> alerts
# --------------------------------------------------------------------------


def alerts_from_rows(rows: Iterable[tuple]) -> list[dict[str, Any]]:
    """(study_guid, job_end_time, class_name, confidence, modality) rows -> one alert per study."""
    by_study: dict[str, dict[str, Any]] = {}
    for study, _end, cls, conf, modality in rows:
        if cls not in CRITICAL_CLASSES:
            continue
        a = by_study.setdefault(study, {"study_id": study, "modality": modality or "", "found": {}})
        if modality and not a["modality"]:
            a["modality"] = modality
        prev = a["found"].get(cls)
        if conf is not None and (prev is None or conf > prev):
            a["found"][cls] = float(conf)
        else:
            a["found"].setdefault(cls, prev)
    alerts = []
    for a in by_study.values():
        classes = [
            {
                "name": CRITICAL_CLASSES[c],
                "confidence": None if a["found"][c] is None else round(a["found"][c], 4),
            }
            for c in CRITICAL_CLASSES
            if c in a["found"]
        ]
        alerts.append(
            {"study_id": a["study_id"], "modality": a["modality"], "critical_classes": classes}
        )
    return alerts


# --------------------------------------------------------------------------
# State (study IDs already alerted)
# --------------------------------------------------------------------------


def load_state(path: str) -> dict[str, str]:
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        return {str(k): str(v) for k, v in data.items()} if isinstance(data, dict) else {}
    except FileNotFoundError:
        return {}
    except Exception as e:
        logger.warning("State file %s unreadable (%s); starting empty", path, e)
        return {}


def save_state(path: str, sent: dict[str, str], now: datetime) -> None:
    cutoff = (now - timedelta(days=STATE_KEEP_DAYS)).isoformat()
    keep = {k: v for k, v in sent.items() if v >= cutoff}
    sent.clear()
    sent.update(keep)
    try:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        tmp = f"{path}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(keep, f)
        os.replace(tmp, path)
    except Exception as e:
        logger.warning("Could not save state file %s (%s); dedup kept in memory only", path, e)


# --------------------------------------------------------------------------
# Databricks / DB access
# --------------------------------------------------------------------------


def _secret(scope: str, key: str) -> str:
    """Secret value with surrounding whitespace removed (stray spaces/newlines from pasting)."""
    env = os.environ.get(f"ORION_{key.upper()}")
    if env:
        return env.strip()
    from databricks.sdk.runtime import dbutils  # bundled with Databricks Runtime

    return dbutils.secrets.get(scope=scope, key=key).strip()


def make_fetch(scope: str) -> Callable[[str], list[tuple]]:
    """Return fetch(sql) -> rows, using psycopg2 if present, else Spark JDBC."""
    host = _secret(scope, "pg_host")
    db = _secret(scope, "pg_db")
    user = _secret(scope, "pg_user")
    password = _secret(scope, "pg_password")

    try:
        import psycopg2  # usually present on Databricks Runtime ML

        def fetch_pg(sql: str) -> list[tuple]:
            conn = psycopg2.connect(
                host=host,
                dbname=db,
                user=user,
                password=password,
                sslmode="require",
                connect_timeout=15,
            )
            try:
                conn.set_session(readonly=True, autocommit=True)
                with conn.cursor() as cur:
                    cur.execute(sql)
                    return list(cur.fetchall())
            finally:
                conn.close()

        logger.info("DB access: psycopg2")
        return fetch_pg
    except ImportError:
        pass

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    url = f"jdbc:postgresql://{host}:5432/{db}?sslmode=require&readOnly=true"

    def fetch_jdbc(sql: str) -> list[tuple]:
        df = (
            spark.read.format("jdbc")
            .option("url", url)
            .option("driver", "org.postgresql.Driver")
            .option("user", user)
            .option("password", password)
            .option("query", sql)
            .load()
        )
        return [tuple(r) for r in df.collect()]

    logger.info("DB access: Spark JDBC")
    return fetch_jdbc


# --------------------------------------------------------------------------
# Poll loop
# --------------------------------------------------------------------------


def poll_once(
    fetch: Callable[[str], list[tuple]],
    send: Callable[[dict[str, Any]], None],
    sent: dict[str, str],
    now: datetime,
    lookback_minutes: float,
    dry_run: bool = False,
) -> int:
    """One poll. Returns how many alerts were sent."""
    rows = fetch(build_query(now - timedelta(minutes=lookback_minutes)))
    count = 0
    for alert in alerts_from_rows(rows):
        sid = alert["study_id"]
        if sid in sent:
            continue
        try:
            send(alert)
        except Exception as e:
            logger.error("Alert for %s failed, will retry next poll: %s", sid, e)
            continue
        sent[sid] = now.isoformat()
        count += 1
        logger.info(
            "%s: study=%s modality=%s classes=%s",
            "Would send (dry run)" if dry_run else "Alert sent",
            sid,
            alert["modality"] or "-",
            [c["name"] for c in alert["critical_classes"]],
        )
    return count


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Orion governance DB -> Teams critical alert")
    p.add_argument("--interval", type=float, default=60, help="Seconds between polls")
    p.add_argument("--lookback-minutes", type=float, default=15)
    p.add_argument("--max-minutes", type=float, default=60, help="Return after this long")
    p.add_argument("--secret-scope", default="orion-alerts")
    p.add_argument("--webhook-secret-key", default="teams_workflow_url")
    p.add_argument("--state-file", default=DEFAULT_STATE_FILE)
    p.add_argument("--dry-run", action="store_true", help="Log alerts, do not post")
    p.add_argument("--once", action="store_true", help="Poll once and return")
    return p.parse_args(argv)


def main(argv=None, fetch=None, send=None, clock=None, sleep=time.sleep) -> int:
    args = parse_args(argv)
    clock = clock or (lambda: datetime.now(timezone.utc).replace(tzinfo=None))
    fetch = fetch or make_fetch(args.secret_scope)
    if send is None:
        if args.dry_run:

            def send(alert):
                print(json.dumps(alert, indent=2))

        else:
            url = _secret(args.secret_scope, args.webhook_secret_key)

            def send(alert):
                post_json(url, build_card(alert))

    sent = {} if args.dry_run else load_state(args.state_file)
    start = clock()
    deadline = start + timedelta(minutes=args.max_minutes)
    logger.info(
        "Polling every %ss, lookback %s min, %d studies already alerted",
        args.interval,
        args.lookback_minutes,
        len(sent),
    )
    failures = 0
    while True:
        now = clock()
        try:
            if (
                poll_once(fetch, send, sent, now, args.lookback_minutes, args.dry_run)
                and not args.dry_run
            ):
                save_state(args.state_file, sent, now)
            failures = 0
        except Exception as e:
            failures += 1
            logger.error("Poll failed (%d in a row): %s", failures, e)
            if failures >= 10:
                return 1  # let the continuous job restart and surface the error
        if args.once:
            return 1 if failures else 0
        if clock() >= deadline:
            return 0
        sleep(args.interval)


if __name__ == "__main__":
    # Databricks flags sys.exit(0) as a failure, so exit only on error.
    _rc = main()
    if _rc:
        raise SystemExit(_rc)
