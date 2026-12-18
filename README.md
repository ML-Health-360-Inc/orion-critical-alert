# orion-critical-alert

Sends a Teams alert as soon as Orion CXR v5 finds a critical class:
**Pneumothorax** or **Pleural Effusion** (Orion class `Effusion`).

The Orion code is not changed. The Orion job gets one small task, and the
alert itself is a separate Databricks job that runs on the all-purpose
cluster `Orion CXR Clinical Drift Monitoring`.

```
Orion job (cluster Orion-CXR-v5.0)
  [orion task] ──► [critical_relay]   reads /data/cxr_study_jobs/<study>/, ~2 s
                        │  critical found → start alert job with payload_json
                        ▼                    (does not wait)
Alert job (separate job, cluster Orion CXR Clinical Drift Monitoring)
  [send_teams_alert]  payload_json → Teams Workflow webhook
```

## Why a relay task

Orion v5 has no `pipeline.data_dir` in its config, so it writes to `/data`,
which is the cluster's **local disk**. No other cluster can read it, and
it is lost when the cluster terminates. So the relay runs on the same
cluster right after Orion, reads the result there and hands a small JSON to
the alert job. The alert job reads no files, so it runs on a different
cluster, `Orion CXR Clinical Drift Monitoring` (DBR 17.3 LTS ML).

That cluster terminates after 120 minutes idle. If it is not running when
an alert comes, the alert waits for it to start (several minutes).

We do not move `data_dir` to shared storage. That would keep every study's
DICOMs and PNGs (patient data) on permanent storage and slow Orion down.

## Card

One card per study. If both classes are found, they are in the same card.

| Field | Source |
|---|---|
| Study ID | `original_study_instance_uid` in `pipeline_results.json` (falls back to `--study-id`) |
| Critical Class | `models.detector.active_classes` (M8 detector) |
| Modality | DICOM header of the first image in `pacs_download/` (not in `pipeline_results.json`) |
| Model Confidence | highest `models.overlay_findings[*][].score` for that class (M8 detector box score) |

The confidence is the **M8 detector box score**. The BC gate probabilities
are per group ("Pleural" covers both classes), so they cannot be used per
class. If Orion's zone mapping failed, `overlay_findings` is empty and the
card says `Not available`.

## Files

| File | Runs where | What it does |
|---|---|---|
| `critical_relay.py` | Orion job, Orion's GPU cluster | Reads the result, starts the alert job if critical |
| `send_teams_alert.py` | Alert job, cluster Orion CXR Clinical Drift Monitoring | Builds the card from `payload_json`, posts to Teams |
| `alert_core.py` | both | Orion v5 parsing, card, HTTP |
| `alert_job.json` | | Alert job definition |
| `orion_relay_task.json` | | Task to add to the Orion job |

`payload_json` example: `samples/alert_both.json`.

## Setup

1. **Teams Workflow.** In Teams, open Workflows and use the template
   *"Send webhook alerts to a chat"* (personal test) or *"Post to a channel
   when a webhook request is received"* (real channel). Copy the URL.
2. **Secret.**
   ```powershell
   databricks secrets create-scope orion-alerts
   databricks secrets put-secret orion-alerts teams_workflow_url --string-value "<workflow URL>"
   ```
   To move from personal chat to the channel, change only this secret.
3. **GitHub credential** (only while the repo is private). Databricks >
   User settings > Linked accounts > GitHub, with a fine-grained token that
   can read this repo (Contents: Read-only). It must belong to the identity
   the jobs run as.
4. **Alert job.** Jobs > Create > Edit as JSON, paste `alert_job.json`
   (delete the `_readme` line). Note the job ID. It uses
   `existing_cluster_id` `1112-044900-z1cib15o` (`Orion CXR Clinical Drift
   Monitoring`, DBR 17.3 LTS ML, Dedicated access). The job's *Run as*
   identity must be the cluster's dedicated user or in its dedicated group,
   and must have *Can Restart* on the cluster. No libraries
   or environment variables are needed: the code uses the standard library,
   and `dbutils` / `databricks-sdk` come with the runtime. If the Orion
   cluster changes (for example to a new runtime), update the ID here.
5. **Git folder for the relay.** Workspace > Shared > Create > Git folder,
   URL of this repo, path `/Workspace/Shared/orion-critical-alert`. After
   every merge to `main`, open it and click Pull.
6. **Relay task.** Add `orion_relay_task.json` to the Orion job. It must use
   the same compute as the Orion task (`Orion-CXR-v5.0`,
   `1012-043351-ftod9uos`), and the same study ID value. Alert job ID:
   `746270242417468`.
7. **Permission.** The identity the Orion job runs as needs *Can Manage Run*
   on the alert job.
8. **Relay auth.** The relay calls the Jobs REST API (`/api/2.1/jobs/run-now`)
   with the standard library, not `databricks-sdk`, because the SDK on DBR
   14.3 cannot find credentials by itself. It uses the run's own context
   token. Only if that is missing, it reads a token from secret
   `orion-alerts/databricks_token` (a service principal token that can run
   the alert job). Nothing is installed on the Orion cluster.

## Testing (prod untouched)

```powershell
# 1. Local: lint + tests + card preview
.venv\Scripts\python -m pytest -q
.venv\Scripts\python send_teams_alert.py --payload-file samples/alert_both.json --dry-run

# 2. Local: real post to your personal chat
.venv\Scripts\python send_teams_alert.py --payload-file samples/alert_both.json --webhook-url "<personal chat workflow URL>"
```

3. **Alert job alone.** Run now with different parameters, `payload_json` =
   contents of `samples/alert_both.json`. The card must arrive in the chat.
4. **Relay on the real cluster.** Do not clone the Orion job: a clone runs
   the whole Orion pipeline again, with its side effects. Instead make a
   one-task test job with only the relay task, on `Orion-CXR-v5.0`. Run it
   while the cluster is still up after a prod Orion run of a study with
   pneumothorax or effusion (`/data` is lost when the cluster terminates).
   First with `--dry-run` instead of `--alert-job-id`: check the printed
   payload and the modality in the task log.
5. **End to end.** Same test job without `--dry-run`, with `--alert-job-id`.
   The card must arrive, and the log shows `Jobs API auth: run context`.
6. **Prod.** Add the relay task to the prod Orion job. Keep the
   personal-chat secret for a day, then switch it to the channel URL.

## Behaviour

| Case | Result |
|---|---|
| Normal, or abnormal without a critical class | Relay logs and exits 0, nothing sent |
| Orion failed before writing results | Relay exits 1 (`run_if: ALL_DONE`, so it still checks) |
| Orion failed after writing results (e.g. report POST) | Alert still goes out |
| Bad `payload_json` | Alert job fails at once |
| Webhook 5xx / 429 / network error | 2 retries in code + 1 job retry, then the job fails |
| Webhook other 4xx | Fails at once (wrong URL or payload) |

The relay starts the alert job and returns at once, so the Orion run is not
held up by Teams.

## Development

CI (`.github/workflows/ci.yml`) runs on every pull request and push to `main`:

| Check | Command | What it catches |
|---|---|---|
| ruff | `ruff check .` | Bugs and style problems: unused imports, undefined names, import order, outdated syntax |
| black | `black --check .` | Code not formatted the standard way |
| pytest | `python -m pytest -q` | Changes that break the alert logic |

Settings are in `pyproject.toml` (line length 100).

```powershell
python -m venv .venv
.venv\Scripts\pip install -r requirements-dev.txt
.venv\Scripts\ruff check --fix .
.venv\Scripts\black .
.venv\Scripts\python -m pytest -q
```

The tests use the Orion v5 sample results in `samples/` and check that:

- both classes in a study give **one** alert, with the highest score per class
- an effusion-only study gives a one-class alert
- a class with no overlay box gives `Not available`
- normal studies and abnormal studies without a critical class send nothing
- the relay reads the modality from a real DICOM and skips non-DICOM files
- the relay starts the alert job with JSON-safe `payload_json`, and fails
  when the result is missing or the job ID is not given
- the relay's `jobs/run-now` call sends the right URL, token and
  `job_parameters`, does not retry on 403, and fails clearly without
  credentials
- the alert job rejects a bad `payload_json`, posts the card, and fails
  without a webhook URL
- the card has the shape a Teams Workflow webhook expects

The tests never call Teams or Databricks.

The alert job pulls `main` on every run, so a merge to `main` is a
production deploy for it. Protect `main` so changes go through a pull
request with passing CI.
