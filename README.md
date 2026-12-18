# orion-critical-alert

Sends a Teams alert when Orion CXR v5 finds a critical class:
**Pneumothorax** or **Pleural Effusion** (Orion class `Effusion`).

Nothing in Orion changes: not its code, not its job, not its cluster. A
separate Databricks job reads Orion's governance database, where Orion logs
every finished study, and posts the card.

```
Orion job (unchanged) ──writes──► Postgres orion_governance
                                        ▲  read-only, every 90 s
Critical-Class-Alert-Job (continuous, cluster Orion CXR Clinical Drift Monitoring)
  [critical-class-alert: db_poller.py]  new finished study with Pneumothorax/Effusion → Teams Workflow webhook
```

A card arrives within about 90 seconds after Orion finishes a study (poll interval).

## Where the data comes from

Orion writes these rows at the end of each study run, in the same second.

| Card field | Source in `orion_governance` |
|---|---|
| Study ID | `orion_job_tat.study_guid` (the original StudyInstanceUID) |
| Critical Class | `orion_detection_output` rows whose `classes_registry.class_name` is `Pneumothorax` or `Effusion` |
| Model Confidence | highest `orion_detection_output.box_confidence` for that class (M8 detector box score) |
| Modality | `orion_instance_input.modality` |

`orion_detection_output` holds only boxes above Orion's clinical threshold:
on prod data, every study with a Pneumothorax or Effusion row has that class
in its AI report, and none says "no pneumothorax / no effusion". So a row
there means Orion reported the finding.

One card per study. If both classes are found, they are in the same card.

## How the poller works

- Every `--interval` seconds (90) it reads studies whose
  `orion_job_tat.job_end_time` is in the last `--lookback-minutes` (15).
- It skips studies it already alerted. Sent study IDs are kept in
  `/Workspace/Shared/orion-critical-alert-state/sent_studies.json` (3 days).
  A study re-read in the next poll is not sent twice, and a failed post is
  tried again in the next poll.
- After `--max-minutes` (60) it returns. The job is **continuous**, so
  Databricks starts it again at once. After 10 failed polls in a row it
  fails, and the continuous job restarts it with backoff.
- On first start it looks back only 15 minutes, so old studies are not
  sent.
- The session is read-only. The poller never writes to the database.
- DB access: `psycopg2` if the runtime has it, otherwise Spark JDBC with the
  PostgreSQL driver that ships with Databricks Runtime. Nothing is installed.

## Files

| File | What it does |
|---|---|
| `db_poller.py` | **In use.** Polls `orion_governance`, posts one card per critical study |
| `poller_job.json` | Definition of the live job `Critical-Class-Alert-Job` (ID `746270242417468`), continuous |
| `alert_core.py` | Card, HTTP post, class names (shared) |
| `send_teams_alert.py` | Posts a card from a payload JSON (local tests, manual re-sends). Not deployed |
| `alert_job.json` | Job definition for `send_teams_alert.py`. Not deployed: the same job now runs the poller |
| `critical_relay.py`, `orion_relay_task.json` | Earlier design that needs a task in the Orion job. Not deployed |

## Setup

1. **Teams Workflow.** Teams > Workflows > template *"Send webhook alerts
   to a chat"*. In the "Post card in a chat or channel" step choose
   **Post in: Chat with Flow bot** (not "Chat with yourself", which fails).
   For a channel use *"Post to a channel when a webhook request is
   received"*. Copy the URL.
2. **Secrets** in scope `orion-alerts`. In a notebook (the SDK on DBR 14.3
   needs the context token passed in):
   ```python
   import getpass
   from databricks.sdk import WorkspaceClient
   ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
   w = WorkspaceClient(host=ctx.apiUrl().get(), token=ctx.apiToken().get())
   # w.secrets.create_scope(scope="orion-alerts")   # once
   for key in ["teams_workflow_url", "pg_host", "pg_db", "pg_user", "pg_password"]:
       w.secrets.put_secret(scope="orion-alerts", key=key, string_value=getpass.getpass(key + ": "))
   ```
   Clear the notebook outputs afterwards. To move from the test chat to the
   channel, change only `teams_workflow_url`.
3. **Poller job.** The live job is `Critical-Class-Alert-Job` (ID
   `746270242417468`), task `critical-class-alert`, path `db_poller.py`,
   max concurrent runs 1, no task retries, trigger **Continuous**. To
   recreate it: Jobs > Create > Edit as JSON, paste `poller_job.json`
   (delete the `_readme` line). It runs on `Orion CXR Clinical Drift
   Monitoring` (`1112-044900-z1cib15o`). The job's *Run as* identity needs
   *Can Restart* on that cluster and read access to the secret scope.
4. Start it first with
   `["--once","--dry-run","--lookback-minutes","1440","--secret-scope","orion-alerts"]`
   (logs `Would send (dry run)` per study, posts nothing). Then set the
   parameters from `poller_job.json` and add the Continuous trigger.
   Use **Run now** after a merge, not *Repair run*: a repair re-uses the
   Git commit of the original run.

   Secret values are stripped of surrounding spaces. A stray space in
   `pg_user` gives `password authentication failed`. Check lengths with
   `len(dbutils.secrets.get("orion-alerts", key))`.

The cluster runs 24×7 (chosen 2026-12-18): the continuous job keeps it
busy. Auto-termination stays at 120 minutes on purpose: it has no effect
while the job runs, and stops the cluster (and the cost) two hours after the
job is paused or keeps failing. Watch the job's failure notifications. For
this the cluster was moved from a GPU node (`Standard_NC4as_T4_v3`) to a CPU
node, `Standard_DS3_v2` (4 cores, 14 GB, 0.75 DBU/h), single node, DBR 17.3
LTS ML. Rough cost 24×7: ~$470-510 a month (all-purpose DBU + VM); check the
Azure bill for the real figure. `Standard_D4ds_v5` was not used: the
subscription had no vCPU quota left for that family. Workloads on this
cluster that need a GPU no longer run there.

Studies by hour (30 days to 2026-12-18): 98% finish between 08:00 and 23:00
IST, the peak is 09:30-12:30 IST; about 3 critical studies a month finish at
night. Running only 08:00-23:00 IST with a morning catch-up would cost about
a third less, if 24×7 is ever too expensive.

## Testing

```powershell
.venv\Scripts\python -m pytest -q
.venv\Scripts\python send_teams_alert.py --payload-file samples/alert_both.json --dry-run
```

On Databricks: run the job once with
`["--once", "--dry-run", "--lookback-minutes", "1440"]` to see the alerts of
the last 24 hours in the log without posting anything.

For a test card without the database, run locally:
`.venv\Scripts\python send_teams_alert.py --payload-file samples/alert_both.json --webhook-url "<URL>"`.

## Behaviour

| Case | Result |
|---|---|
| Normal study, or no Pneumothorax/Effusion | Nothing sent |
| Same study seen again (next poll, re-run of Orion) | Not sent again (within 3 days) |
| Teams post fails | Logged, tried again next poll |
| Database unreachable | Logged; after 10 failures in a row the run fails and restarts |
| Webhook 5xx / 429 / network error | 2 retries inside one post |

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

The tests check that:

- the poller query covers the lookback window and both classes
- both classes in a study give **one** alert, Pneumothorax first, highest score per class
- a study is alerted once; a failed post is retried in the next poll
- the sent-studies file is saved, read back and pruned
- the poll loop stops at `--max-minutes` and fails after repeated DB errors
- the manual alert job rejects a bad `payload_json`, posts the card, and
  fails without a webhook URL
- the card has the shape a Teams Workflow webhook expects
- (earlier relay design) Orion v5 result parsing and DICOM modality reading

The tests never call Teams, Databricks or the database.

The jobs pull `main` on every run, so a merge to `main` is a production
deploy. Protect `main` so changes go through a pull request with passing CI.
