<p align="center">
  <img src="assets/banner.svg" alt="Orion Critical Alert: Teams alert when Orion CXR v5 finds Pneumothorax or Pleural Effusion" width="100%">
</p>

<p align="center">
  <a href="https://github.com/ML-Health-360-Inc/orion-critical-alert/actions/workflows/ci.yml"><img src="https://github.com/ML-Health-360-Inc/orion-critical-alert/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://img.shields.io/badge/status-live-16a34a" alt="Status: live">
  <img src="https://img.shields.io/badge/trigger-continuous%20%C2%B7%2090%20s-2563eb" alt="Trigger: continuous, every 90 s">
  <img src="https://img.shields.io/badge/DB-read--only-0f766e" alt="DB: read-only">
  <img src="https://img.shields.io/badge/runtime%20libraries-none%20installed-64748b" alt="No runtime libraries installed">
</p>

<p align="center">
  <a href="#-how-it-works">How it works</a> ·
  <a href="#-decisions">Decisions</a> ·
  <a href="#-runbook">Runbook</a> ·
  <a href="#-testing">Testing</a> ·
  <a href="#-development">Development</a>
</p>

---

When Orion CXR v5 finds **Pneumothorax** or **Pleural Effusion** (Orion class
`Effusion`), a card arrives in Microsoft Teams with the **Study ID**,
**Critical Class**, **Modality** and **Model Confidence**.

> [!IMPORTANT]
> **Nothing in Orion changes**: not its code, not its job, not its cluster.
> A separate Databricks job reads Orion's governance database, where Orion
> logs every finished study, and posts the card.

## ⚡ How it works

<p align="center">
  <img src="assets/flow.svg" alt="Orion CXR v5 writes to Postgres orion_governance. Critical-Class-Alert-Job reads it every 90 seconds and posts one card per study to a Teams Workflow webhook." width="100%">
</p>

```mermaid
sequenceDiagram
    autonumber
    participant O as Orion CXR v5 job
    participant DB as Postgres orion_governance
    participant P as Critical-Class-Alert-Job<br/>(db_poller.py)
    participant S as sent_studies.json
    participant T as Teams Workflow
    O->>DB: study finished: job_tat + detection_output rows
    loop every 90 s
        P->>DB: studies finished in the last 15 min with Pneumothorax / Effusion
        DB-->>P: study_guid, class, confidence, modality
        P->>S: already alerted?
        alt new study
            P->>T: POST Adaptive Card (one per study)
            T-->>P: 2xx
            P->>S: save study_guid (kept 3 days)
        else already sent
            P-->>P: skip
        end
    end
```

A card arrives about **1.5 minutes** after Orion finishes a study.

<p align="center">
  <img src="assets/card.svg" alt="Sample Teams card with fake values: Study ID, Critical Class Pneumothorax and Pleural Effusion, Modality DX, Model Confidence per class" width="520">
</p>

### Where the data comes from

Orion writes these rows at the end of each study run, in the same second.

| Card field | Source in `orion_governance` |
|---|---|
| Study ID | `orion_job_tat.study_guid` (the original StudyInstanceUID) |
| Critical Class | `orion_detection_output` rows whose `classes_registry.class_name` is `Pneumothorax` or `Effusion` |
| Model Confidence | highest `orion_detection_output.box_confidence` for that class (M8 detector box score) |
| Modality | `orion_instance_input.modality` |

`orion_detection_output` holds only boxes above Orion's clinical threshold.
On prod data, every study with a Pneumothorax or Effusion row has that class
in its AI report, and none says "no pneumothorax / no effusion". So a row
there means Orion reported the finding.

### Poll loop

```mermaid
flowchart LR
    A([Run starts]) --> B[Load sent_studies.json]
    B --> C{{Query last 15 min}}
    C -->|no critical study| W[Wait 90 s]
    C -->|critical study| D{Already sent?}
    D -->|yes| W
    D -->|no| E[POST card]
    E -->|ok| F[Save study ID] --> W
    E -->|fails| W
    W --> G{60 min passed?}
    G -->|no| C
    G -->|yes| H([Run ends · continuous trigger starts the next])
    C -.->|10 DB errors in a row| X([Run fails · restarted with backoff])
```

- It reads studies whose `orion_job_tat.job_end_time` is in the last
  `--lookback-minutes` (15), every `--interval` seconds (90).
- Sent study IDs are kept in
  `/Workspace/Shared/orion-critical-alert-state/sent_studies.json` for 3
  days. A study read again in the next poll, or re-run through Orion within 3
  days, is not sent twice. A failed post is tried again in the next poll.
- After `--max-minutes` (60) the run returns and the continuous trigger
  starts the next one. On a fresh start it looks back only 15 minutes, so
  old studies are not sent.
- The DB session is read-only. The poller never writes to the database.
- DB access is `psycopg2` if the runtime has it, otherwise Spark JDBC with
  the PostgreSQL driver that ships with Databricks Runtime. Nothing is
  installed on the cluster.

## 🧭 Decisions

Everything below was decided between 2026-12-16 and 2026-12-18.

| Topic | Decision | Why |
|---|---|---|
| Critical classes | Pneumothorax and Pleural Effusion (`Effusion`) | Clinical ask |
| Card | One Adaptive Card per study, both classes in the same card. Fields: Study ID, Critical Class, Modality, Model Confidence | One alert per patient study, no duplicates |
| Source of truth | **Read the Postgres `orion_governance` DB** | No change to the Orion job at all. A relay task inside the Orion job, and a second job started by it, were built first and dropped |
| Where it runs | Job `Critical-Class-Alert-Job` (ID `746270242417468`), reusing the existing job | No new jobs |
| Cluster | `Orion CXR Clinical Drift Monitoring`, moved from GPU to CPU `Standard_DS3_v2` (4 cores, 14 GB, single node, DBR 17.3 LTS ML) | Cheapest option that works. Serverless was too expensive. `D4ds_v5` had no vCPU quota |
| Hours | **24×7**, continuous trigger | Critical studies also come at night (about 3 a month). A scheduled window in Puerto Rico / IST time was considered and not used |
| Interval | Check every **90 s**, look back 15 min | Fast enough; the lookback is far longer than the interval, so no study is missed |
| Auto-termination | Kept at **120 min** | No effect while the job runs; stops the cost if the job is paused or keeps failing |
| Libraries | **None installed** | Do not affect the shared runtime. Standard library + runtime's own `psycopg2` / JDBC |
| Secrets | Databricks secret scope `orion-alerts` | Nothing secret in the repo |
| Teams | Workflow *"Send webhook alerts to a chat"* posting in **Chat with Flow bot** for testing; a channel workflow for production | "Chat with yourself" fails with the Flow bot |
| Confidence | No extra cut-off: every box Orion stores is alerted | Orion already applies its clinical threshold. Low scores (for example Pneumothorax 0.06) do alert |

<details>
<summary><b>Cost and load</b></summary>

- `Standard_DS3_v2` 24×7: about **$470–510 a month** (all-purpose DBU at
  0.75 DBU/h + VM). The GPU node (`Standard_NC4as_T4_v3`) would be about
  $750–800. Check the Azure bill for the real figure.
- Studies by hour, 30 days to 2026-12-18: 98% finish between 08:00 and 23:00
  IST, peak 09:30–12:30 IST. About 3 critical studies a month finish at
  night.
- Volume: about 5 critical studies a day, 48 in 30 days.
- Running only 08:00–23:00 IST with a morning catch-up would cost about a
  third less, if 24×7 is ever too expensive.
- Workloads on the Drift cluster that need a GPU no longer run there.

</details>

<details>
<summary><b>Earlier designs (kept in the repo, not deployed)</b></summary>

| File | Design | Why not used |
|---|---|---|
| `critical_relay.py`, `orion_relay_task.json` | Extra task in the Orion job reads Orion's output files and starts the alert job | Changes the Orion job |
| `send_teams_alert.py`, `alert_job.json` | Job that posts a card from a `payload_json` parameter | Needs someone to start it; still useful for manual re-sends and local tests |

</details>

## 📁 Files

| File | What it does |
|---|---|
| `db_poller.py` | **Live.** Polls `orion_governance`, posts one card per critical study |
| `poller_job.json` | Definition of the live job `Critical-Class-Alert-Job`, continuous |
| `alert_core.py` | Card, HTTP post with retries, class names (shared) |
| `send_teams_alert.py` | Posts a card from a payload JSON (manual re-sends, local tests) |
| `tests/` | Unit tests; they never call Teams, Databricks or the database |
| `assets/` | README images |

## 🛠 Runbook

### Live settings

| Setting | Value |
|---|---|
| Job | `Critical-Class-Alert-Job` (ID `746270242417468`), task `critical-class-alert` |
| Source | Git, branch `main`, path `db_poller.py` |
| Cluster | `Orion CXR Clinical Drift Monitoring` (`1112-044900-z1cib15o`) |
| Trigger | Continuous, max concurrent runs 1, no task retries |
| Parameters | `["--interval","90","--lookback-minutes","15","--max-minutes","60","--secret-scope","orion-alerts"]` |
| Healthy log line | `Polling every 90.0s, lookback 15.0 min, N studies already alerted` |

The job pulls `main` on every run, so **a merge to `main` is a production
deploy**. A running run keeps its old code and parameters: after a change,
cancel the current run and the continuous trigger starts a new one.

### Set up from scratch

1. **Teams Workflow.** Teams > Workflows > *"Send webhook alerts to a
   chat"*. In "Post card in a chat or channel" choose **Post in: Chat with
   Flow bot**. For a channel use *"Post to a channel when a webhook request
   is received"*. Copy the URL.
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
   Then **Clear all outputs**: the webhook URL is a secret.
3. **Job.** Jobs > Create > Edit as JSON, paste `poller_job.json` (delete the
   `_readme` line). The job's *Run as* identity needs *Can Restart* on the
   cluster and read access to the secret scope.
4. **Dry run.** Run once with
   `["--once","--dry-run","--lookback-minutes","1440","--secret-scope","orion-alerts"]`.
   It logs `Would send (dry run)` per study and posts nothing.
5. **Go live.** Set the live parameters, add the Continuous trigger, and add
   a failure email under Job notifications.

### Common tasks

| Task | Steps |
|---|---|
| Move alerts to a Teams channel | Create the channel workflow, put its URL in secret `teams_workflow_url`, clear the notebook outputs, cancel the current run |
| Change the interval | Edit the task parameters, **Save task**, cancel the current run |
| Stop alerts | Schedules & Triggers > Continuous > **Pause**. Resume within 15 min to miss nothing |
| Test after a merge | **Run now**, not *Repair run*: a repair re-uses the Git commit of the original run |

### Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `password authentication failed` | A stray space in a secret. Values are stripped now; check with `len(dbutils.secrets.get("orion-alerts", key))` |
| `Alert sent` in the log but no card | The Teams flow failed. Open its run history in Power Automate. "Chat with yourself" fails: use "Chat with Flow bot" |
| Log shows the old interval | The run started before the change. Cancel it |
| `Received command c on object id p0` every second | Databricks' own Python wrapper; ignore it |
| Git `UNAUTHENTICATED` on run start | The job cannot read the repo. Add a Git credential (PAT) under Linked accounts |
| No log line per poll | Normal: the poller logs only when it sends a card or something fails |

## ✅ Behaviour

| Case | Result |
|---|---|
| Normal study, or no Pneumothorax/Effusion | Nothing sent |
| Same study seen again (next poll, Orion re-run within 3 days) | Not sent again |
| Teams post fails | Logged, tried again next poll |
| Database unreachable | Logged; after 10 failures in a row the run fails and restarts |
| Webhook 5xx / 429 / network error | 2 retries inside one post |

## 🧪 Testing

```powershell
.venv\Scripts\python -m pytest -q
.venv\Scripts\python send_teams_alert.py --payload-file samples/alert_both.json --dry-run
```

For a test card without the database:
`.venv\Scripts\python send_teams_alert.py --payload-file samples/alert_both.json --webhook-url "<URL>"`.

On Databricks, run the job once with
`["--once","--dry-run","--lookback-minutes","1440","--secret-scope","orion-alerts"]`
to see the alerts of the last 24 hours without posting.

The tests check that:

- the poller query covers the lookback window and both classes
- both classes in a study give **one** alert, Pneumothorax first, highest score per class
- a study is alerted once; a failed post is retried in the next poll
- the sent-studies file is saved, read back and pruned
- the poll loop stops at `--max-minutes` and fails after repeated DB errors
- `--once` fails when its poll fails; secrets are stripped
- the manual alert job rejects a bad `payload_json`, posts the card, and
  fails without a webhook URL
- the card has the shape a Teams Workflow webhook expects
- (earlier relay design) Orion v5 result parsing and DICOM modality reading

## 🧑‍💻 Development

CI (`.github/workflows/ci.yml`) runs on every pull request and push to `main`:

| Check | Command | What it catches |
|---|---|---|
| ruff | `ruff check .` | Bugs and style problems: unused imports, undefined names, import order |
| black | `black --check .` | Code not formatted the standard way |
| pytest | `python -m pytest -q` | Changes that break the alert logic |

```powershell
python -m venv .venv
.venv\Scripts\pip install -r requirements-dev.txt
.venv\Scripts\ruff check --fix .
.venv\Scripts\black .
.venv\Scripts\python -m pytest -q
```

Settings are in `pyproject.toml` (line length 100). Protect `main` so changes
go through a pull request with passing CI.

> [!CAUTION]
> Never commit credentials, webhook URLs, `config_orion_cxr_v5.json` or
> patient data. Samples and images use fake study IDs.
