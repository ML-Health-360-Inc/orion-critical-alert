# orion-critical-alert

Sends a Teams alert as soon as the Orion CXR job finds a critical class:
**Pneumothorax** or **Pleural Effusion** (Orion class `Effusion`).

The Orion code is not changed. The alert is its own Databricks job
(`orion-critical-alert`, CPU). It reads the `pipeline_results.json` that
Orion already wrote, then posts to a Teams Workflow webhook. It makes no
database calls and does not run the model again.

```
Orion job:   [orion GPU task] ──► [trigger_critical_alert: Run Job task]
                                              │  study_uid
                                              ▼
Alert job:   [send_teams_alert: CPU / serverless]  ──►  Teams
```

The only change to the Orion job is one "Run Job" task
(`orion_trigger_task.json`). It needs no cluster and no code. It waits for
the alert job to finish, so the Orion run shows a little longer, but Orion's
report has already been posted by then.

## Card

One card per study. If both classes are found, they go in the same card.

| Field | Source in `pipeline_results.json` |
|---|---|
| Study ID | `original_study_instance_uid` (falls back to `--study-id`) |
| Critical Class | `active_classes` / `findings[].pathology` / `nonlocalized_pathologies` |
| Modality | `primary_modality` |
| Model Confidence | max `findings[].confidence` (detector) for that class |

The confidence is the **detector box confidence**, not the classifier
(MLC) probability. Orion does not save the MLC probability. If the
classifier flagged the class but the detector did not localize it, the
card shows `Not localized`.

## How it finds the file

`<data_dir>/cxr_study_jobs/<study id, same sanitising as Orion>/results/pipeline_results.json`

This needs `pipeline.save_study_outputs = true` in the Orion config (the
default). If it is false, Orion deletes its workspace and the file is gone.

## Setup

1. **Teams Workflow.** In Teams, open Workflows and use the template
   *"Send webhook alerts to a chat"* (personal test) or *"Post to a channel
   when a webhook request is received"* (real channel). Copy the URL.
2. **Secret.** Save the URL in a Databricks secret:
   `databricks secrets create-scope orion-alerts` and
   `databricks secrets put-secret orion-alerts teams_workflow_url`.
   To move from personal chat to the channel, change only this secret.
3. **Git credential.** The alert job pulls this repo from GitHub on every
   run (`git_source`, branch `main`). The job's run-as identity needs a
   GitHub credential in Databricks (User settings > Linked accounts, or the
   Databricks GitHub App with access to this repo). For a service principal,
   add the credential for that principal.
4. **Alert job.** Create the job from `alert_job.json` and note its job ID.
5. **Trigger.** Add the task from `orion_trigger_task.json` to the Orion job,
   with that job ID.

## Compute

Use serverless compute. A new job cluster takes 4–6 minutes to start, and
that delays the alert.

**Check this first:** serverless cannot read `/dbfs/mnt/...` mounts. If
Orion's `data_dir` is a DBFS mount, either use a small single-node CPU job
cluster (slower start), or move `data_dir` to a Unity Catalog Volume or
`/Workspace/Users/...`.

## Testing (prod untouched)

```bash
# 1. Local: unit tests + card preview
python -m pytest -q
python send_teams_alert.py --results-path samples/both_critical.json --dry-run

# 2. Local: real post to your personal chat
python send_teams_alert.py --results-path samples/both_critical.json --webhook-url "<personal chat workflow URL>"
```

3. **Databricks.** Create the alert job from `alert_job.json` and use
   "Run now with different parameters", giving `study_uid` = a study Orion
   has already processed. It only reads that study's output and posts to the
   webhook. It does not run Orion and does not call rai-api. Try one study
   with pneumothorax, one with effusion, one with both and one normal.
4. **Prod.** Add the trigger task to the Orion job. Keep the personal-chat
   secret for a day, then switch the secret to the channel URL.

## Behaviour

| Case | Result |
|---|---|
| No critical class | Logs and exits 0, nothing sent |
| `pipeline_results.json` missing | Exit 1 (task shows failed) |
| Orion task failed | Alert job is not started (`run_if: ALL_SUCCESS`) |
| Webhook 5xx / 429 / network error | 2 retries, then the task fails |
| Webhook other 4xx | Fails at once (wrong URL or payload) |

The alert job runs after Orion has already posted its report, so an alert
failure never affects the report. A failed alert shows as a failed run of
`orion-critical-alert`; the Orion run also shows the trigger task as failed.

## Development

CI (`.github/workflows/ci.yml`) runs on every pull request and on every
push to `main`, and must pass before a change is merged:

| Check | Command | What it catches |
|---|---|---|
| ruff | `ruff check .` | Bugs and style problems: unused imports, undefined names, import order, outdated syntax |
| black | `black --check .` | Code not formatted the standard way |
| pytest | `python -m pytest -q` | Changes that break the alert logic (see below) |

Settings for all three are in `pyproject.toml` (line length 100).

```powershell
python -m venv .venv
.venv\Scripts\pip install -r requirements-dev.txt
.venv\Scripts\ruff check --fix .
.venv\Scripts\black .
.venv\Scripts\python -m pytest -q
```

The tests in `tests/test_send_teams_alert.py` use the files in `samples/`
and check that:

- a study with both classes gives **one** card, with the highest
  confidence for each class
- a study with one class gives a card with exactly the four fields
- a class that was not localized shows `Not localized`
- a normal study sends nothing
- Study ID falls back to the job's `study_uid` when the result has none
- the results path matches Orion's `cxr_study_jobs/<study>/results/` layout
- the card has the shape a Teams Workflow webhook expects
- `--dry-run` works, and a missing results file makes the job fail

The tests never call Teams or Databricks.

Because the Databricks job pulls `main` on every run, a merge to `main`
is a production deploy. Protect `main` so changes go through a pull
request with passing CI.
