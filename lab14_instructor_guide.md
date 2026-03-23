# Instructor Guide: Lab 14 — Workflow Automation Lab
**Course:** AI Systems Engineering & Reliability  
**Week:** 7, Class 14 | **Lab Time:** 60 minutes  

> **Internal document — do not distribute to students.**

---

## Lab Purpose

Lab 14 is the practical implementation of the INC-002 postmortem action item from
Lab 6 — the one that said "implement Airflow scheduling and failure alerting." Students
who have been through the full course arc will find this satisfying: a postmortem
action item written eight weeks ago is now being built.

The lab has two pedagogical goals:
1. **DAG authoring:** Students write real Airflow code including branching, retries,
   and the `trigger_rule="all_done"` cost-saving pattern
2. **FinOps quantification:** Students compute exactly how much idle GPU billing the
   automation eliminates — connecting the code change to a dollar figure

---

## Pre-Lab Checklist

- [ ] Airflow installed and running (webserver + scheduler, 10 min before session)
- [ ] `cp solutions/dags/novamart_feature_pipeline_solution.py ~/airflow/dags/` to have
  a working reference DAG visible in the UI
- [ ] Solutions notebook validated — confirm clean execution
- [ ] Data sanity check: `python3 -c "import pandas as pd; df=pd.read_csv('data/dag_run_history.csv'); print(df.groupby('era')[['total_cost_usd','features_fresh']].mean())"`

---

## Suggested Lab Pacing (60 minutes)

| Time | Activity | Notes |
|------|----------|-------|
| 0:00–0:05 | Airflow UI walkthrough | Show the DAG graph view, run history, and log viewer. This 5-minute orientation prevents 15 minutes of UI confusion later. |
| 0:05–0:20 | Tasks 1–2: Configure and add resilience | Task 1b (schedule cron syntax) and Task 2b (trigger_rule) are the two highest-value moments. Walk through trigger_rule explicitly. |
| 0:20–0:30 | Task 3: Wire dependencies | The `>>` operator and list syntax (`[A, B] >> C`) are new for most students. Draw the DAG on the board first. |
| 0:30–0:32 | Trigger a DAG run | Manual trigger in the UI, watch tasks turn green. If time permits, simulate a failure. |
| 0:32–0:50 | Notebook Parts 1–2 | Problem 1.2 (idle billing chart) and Problem 2.1 (cost comparison) are the visual anchors. |
| 0:50–0:58 | Notebook Part 3 | Problem 3.2 (trigger_rule cost impact) closes the code ↔ cost loop. |
| 0:58–0:60 | Debrief | |

---

## Teaching Notes

### Task 2b — `trigger_rule="all_done"`

This is the most important single line of code in the lab. Demonstrate the failure mode
explicitly:

1. Temporarily remove `trigger_rule="all_done"` from the solution DAG
2. Manually mark the `refresh_features` task as failed in the UI
3. Show that `terminate_gpu` is now SKIPPED (grey, not running)
4. Re-add `trigger_rule="all_done"` and show the task now runs

Then ask: "In the manual era data, how many hours did the GPU bill after a failed run
before someone noticed?" The detection lag column gives the answer — often 3–8 hours
at $3.20/hr = $10–25 per failure event. `trigger_rule="all_done"` eliminates this
entirely with one keyword.

### Task 3 — Dependency Wiring

The branching pattern is the trickiest part:
```python
validate_data >> [refresh_features, alert_bad_data]   # branch out
[update_registry, alert_bad_data] >> join              # converge
join >> terminate_gpu                                   # cleanup always runs
```

Students frequently write `refresh_features >> terminate_gpu` directly, which causes
the GPU to terminate before `update_registry` runs. Drawing the DAG graph first (as
shown in the lesson's Mermaid diagram) and then translating to code is the recommended
approach.

### Problem 1.1 — Idle Billing Numbers

Expected approximate values:
- Manual era (14 days): total cost ~$1,076, ~73% idle billing
- Automated era (16 days): total cost ~$34, 0% idle billing
- Idle waste in manual era: ~$785

The numbers are large compared to the CPU costs in earlier labs ($0.08/hr) because
GPU instances cost 40× more. This is the core motivation for event-driven scheduling
in AI infrastructure — the inefficiency penalty is enormous at GPU rates.

### Problem 3.2 — `trigger_rule` Cost Impact

Expected: manual failed runs (2–4 over 14 days) × mean detection lag (~300 min) × GPU
rate = $10–30 in wasted billing from this single missing safeguard. The answer to "how
many lines of code" is 1 — `trigger_rule="all_done"`. This is a memorable ratio:
one keyword, tens of dollars saved per month.

---

## Debrief Questions (5 minutes)

1. *"The lesson's DAG example uses `schedule_interval='@daily'`. Your DAG uses
   `schedule='0 2 * * *'`. Which is correct in Airflow 2.x, and why does the
   lesson example produce a deprecation warning?"*  
   Looking for: `schedule` is the Airflow 2.4+ parameter; `schedule_interval` is
   deprecated. Cron syntax (`0 2 * * *`) gives more control than `@daily` (which runs
   at midnight) — the NovaMart pipeline runs at 02:00 UTC to avoid peak traffic hours.

2. *"The `terminate_gpu` task has `trigger_rule='all_done'`. What happens if you
   accidentally set it to `trigger_rule='all_success'` instead?"*  
   Looking for: on any upstream failure, `terminate_gpu` is skipped (grey in the UI).
   The GPU instance continues billing at $3.20/hr until someone manually terminates it.
   This is the "preventing infinite billing" pattern from the lesson.

3. *"The manual era wasted ~73% of GPU spend on idle billing. The real-time
   Recommendation API (Lab 8–11) has zero idle time. Why?"*  
   Looking for: the API is a persistent service handling real-time requests — it must
   always be ready to respond within milliseconds. The feature pipeline is a batch job
   — it runs once a night. Event-driven scheduling is only beneficial for workloads
   with known, bounded execution windows. Real-time services cannot be "spun down"
   without introducing cold-start latency.

---

## Common Issues

| Issue | Likely Cause | Fix |
|-------|-------------|-----|
| DAG not in UI | Python syntax error or wrong DAGs folder | `python dags/novamart_feature_pipeline.py` to check syntax; `airflow config get-value core dags_folder` to verify path |
| Task stuck in "Queued" | Scheduler not running | Open second terminal: `airflow scheduler` |
| Port 8080 in use | Another application | `airflow webserver --port 8081` and open http://localhost:8081 |
| `schedule_interval` deprecation warning | Using lesson's deprecated syntax | Change to `schedule="0 2 * * *"` |
| `terminate_gpu` skipped after failure | `trigger_rule` not set | Add `trigger_rule="all_done"` to the BashOperator |
| Branch doesn't converge at `join` | Missing `trigger_rule` on join EmptyOperator | Add `trigger_rule="none_failed_min_one_success"` |

---

## Grading Notes

Minimum for a passing grade:
- [ ] `default_args` includes `retries: 2` and `retry_delay: timedelta(minutes=10)`
- [ ] DAG uses `schedule=` (not deprecated `schedule_interval=`)
- [ ] `terminate_gpu` has `trigger_rule="all_done"`
- [ ] `join` EmptyOperator present with correct `trigger_rule`
- [ ] Dependency chain correctly wired (provision → validate → [refresh | alert] → join → terminate)
- [ ] Notebook Problem 1.1: manual vs. automated cost correctly computed
- [ ] Notebook Problem 3.2: `trigger_rule` cost impact quantified with dollar amount

Stretch problems are not required. Problem 4.2 (FinOps dashboard) is the most visually
compelling output in the lab and represents the kind of executive-facing view that
students will be asked to produce in real FinOps review meetings.
