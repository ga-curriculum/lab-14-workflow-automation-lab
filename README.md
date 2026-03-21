# Lab 14: Workflow Automation Lab
**Course:** AI Systems Engineering & Reliability  
**Unit:** 4 — Security and Performance  
**Week:** 7, Class 14  
**Lab Time:** 60 minutes  

---

## Scenario Continuation: NovaMart AI Recommendation Engine

The NovaMart feature pipeline (the one that caused INC-002 in Lab 6) was running
manually — triggered ad hoc, with the GPU instance left running 24/7. This generated
two problems the lab quantifies:

1. **Idle billing:** The GPU charged $3.20/hour whether it was working or not.
2. **Silent failures:** When the pipeline failed, no one knew for 13+ hours (INC-002).

The postmortem action item was: *"Implement Airflow scheduling + failure alerting."*
This lab is the implementation.

---

## Lab Objectives

By the end of this lab you will be able to:
- Write an Apache Airflow DAG with scheduling, retries, and branching
- Use `trigger_rule="all_done"` to ensure cleanup tasks run on failure
- Quantify the cost impact of manual vs. automated pipeline execution
- Identify which workload types benefit from event-driven vs. always-on scheduling

---

## Lab Format

**Component A — Airflow DAG (Tasks 1–3, ~30 min)**  
Complete the TODOs in `starter/dags/novamart_feature_pipeline.py`.

**Component B — Cost Analysis (notebook, ~30 min)**  
`lab14_workflow_automation_problems.ipynb` analyses 30 days of DAG run history
comparing manual execution (Days 1–14) to Airflow automation (Days 15–30).

---

## File Structure

```
lab14/
├── README.md
├── requirements.txt
├── lab14_workflow_automation_problems.ipynb
├── lab14_workflow_automation_solutions.ipynb     ← instructor only
├── starter/
│   └── dags/
│       └── novamart_feature_pipeline.py          ← Tasks 1–3
├── solutions/
│   └── dags/
│       └── novamart_feature_pipeline_solution.py
└── data/
    ├── dag_run_history.csv                        ← 30 days (14 manual + 16 automated)
    └── cost_comparison.csv                        ← 4 NovaMart workload cost profiles
```

---

## Environment Setup (Airflow)

**Note:** Airflow setup takes 7–10 minutes. Start this before working on the DAG tasks.

```bash
pip install apache-airflow==2.9.0

export AIRFLOW_HOME=~/airflow
airflow db migrate

airflow users create \
  --username admin --password admin \
  --firstname NovaMart --lastname SRE \
  --role Admin --email sre@novamart.io

# Terminal 1: start the web UI
airflow webserver --port 8080

# Terminal 2: start the scheduler
airflow scheduler

# Terminal 3: copy your DAG to Airflow's DAGs folder
cp starter/dags/novamart_feature_pipeline.py ~/airflow/dags/
```

Open http://localhost:8080 (admin / admin) and find the `novamart_feature_pipeline` DAG.

> **Notebook-only option:** If Airflow setup is not feasible, the notebook component
> works fully without a running Airflow instance. Use pre-collected run history data.

---

## Component A: The DAG

### Key Concepts Before You Start

**DAG vs. Cron Job:**  
A cron job runs blindly. An Airflow DAG tracks every run, surfaces failures in the UI,
retries failed tasks automatically, and alerts on persistent failures. Airflow also
ensures cleanup tasks (like GPU termination) run even when the main task fails.

**`trigger_rule` — The Critical Cost-Saving Pattern:**  
By default, a downstream task only runs if all upstream tasks succeeded
(`trigger_rule="all_success"`). For cleanup tasks like GPU termination, this is dangerous:
if training fails, the termination task is skipped, and the GPU bills indefinitely.

Setting `trigger_rule="all_done"` means: *run this task regardless of whether upstream
tasks succeeded or failed.* This is the lesson's primary cost-saving mechanism.

**Airflow 2.x vs. Lesson Example:**  
The lesson's DAG example uses `schedule_interval='@daily'` which is **deprecated** in
Airflow 2.4+ and will error in Airflow 3.x. Use `schedule='@daily'` (or a cron
expression like `schedule='0 2 * * *'` for 02:00 UTC).

### Task 1 — Configure the DAG

**Task 1a — `default_args`:**
```python
default_args = {
    "owner": "novamart-sre",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "email_on_failure": False,
}
```

**Task 1b — DAG definition:**
```python
with DAG(
    dag_id="novamart_feature_pipeline",
    default_args=default_args,
    schedule="0 2 * * *",          # daily at 02:00 UTC — NOT schedule_interval
    start_date=datetime(2025, 1, 1),
    catchup=False,
    description="NovaMart nightly feature refresh — cost-optimised ephemeral GPU",
) as dag:
```

### Task 2 — Add Resilience

**Task 2a** — `validate_data` is already a `BranchPythonOperator` — no change needed.

**Task 2b — `trigger_rule` on `terminate_gpu`:**
```python
terminate_gpu = BashOperator(
    task_id="terminate_gpu_instance",
    bash_command='echo "Terminating GPU instance. Billing stopped."',
    trigger_rule="all_done",   # ← add this line
)
```

**Task 2c — Join node:**
```python
join = EmptyOperator(
    task_id="pipeline_complete",
    trigger_rule="none_failed_min_one_success",
)
```

### Task 3 — Wire the Dependencies

```python
provision_gpu >> validate_data
validate_data >> [refresh_features, alert_bad_data]
refresh_features >> update_registry
[update_registry, alert_bad_data] >> join
join >> terminate_gpu
```

The `>>` operator sets dependencies: `A >> B` means "B runs after A completes."
The list syntax `[A, B] >> C` means "C runs after both A and B complete."

---

## Debugging Your DAG

If the DAG doesn't appear in the Airflow UI:
```bash
# Check for Python syntax errors:
python starter/dags/novamart_feature_pipeline.py

# Check Airflow is reading the right folder:
airflow config get-value core dags_folder

# Refresh the DAG list manually:
airflow dags reserialize
```

---

## Component B: Cost Analysis

The notebook uses 30 days of pre-collected DAG run history:
- **Days 1–14 (manual):** GPU left running 24 hours/day; job ran at variable times;
  failures detected after 1–13 hours
- **Days 15–30 (automated):** GPU spun up at 02:00 UTC for ~39 minutes then terminated;
  retry logic catches failures within 30 minutes

Key questions:
1. How much idle GPU billing occurred in the manual era?
2. By how much did automation reduce the failure detection lag?
3. Which NovaMart workload type saves the most from event-driven scheduling?
4. What does `trigger_rule="all_done"` prevent, and how much would its absence cost?
