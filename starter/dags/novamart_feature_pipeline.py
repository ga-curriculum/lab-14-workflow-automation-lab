"""
dags/novamart_feature_pipeline.py
Lab 14: Workflow Automation Lab

NovaMart Nightly Feature Refresh Pipeline
==========================================

This DAG automates the feature pipeline that caused INC-002 in Lab 6.
The pipeline failed silently for 39 hours because:
  1. No Airflow scheduling — it ran manually and inconsistently
  2. No retry logic — a single failure was undetected for hours
  3. The GPU instance was left running 24/7 (idle billing)

This DAG implements all three fixes. Students complete the TODO sections.

DAG Structure:
  provision_gpu --> validate_data --> refresh_features --> update_model_registry
                                  |
                                  +--> alert_on_bad_data (if validation fails)
                        ↓ (all paths)
                  terminate_gpu   ← runs even if upstream tasks fail

Prerequisites (local):
  pip install apache-airflow==2.9.0
  export AIRFLOW_HOME=~/airflow
  airflow db migrate
  airflow users create --username admin --password admin --firstname Lab --lastname 14 --role Admin --email lab@novamart.io
  airflow webserver --port 8080 &
  airflow scheduler &
  # Place this file in ~/airflow/dags/

  Open http://localhost:8080 and enable the 'novamart_feature_pipeline' DAG.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

# ── Default Arguments ────────────────────────────────────────────────────────
# These apply to all tasks unless overridden at the task level.

# TODO (Task 1a): Set the default_args so that:
#   - The owner is "novamart-sre"
#   - Failed tasks are retried 2 times
#   - The retry delay is 10 minutes
#   - Email notifications are disabled (email_on_failure=False)
default_args = {
    "owner": "novamart-sre",
    # TODO: add retries, retry_delay, email_on_failure
}

# ── DAG Definition ───────────────────────────────────────────────────────────

# TODO (Task 1b): Define the DAG with:
#   - dag_id: "novamart_feature_pipeline"
#   - A daily schedule at 02:00 UTC
#     Hint: use schedule="0 2 * * *" (cron syntax) — NOT schedule_interval
#           which is deprecated in Airflow 2.x
#   - start_date: datetime(2025, 1, 1)
#   - catchup=False (don't run missed historical runs)
#   - A descriptive description
with DAG(
    dag_id="novamart_feature_pipeline",
    default_args=default_args,
    # TODO: add schedule, start_date, catchup, description
) as dag:

    # ── Task 1: Provision GPU ─────────────────────────────────────────────────
    # In production this would call the AWS EC2 API.
    # For the lab, BashOperator simulates the call.
    provision_gpu = BashOperator(
        task_id="provision_gpu_instance",
        bash_command=(
            'echo "Provisioning GPU instance (p3.2xlarge)..." && sleep 2 && '
            'echo "Instance i-0abc123def456 is running."'
        ),
    )

    # ── Task 2: Validate Data Quality ────────────────────────────────────────
    def check_data_quality(**context):
        """
        Validate the incoming feature data before processing.
        Returns the name of the next task to run (branching).

        Returns "refresh_features" if data passes.
        Returns "alert_bad_data" if data fails quality checks.
        """
        import random
        random.seed(int(context["ds_nodash"]))  # reproducible per run date

        # Simulate data quality check: 90% pass rate
        row_count = random.randint(4_500_000, 5_500_000)
        null_pct = round(random.uniform(0.1, 8.0), 2)

        print(f"Data quality check: {row_count:,} rows, {null_pct}% nulls")

        if null_pct > 5.0 or row_count < 4_800_000:
            print(f"FAIL: Data quality threshold breached.")
            return "alert_bad_data"
        print("PASS: Data quality OK.")
        return "refresh_features"

    # TODO (Task 2a): Wire this function into a BranchPythonOperator.
    # task_id should be "validate_data_quality"
    validate_data = BranchPythonOperator(
        task_id="validate_data_quality",
        python_callable=check_data_quality,
        provide_context=True,
    )

    # ── Task 3: Alert on Bad Data ─────────────────────────────────────────────
    alert_bad_data = BashOperator(
        task_id="alert_bad_data",
        bash_command='echo "ALERT: Data quality check failed. Paging on-call team."',
    )

    # ── Task 4: Refresh Features ──────────────────────────────────────────────
    def run_feature_refresh(**context):
        """Run the NovaMart feature refresh pipeline."""
        import time
        print(f"Starting feature refresh for {context['ds']} ...")
        time.sleep(3)   # simulates pipeline execution
        print("Feature refresh complete. 5,103,442 user features updated.")
        print("Pushing feature freshness timestamp to model registry.")
        return {"rows_processed": 5_103_442, "duration_s": 3}

    refresh_features = PythonOperator(
        task_id="refresh_features",
        python_callable=run_feature_refresh,
        provide_context=True,
    )

    # ── Task 5: Update Model Registry ─────────────────────────────────────────
    update_registry = BashOperator(
        task_id="update_model_registry",
        bash_command='echo "Model registry updated. Feature freshness timestamp: $(date -u)."',
    )

    # ── Task 6: Terminate GPU ────────────────────────────────────────────────
    # TODO (Task 2b): Set trigger_rule="all_done" on this task.
    # This ensures the GPU is terminated even if upstream tasks fail —
    # preventing infinite billing. This is the lesson's key cost-saving pattern.
    terminate_gpu = BashOperator(
        task_id="terminate_gpu_instance",
        bash_command='echo "Terminating GPU instance i-0abc123def456. Billing stopped."',
        # TODO: add trigger_rule="all_done"
    )

    # ── Task 7: Join node (converge branch paths before terminate_gpu) ────────
    # TODO (Task 2c): Add a join EmptyOperator between the branching paths
    # and terminate_gpu. Both "refresh_features -> update_registry" and
    # "alert_bad_data" must converge here before the GPU is terminated.
    # Use trigger_rule="none_failed_min_one_success" on this join task.
    join = EmptyOperator(
        task_id="pipeline_complete",
        # TODO: add trigger_rule
    )

    # ── Task Dependencies ─────────────────────────────────────────────────────
    # TODO (Task 3): Wire the tasks together in the correct order.
    # Dependency graph:
    #
    #   provision_gpu
    #       |
    #   validate_data (branch)
    #       |                |
    #   refresh_features  alert_bad_data
    #       |
    #   update_registry
    #       |                |
    #       +---- join ------+
    #                |
    #           terminate_gpu
    #
    # YOUR CODE HERE
    pass
