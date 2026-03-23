"""
dags/novamart_feature_pipeline.py — SOLUTION
Lab 14: Workflow Automation Lab
Instructor reference — do not distribute to students.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

# Task 1a solution: default_args with retries and no email
default_args = {
    "owner": "novamart-sre",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "email_on_failure": False,
}

# Task 1b solution: DAG with cron schedule (NOT deprecated schedule_interval)
with DAG(
    dag_id="novamart_feature_pipeline",
    default_args=default_args,
    schedule="0 2 * * *",          # daily at 02:00 UTC
    start_date=datetime(2025, 1, 1),
    catchup=False,
    description="NovaMart nightly feature refresh pipeline — cost-optimised with ephemeral GPU",
) as dag:

    provision_gpu = BashOperator(
        task_id="provision_gpu_instance",
        bash_command=(
            'echo "Provisioning GPU instance (p3.2xlarge)..." && sleep 2 && '
            'echo "Instance i-0abc123def456 is running."'
        ),
    )

    def check_data_quality(**context):
        import random
        random.seed(int(context["ds_nodash"]))
        row_count = random.randint(4_500_000, 5_500_000)
        null_pct = round(random.uniform(0.1, 8.0), 2)
        print(f"Data quality check: {row_count:,} rows, {null_pct}% nulls")
        if null_pct > 5.0 or row_count < 4_800_000:
            print("FAIL: Data quality threshold breached.")
            return "alert_bad_data"
        print("PASS: Data quality OK.")
        return "refresh_features"

    # Task 2a solution: BranchPythonOperator
    validate_data = BranchPythonOperator(
        task_id="validate_data_quality",
        python_callable=check_data_quality,
        provide_context=True,
    )

    alert_bad_data = BashOperator(
        task_id="alert_bad_data",
        bash_command='echo "ALERT: Data quality check failed. Paging on-call team."',
    )

    def run_feature_refresh(**context):
        import time
        print(f"Starting feature refresh for {context['ds']} ...")
        time.sleep(3)
        print("Feature refresh complete. 5,103,442 user features updated.")
        return {"rows_processed": 5_103_442, "duration_s": 3}

    refresh_features = PythonOperator(
        task_id="refresh_features",
        python_callable=run_feature_refresh,
        provide_context=True,
    )

    update_registry = BashOperator(
        task_id="update_model_registry",
        bash_command='echo "Model registry updated. Feature freshness: $(date -u)."',
    )

    # Task 2b solution: trigger_rule="all_done" — GPU terminates regardless of outcome
    terminate_gpu = BashOperator(
        task_id="terminate_gpu_instance",
        bash_command='echo "Terminating GPU instance i-0abc123def456. Billing stopped."',
        trigger_rule="all_done",
    )

    # Task 2c solution: join node with none_failed_min_one_success
    join = EmptyOperator(
        task_id="pipeline_complete",
        trigger_rule="none_failed_min_one_success",
    )

    # Task 3 solution: dependency wiring
    provision_gpu >> validate_data
    validate_data >> [refresh_features, alert_bad_data]
    refresh_features >> update_registry
    [update_registry, alert_bad_data] >> join
    join >> terminate_gpu
