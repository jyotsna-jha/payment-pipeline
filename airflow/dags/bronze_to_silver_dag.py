from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

# ─── DEFAULT ARGS ────────────────────────────────────────────────
# These apply to every task in this DAG
default_args = {
    "owner":            "payments-team",
    "depends_on_past":  False,          # don't wait for previous run
    "start_date":       datetime(2026, 3, 31),
    "email_on_failure": False,          # set True + add email to get alerts
    "email_on_retry":   False,
    "retries":          3,              # retry 3 times on failure
    "retry_delay":      timedelta(minutes=5),  # wait 5 min between retries
}

# ─── DAG DEFINITION ──────────────────────────────────────────────
dag = DAG(
    dag_id="bronze_to_silver_hourly",
    description="Runs Bronze to Silver Spark batch job every hour",
    default_args=default_args,
    schedule_interval="0 * * * *",   # every hour at minute 0
    catchup=False,                    # don't backfill missed runs
    max_active_runs=1,                # only one run at a time
    tags=["payments", "bronze", "silver", "hourly"],
)

# ─── TASK 1: CHECK BRONZE HAS DATA ───────────────────────────────
check_bronze = BashOperator(
    task_id="check_bronze_exists",
    bash_command="""
        if [ -d "/opt/spark-data/bronze" ] && [ "$(ls -A /opt/spark-data/bronze)" ]; then
            echo "Bronze layer has data - proceeding"
        else
            echo "Bronze layer is empty or missing"
            exit 1
        fi
    """,
    dag=dag,
)

# ─── TASK 2: RUN BRONZE TO SILVER ────────────────────────────────
run_bronze_to_silver = BashOperator(
    task_id="run_bronze_to_silver",
    bash_command="""
        cd /opt/payments-platform &&
        python spark/batch/bronze_to_silver.py &&
        echo "Bronze to Silver completed successfully"
    """,
    dag=dag,
)

# ─── TASK 3: VERIFY SILVER ───────────────────────────────────────
verify_silver = BashOperator(
    task_id="verify_silver_output",
    bash_command="""
        if [ -d "/opt/spark-data/silver" ] && [ "$(ls -A /opt/spark-data/silver)" ]; then
            echo "Silver layer verified - has data"
        else
            echo "Silver layer is empty - something went wrong"
            exit 1
        fi
    """,
    dag=dag,
)

# ─── TASK DEPENDENCIES ───────────────────────────────────────────
# check_bronze runs first
# then run_bronze_to_silver
# then verify_silver
check_bronze >> run_bronze_to_silver >> verify_silver