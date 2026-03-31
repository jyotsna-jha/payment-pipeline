from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator


# ─── REPORT FUNCTIONS — defined BEFORE the DAG ───────────────────

def export_settlement_csv(**context):
    import psycopg2
    import csv
    import os
    from datetime import date

    conn = psycopg2.connect(
        host="payments-postgres",
        port=5432,
        dbname="payments_dw",
        user="payments_user",
        password="payments_pass"
    )
    cur = conn.cursor()
    cur.execute("""
        SELECT settlement_date, merchant_id, currency,
               total_amount, transaction_count, approved_count,
               declined_count, decline_rate_pct, estimated_fees
        FROM mart_daily_settlement
        ORDER BY settlement_date, total_amount DESC
    """)
    rows = cur.fetchall()
    headers = [
        "settlement_date", "merchant_id", "currency",
        "total_amount", "transaction_count", "approved_count",
        "declined_count", "decline_rate_pct", "estimated_fees"
    ]
    os.makedirs("/opt/payments-platform/reports", exist_ok=True)
    filename = f"/opt/payments-platform/reports/settlement_{date.today()}.csv"
    with open(filename, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)
    cur.close()
    conn.close()
    print(f"Settlement report: {filename} ({len(rows)} rows)")


def export_fraud_csv(**context):
    import psycopg2
    import csv
    import os
    from datetime import date

    conn = psycopg2.connect(
        host="payments-postgres",
        port=5432,
        dbname="payments_dw",
        user="payments_user",
        password="payments_pass"
    )
    cur = conn.cursor()
    cur.execute("""
        SELECT fraud_category, rejection_reason, merchant_id,
               currency, flagged_count, total_flagged_amount,
               avg_flagged_amount, first_flagged_at, last_flagged_at
        FROM mart_fraud_summary
        ORDER BY flagged_count DESC
    """)
    rows = cur.fetchall()
    headers = [
        "fraud_category", "rejection_reason", "merchant_id",
        "currency", "flagged_count", "total_flagged_amount",
        "avg_flagged_amount", "first_flagged_at", "last_flagged_at"
    ]
    os.makedirs("/opt/payments-platform/reports", exist_ok=True)
    filename = f"/opt/payments-platform/reports/fraud_alerts_{date.today()}.csv"
    with open(filename, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)
    cur.close()
    conn.close()
    print(f"Fraud report: {filename} ({len(rows)} rows)")


# ─── DEFAULT ARGS ────────────────────────────────────────────────

default_args = {
    "owner":            "payments-team",
    "depends_on_past":  False,
    "start_date":       datetime(2026, 3, 31),
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          3,
    "retry_delay":      timedelta(minutes=10),
}

# ─── DAG DEFINITION ──────────────────────────────────────────────

dag = DAG(
    dag_id="daily_pipeline",
    description="Daily: Silver to Gold, dbt run, export CSV reports",
    default_args=default_args,
    schedule_interval="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["payments", "silver", "gold", "dbt", "reports", "daily"],
)

# ─── TASKS ───────────────────────────────────────────────────────

save_deadletter = BashOperator(
    task_id="save_deadletter_to_disk",
    bash_command="cd /opt/payments-platform && python spark/batch/save_deadletter.py",
    dag=dag,
)

silver_to_gold = BashOperator(
    task_id="silver_to_gold",
    bash_command="cd /opt/payments-platform && python spark/batch/silver_to_gold.py",
    dag=dag,
)

run_dbt = BashOperator(
    task_id="run_dbt_models",
    bash_command="cd /opt/payments-platform/dbt_project && dbt run && dbt test",
    dag=dag,
)

export_settlement = PythonOperator(
    task_id="export_settlement_report",
    python_callable=export_settlement_csv,
    dag=dag,
)

export_fraud = PythonOperator(
    task_id="export_fraud_report",
    python_callable=export_fraud_csv,
    dag=dag,
)

# ─── DEPENDENCIES ────────────────────────────────────────────────

save_deadletter >> silver_to_gold >> run_dbt >> [export_settlement, export_fraud]