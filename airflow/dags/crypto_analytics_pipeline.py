from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
import psycopg2

default_args = {
    "owner": "darshan",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": False,
}

def check_data_freshness():
    conn = psycopg2.connect(
        host="postgres",
        port=5432,
        dbname="crypto_db",
        user="admin",
        password="admin"
    )
    cursor = conn.cursor()

    cursor.execute("""
        SELECT COUNT(*) FROM ticker_metrics
        WHERE inserted_at >= NOW() - INTERVAL '2 hours'
    """)
    count = cursor.fetchone()[0]
    cursor.close()
    conn.close()

    if count == 0:
        raise ValueError(
            f"Data freshness check failed — "
            f"no rows inserted in the last 2 hours. "
            f"Check if Spark and producer are running."
        )

    print(f"[Quality] Freshness check passed — {count} rows in last 2 hours")

def check_row_counts():
    conn = psycopg2.connect(
        host="postgres",
        port=5432,
        dbname="crypto_db",
        user="admin",
        password="admin"
    )
    cursor = conn.cursor()

    cursor.execute("SELECT COUNT(*) FROM analytics.fct_price_metrics")
    fct_count = cursor.fetchone()[0]

    cursor.execute("SELECT COUNT(*) FROM analytics.daily_market_summary")
    daily_count = cursor.fetchone()[0]

    cursor.close()
    conn.close()

    print(f"[Quality] fct_price_metrics: {fct_count} rows")
    print(f"[Quality] daily_market_summary: {daily_count} rows")

    if fct_count == 0:
        raise ValueError("fct_price_metrics is empty — dbt run may have failed")

with DAG(
    dag_id="crypto_analytics_pipeline",
    default_args=default_args,
    description="Every 5 min dbt run and data quality checks",
    schedule_interval="*/5 * * * *",
    start_date=datetime(2026, 4, 19),
    catchup=False,
    tags=["crypto", "dbt", "quality"],
) as dag:

    check_freshness = PythonOperator(
        task_id="check_data_freshness",
        python_callable=check_data_freshness,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/dbt/crypto_surveillance && dbt run --profiles-dir /opt/dbt/crypto_surveillance",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/dbt/crypto_surveillance && dbt test --profiles-dir /opt/dbt/crypto_surveillance",
    )

    check_counts = PythonOperator(
        task_id="check_row_counts",
        python_callable=check_row_counts,
    )

    # Task dependency chain
    check_freshness >> dbt_run >> dbt_test >> check_counts
