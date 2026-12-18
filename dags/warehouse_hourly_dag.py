from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
import logging
import os
import psycopg2
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)

def check_trade_id_gaps(symbol:str="BTCUSDT", **context) -> dict[str, str|int]:
    conn_params = {
        "host": os.getenv("DB_HOST", "postgres"),
        "port": os.getenv("POSTGRES_PORT"),
        "dbname": os.getenv("POSTGRES_DB"),
        "user": os.getenv("DBT_USER"),
        "password": os.getenv("DBT_PASSWORD")
    }
    try:
        with psycopg2.connect(**conn_params) as conn:
            with conn.cursor() as cur:
                sql = """
                SELECT 
                    COUNT(*) AS gap_count,
                    COALESCE(SUM(missing_count), 0) AS total_missing_trades
                FROM ops.fn_find_trade_gaps(%s)
                """
                cur.execute(sql, (symbol,))
                row = cur.fetchone()
    finally:
        conn.close()
    if row == None or int(row[0]) == 0:
        logger.info("No missing count detected.")
        gap_count = 0
        total_missing_trades = 0
    else:
        gap_count = int(row[0])
        total_missing_trades = int(row[1])
        logger.warning("%d missing trades detected across %d different time periods", total_missing_trades, gap_count)
    return {"symbol": symbol, "gap_count": gap_count, "total_missing_trades": total_missing_trades}

def notify_status(**context):
    summary = context["ti"].xcom_pull(task_ids="check_trade_gaps") or {}
    logger.info(
        "Warehouse hourly report for window [%s -> %s]. Total gaps count: %d. Total missing trades: %d",
        context["data_interval_start"],
        context["data_interval_end"],
        summary.get("gap_count", 0),
        summary.get("total_missing_trades", 0)
    )

default_args = {
    "owner": "kien_the_great",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes = 2),
}

with DAG(
    dag_id = "warehouse_hourly",
    default_args = default_args,
    start_date = datetime(2026, 12, 18, tzinfo=timezone.utc),
    schedule = "@hourly",
    catchup = False,
    max_active_runs = 1,
    tags = ["dbt", "warehouse"]
) as dag:
    check_source_freshness = BashOperator(
        task_id="check_source_freshness",
        bash_command="cd /opt/airflow/dbt_warehouse && dbt source freshness --profiles-dir ."
    )
    run_dbt_build = BashOperator(
        task_id="run_dbt_build",
        bash_command="cd /opt/airflow/dbt_warehouse && dbt build --profiles-dir ."
    )
    check_trade_gaps = PythonOperator(
        op_kwargs={"symbol": "BTCUSDT"},
        task_id="check_trade_gaps",
        python_callable=check_trade_id_gaps
    )
    notify = PythonOperator(
        task_id="notify",
        python_callable=notify_status
    )

    check_source_freshness >> run_dbt_build >> check_trade_gaps >> notify