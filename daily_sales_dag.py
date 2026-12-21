"""Airflow DAG: runs the daily sales ETL at 5 AM so data is ready before the 7 AM SLA."""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "data-eng",
    "retries": 2,                         # auto-retry before paging L1
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": ["l1-support@example.com"],
}

with DAG(
    dag_id="daily_sales_etl",
    start_date=datetime(2026, 12, 1),
    schedule="0 5 * * *",                 # every day 5:00 AM
    catchup=False,
    default_args=default_args,
    sla_miss_callback=None,               # plug in Teams/Slack alert here
    tags=["retail", "etl"],
) as dag:

    run_etl = BashOperator(
        task_id="run_etl",
        bash_command="cd /opt/airflow/retail_etl && python etl_daily_sales.py --start {{ macros.ds_add(ds, -1) }} --end {{ macros.ds_add(ds, -1) }}",
        sla=timedelta(hours=2),           # must finish by 7 AM
    )
