from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "munich-mobility",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="munich_bootstrap_static",
    description="One-time ingestion and processing of static sources (Zenodo, holidays, districts, Postgres refs)",
    default_args=default_args,
    start_date=datetime(2023, 6, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["munich", "bootstrap", "static"],
) as dag:

    fetch_zenodo = BashOperator(
        task_id="fetch_zenodo",
        bash_command="python -m src.ingestion.fetch_zenodo",
    )

    fetch_holidays = BashOperator(
        task_id="fetch_holidays",
        bash_command="python -m src.ingestion.fetch_holidays",
    )

    fetch_districts = BashOperator(
        task_id="fetch_districts",
        bash_command="python -m src.ingestion.fetch_districts",
    )

    spark_process_static = BashOperator(
        task_id="spark_process_static",
        bash_command="python -m src.spark.process_static",
    )

    load_static_to_clickhouse = BashOperator(
        task_id="load_static_to_clickhouse",
        bash_command="python -m src.loading.load_to_clickhouse --mode static",
    )

    [fetch_zenodo, fetch_holidays, fetch_districts] >> spark_process_static >> load_static_to_clickhouse
