from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "munich-mobility",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

DBT_FLAGS = "--project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt"

with DAG(
    dag_id="munich_monthly_mobility_pipeline",
    description="Monthly incremental ELT pipeline: weather + mobility -> Spark -> ClickHouse -> dbt",
    default_args=default_args,
    start_date=datetime(2023, 6, 1),
    end_date=datetime(2025, 5, 31),
    schedule="@monthly",
    catchup=False,
    max_active_runs=1,
    tags=["munich", "monthly", "elt"],
) as dag:

    fetch_weather = BashOperator(
        task_id="fetch_weather",
        bash_command="python -m src.ingestion.fetch_weather --year-month {{ ds[:7] }}",
    )

    spark_process_weather = BashOperator(
        task_id="spark_process_weather",
        bash_command="python -m src.spark.process_weather --year-month {{ ds[:7] }}",
    )

    spark_process_mobility = BashOperator(
        task_id="spark_process_mobility",
        bash_command="python -m src.spark.process_mobility --year-month {{ ds[:7] }}",
    )

    load_month_to_clickhouse = BashOperator(
        task_id="load_month_to_clickhouse",
        bash_command="python -m src.loading.load_to_clickhouse --mode month --year-month {{ ds[:7] }}",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"dbt run {DBT_FLAGS}",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"dbt test {DBT_FLAGS}",
    )

    # spark_process_weather and spark_process_mobility run sequentially
    # so only one PySpark JVM runs at a time within the 16 GB RAM budget
    fetch_weather >> spark_process_weather >> spark_process_mobility >> load_month_to_clickhouse >> dbt_run >> dbt_test
