"""
DAG: raw_dates_pipeline
Schedule: Daily at midnight UTC
Catchup: Disabled
Flow: staging >> intermediate >> marts
Connection: snowflake_default
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator

SNOWFLAKE_CONN_ID = "snowflake_default"

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
    dag_id="raw_dates_pipeline",
    description="Three-layer pipeline: staging → intermediate → marts from raw_dates",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    template_searchpath="/usr/local/airflow/include/sql",
    tags=["snowflake", "raw_dates", "pipeline"],
) as dag:

    staging = SnowflakeOperator(
        task_id="staging__stg_dates",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="staging/stg_dates.sql",
        params={"execution_date": "{{ ds }}"},
    )

    intermediate = SnowflakeOperator(
        task_id="intermediate__int_dates",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="intermediate/int_dates.sql",
        params={"execution_date": "{{ ds }}"},
    )

    marts = SnowflakeOperator(
        task_id="marts__mart_dates",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="marts/mart_dates.sql",
        params={"execution_date": "{{ ds }}"},
    )

    staging >> intermediate >> marts