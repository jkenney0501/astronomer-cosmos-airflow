FROM quay.io/astronomer/astro-runtime:12.7.1

COPY --chown=astro:0 dbt /usr/local/airflow/dbt

RUN python -m venv /usr/local/airflow/dbt_venv && \
    /usr/local/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-snowflake==1.11.2 && \
    /usr/local/airflow/dbt_venv/bin/dbt deps --project-dir /usr/local/airflow/dbt/mlb_stats_v2