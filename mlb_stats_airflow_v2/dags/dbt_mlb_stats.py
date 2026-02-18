from datetime import datetime
from pathlib import Path

from cosmos import DbtDag, ProjectConfig, ProfileConfig, ExecutionConfig, RenderConfig
from cosmos.profiles import SnowflakeUserPasswordProfileMapping

DBT_PROJECT_PATH = Path("/usr/local/airflow/dbt/mlb_stats_v2")

profile_config = ProfileConfig(
    profile_name="mlb_stats_v2",
    target_name="prod",
    profile_mapping=SnowflakeUserPasswordProfileMapping(
        conn_id="snowflake_default",
        profile_args={
            "database": "astro",
            "schema": "astro_dev",
            "warehouse": "compute_wh",
            "role": "accountadmin",
        },
    ),
)

dbt_mlb_stats = DbtDag(
    project_config=ProjectConfig(dbt_project_path=DBT_PROJECT_PATH),
    profile_config=profile_config,
    execution_config=ExecutionConfig(
        dbt_executable_path="/usr/local/airflow/dbt_venv/bin/dbt",
    ),
    render_config=RenderConfig(emit_datasets=False),
    operator_args={"install_deps": False},
    schedule_interval="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    dag_id="dbt_mlb_stats",
    default_args={"retries": 2},
)