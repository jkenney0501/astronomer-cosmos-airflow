# dbt + Cosmos + Astronomer Quick Start

Minimal setup to run dbt on Airflow with Cosmos.

---

## Prerequisites

- Docker Desktop running
- Astro CLI installed
- dbt project ready and tested locally

---

## Step 1: Create Astro Project

```bash
mkdir your_project_airflow
cd your_project_airflow
astro dev init
```

---

## Step 2: Prepare dbt Project

Clean generated folders before copying:

```bash
cd /path/to/your/dbt_project
rm -rf target logs dbt_packages dbt_internal_packages
```

PowerShell:
```powershell
Remove-Item -Recurse -Force target, logs, dbt_packages, dbt_internal_packages
```

---

## Step 3: Add dbt Project to Astro

```bash
# From Astro project root
mkdir dbt
cp -r /path/to/your/dbt_project dbt/
```

Structure:
```
your_project_airflow/
├── dags/
│   └── dbt_dag.py        ← Create (Step 5)
├── dbt/
│   └── your_dbt_project/ ← Your dbt project
├── Dockerfile            ← Update (Step 4)
└── requirements.txt      ← Update (Step 4)
```

---

<<<<<<< HEAD
## Step 4: Update Config Files
=======
## Step 4: Configure Dockerfile

Replace the contents of `Dockerfile`:

```dockerfile
# ============================================================================
# Dockerfile - Astronomer Airflow with dbt
# ============================================================================
# Purpose: Build Airflow image with isolated dbt virtual environment
# 
# Why virtual environment?
#   - Isolates dbt dependencies from Airflow
#   - Avoids version conflicts between packages
#   - Allows different dbt versions per project
#
# Why COPY --chown?
#   - Sets correct file ownership for astro user
#   - Prevents permission errors at runtime
#
# Why no dbt deps here?
#   - Runs at DAG runtime via install_deps=True
#   - Avoids build-time permission issues
# ============================================================================

FROM quay.io/astronomer/astro-runtime:12.7.1

# Copy dbt project with correct ownership
COPY --chown=astro:0 dbt /usr/local/airflow/dbt

# Create virtual environment and install dbt
RUN python -m venv /usr/local/airflow/dbt_venv && \
    /usr/local/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-snowflake==1.11.2

# Alternatively:
RUN python -m venv /usr/local/airflow/dbt_venv && \
    /usr/local/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-snowflake==1.11.2 && \
    /usr/local/airflow/dbt_venv/bin/dbt deps --project-dir /usr/local/airflow/dbt/<your project>   <-- this is the better way to do it vs using the operator but that way isnt terrible by any means, remove operator_args if doing this
```

### Configuration Notes

| Setting | Value | Notes |
|---------|-------|-------|
| Base Image | `astro-runtime:12.7.1` | Check [Astronomer](https://docs.astronomer.io) for latest |
| dbt Adapter | `dbt-snowflake==1.11.2` | Match your local dbt version |
| Venv Path | `/usr/local/airflow/dbt_venv` | Referenced in DAG |

---

## Step 5: Configure requirements.txt

Replace the contents of `requirements.txt`:
>>>>>>> 290f8e73204db64289373cfcb7fa49b786de1c27

**requirements.txt:**
```text
astronomer-cosmos==1.8.0
apache-airflow-providers-snowflake==6.0.0
```

**Dockerfile:**
```dockerfile
FROM quay.io/astronomer/astro-runtime:12.7.1

COPY --chown=astro:0 dbt /usr/local/airflow/dbt

RUN python -m venv /usr/local/airflow/dbt_venv && \
    /usr/local/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-snowflake==1.11.2 && \
    /usr/local/airflow/dbt_venv/bin/dbt deps --project-dir /usr/local/airflow/dbt/your_dbt_project
```

> **Note:** Update `your_dbt_project` to match your dbt folder name.

---

## Step 5: Create DAG

Create `dags/dbt_dag.py`:

```python
from datetime import datetime
from pathlib import Path

from cosmos import DbtDag, ProjectConfig, ProfileConfig, ExecutionConfig, RenderConfig
from cosmos.profiles import SnowflakeUserPasswordProfileMapping

DBT_PROJECT_PATH = Path("/usr/local/airflow/dbt/your_dbt_project")  # Update

profile_config = ProfileConfig(
    profile_name="your_dbt_project",  # Must match dbt_project.yml name
    target_name="prod",
    profile_mapping=SnowflakeUserPasswordProfileMapping(
        conn_id="snowflake_default",
        profile_args={
            "database": "your_database",      # Update
            "schema": "your_schema",          # Update
            "warehouse": "your_warehouse",    # Update
            "role": "your_role",              # Update
        },
    ),
)

dbt_dag = DbtDag(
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
    dag_id="dbt_dag",  # Update
    default_args={"retries": 2},
)
```

---

## Step 6: Start Airflow

```bash
astro dev start
```

First build takes 5-10 minutes. Wait for:
```
Airflow Webserver: http://localhost:8080
```

---

## Step 7: Add Snowflake Connection

1. Open http://localhost:8080 (admin/admin)
2. **Admin → Connections → +**
3. Fill in:

| Field | Value |
|-------|-------|
| Connection Id | `snowflake_default` |
| Connection Type | `Snowflake` |
| Account | your-account-id |
| Login | your-username |
| Password | your-password |
| Schema | your_schema |
| Database | your_database |
| Warehouse | your_warehouse |
| Role | your_role |

4. **Save**

> **Note:** The `profile_args` in the DAG override these values for database, schema, warehouse, and role.

---

## Step 8: Run DAG

1. Toggle DAG **On**
2. Click **Play → Trigger DAG**

---

## .gitignore for dbt Project

Add to your dbt project's `.gitignore`:
```
target/
logs/
dbt_packages/
dbt_internal_packages/
```

---

## Commands

| Command | Purpose |
|---------|---------|
| `astro dev start` | Start Airflow |
| `astro dev stop` | Stop Airflow |
| `astro dev restart` | Reload DAG changes |
| `astro dev kill` | Force stop |
| `astro dev bash` | Shell into container |

---

## Troubleshooting

**Port in use:**
```bash
astro dev kill
docker rm -f $(docker ps -aq)
astro dev start
```

**DAG not showing:**
```bash
astro dev restart
```

**Permission errors during build:**
- Ensure generated folders are deleted from dbt project
- Verify `COPY --chown=astro:0` in Dockerfile
