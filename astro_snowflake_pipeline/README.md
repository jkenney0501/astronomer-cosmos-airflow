# Astronomer + Snowflake Pipeline Guide
## raw_dates_pipeline — End-to-End Setup & Reference

> **Purpose:** A reusable guide for building Snowflake data pipelines orchestrated by Astronomer.  
> **Stack:** Astronomer CLI · Apache Airflow · SnowflakeOperator · Snowflake  
> **Pattern:** Raw → Staging → Intermediate → Marts using external SQL files in `include/`

---

## Table of Contents
1. [Project Structure](#1-project-structure)
2. [Phase 1 — Initialize the Astro Project](#2-phase-1--initialize-the-astro-project)
3. [Phase 2 — Configure Snowflake Connection](#3-phase-2--configure-snowflake-connection)
4. [Phase 3 — SQL Layer Files](#4-phase-3--sql-layer-files)
5. [Phase 4 — The DAG](#5-phase-4--the-dag)
6. [Phase 5 — Pre-flight Snowflake Setup](#6-phase-5--pre-flight-snowflake-setup)
7. [Phase 6 — Run and Test](#7-phase-6--run-and-test)
8. [Tradeoffs & Architecture Notes](#8-tradeoffs--architecture-notes)
9. [Points of Failure Reference](#9-points-of-failure-reference)

---

## 1. Project Structure

```
astro_snowflake_pipeline/
├── dags/
│   └── raw_dates_pipeline.py       ← Main DAG file
├── include/
│   └── sql/
│       ├── staging/
│       │   └── stg_dates.sql       ← Layer 1: clean + standardize
│       ├── intermediate/
│       │   └── int_dates.sql       ← Layer 2: business logic
│       └── marts/
│           └── mart_dates.sql      ← Layer 3: reporting-ready
├── tests/
│   └── test_dag_integrity.py       ← DAG structure validation
├── Dockerfile                      ← Astro runtime image
├── packages.txt                    ← OS-level deps
├── requirements.txt                ← Python deps
└── .astro/                         ← Astro CLI config
```

**Key pattern:** SQL lives in `include/sql/` — never inline in the DAG. This keeps the DAG clean, makes SQL reviewable in PRs, and allows reuse.

---

## 2. Phase 1 — Initialize the Astro Project

### Step 1: Verify Astro CLI is installed
```powershell
astro version
```
> If not installed: https://docs.astronomer.io/astro/cli/install-cli

### Step 2: Create and navigate to your project folder
```powershell
mkdir astro_snowflake_pipeline
cd astro_snowflake_pipeline
```

### Step 3: Initialize the Astro project
```powershell
astro dev init
```
This scaffolds the full project structure shown above.

### Step 4: Add Snowflake provider to `requirements.txt`
```txt
apache-airflow-providers-snowflake==5.6.1
```
> ⚠️ Always pin versions. Unpinned deps can silently break on container rebuild.

### Step 5: Create the `include/sql/` folder structure
```powershell
mkdir include\sql\staging
mkdir include\sql\intermediate
mkdir include\sql\marts
```

### Step 6: Start the local Astro environment
```powershell
astro dev start
```
Airflow UI → http://localhost:8080 (admin / admin)

**Points of failure:**

| Issue | Fix |
|---|---|
| Port 8080 in use | `astro dev start --port 8081` |
| Docker not running | Start Docker Desktop first |
| requirements.txt install fails | Check provider version vs Astro Runtime in Dockerfile |

---

## 3. Phase 2 — Configure Snowflake Connection

### Step 1: Open Airflow UI
Navigate to **Admin → Connections → + Add**

### Step 2: Fill in connection fields

| Field | Value |
|---|---|
| Connection ID | `snowflake_default` |
| Connection Type | `Snowflake` |
| Account | `HYB39545.us-west-2` |
| Login | your Snowflake username |
| Password | your Snowflake password |
| Database | `astro` |
| Schema | `raw_date` |
| Warehouse | your warehouse name |
| Role | your role name |

> **Account format:** Use `current_account()` and `current_region()` in Snowflake to derive the correct string.  
> In Snowflake: `select current_account(), current_region();`  
> Format: `<account_locator>.<region>` — e.g. `HYB39545.us-west-2`

### Step 3: Test the connection
Click **Test** before saving. A green checkmark confirms connectivity.

**Points of failure:**

| Issue | Fix |
|---|---|
| Connection test fails | Verify account format — most common issue |
| Typo in Connection ID | DAG uses `snowflake_default` exactly — one character off breaks all tasks |
| Wrong role | Ensure role has USAGE on database + schemas |

---

## 4. Phase 3 — SQL Layer Files

### Layer Philosophy

| Layer | Location | Materializes as | Purpose |
|---|---|---|---|
| Staging | `include/sql/staging/` | Table | Cast raw varchar → typed columns. Nothing else. |
| Intermediate | `include/sql/intermediate/` | Table | Extract and name date parts from staged timestamp. |
| Marts | `include/sql/marts/` | View | Expose intermediate to consumers. No storage cost. |

### `include/sql/staging/stg_dates.sql`

```sql
/*
PURPOSE: Cast load_ts from varchar to timestamp_ntz.
SOURCE:  astro.raw_date.raw_dates   (load_ts varchar)
TARGET:  astro.staging.stg_dates    (load_ts timestamp_ntz)

POINTS OF FAILURE:
    - load_ts format is invalid   → wrap in try_cast() to surface bad rows
    - source table missing        → verify astro.raw_date.raw_dates exists
    - target schema missing       → handled by create schema if not exists
*/

create schema if not exists astro.staging;

create or replace table astro.staging.stg_dates as

select
    cast(load_ts as timestamp_ntz) as load_ts
from astro.raw_date.raw_dates;
```

### `include/sql/intermediate/int_dates.sql`

```sql
/*
PURPOSE: Extract year, month, and day parts from the staged timestamp.
SOURCE:  astro.staging.stg_dates       (load_ts timestamp_ntz)
TARGET:  astro.intermediate.int_dates  (load_ts, year, month, day)

POINTS OF FAILURE:
    - staging task not yet complete  → enforced by DAG dependency
    - null load_ts values            → date_part returns null — check raw source
    - target schema missing          → handled by create schema if not exists
*/

create schema if not exists astro.intermediate;

create or replace table astro.intermediate.int_dates as

select
    load_ts,
    date_part('year',  load_ts) as year,
    date_part('month', load_ts) as month,
    date_part('day',   load_ts) as day
from astro.staging.stg_dates;
```

### `include/sql/marts/mart_dates.sql`

```sql
/*
PURPOSE: Reporting view over the intermediate layer.
         No data is stored — consumers query this directly.
SOURCE:  astro.intermediate.int_dates
TARGET:  astro.marts.mart_dates  (VIEW)

POINTS OF FAILURE:
    - intermediate task not yet complete  → enforced by DAG dependency
    - target schema missing               → handled by create schema if not exists

NOTE: Query cost is incurred at read time by the consumer, not at pipeline run time.
*/

create schema if not exists astro.marts;

create or replace view astro.marts.mart_dates as

select
    load_ts,
    year,
    month,
    day
from astro.intermediate.int_dates;
```

---

## 5. Phase 4 — The DAG

### `dags/raw_dates_pipeline.py`

```python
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
```

### Key DAG Decisions

| Setting | Value | Why |
|---|---|---|
| `catchup=False` | No backfill | Latest run only per requirements |
| `max_active_runs=1` | Single concurrent run | Prevents layer conflicts if run lags |
| `template_searchpath` | `/usr/local/airflow/include/sql` | Allows `sql="staging/stg_dates.sql"` instead of full path |
| `retries=1` | One retry | Handles transient Snowflake issues (warehouse resume, network) |

---

## 6. Phase 5 — Pre-flight Snowflake Setup

Run this once in Snowflake before the first DAG execution:

```sql
-- ensure target schemas exist
create schema if not exists astro.staging;
create schema if not exists astro.intermediate;
create schema if not exists astro.marts;

-- verify source data exists
select count(*) from astro.raw_date.raw_dates;

-- verify your role has required permissions
show grants to role <your_role>;
```

---

## 7. Phase 6 — Run and Test

### Trigger a manual run
In Airflow UI → DAGs → `raw_dates_pipeline` → click ▶ (Trigger DAG)

### Verify outputs in Snowflake
```sql
-- staging: should have rows with a proper timestamp
select * from astro.staging.stg_dates limit 10;

-- intermediate: should show year, month, day extracted
select * from astro.intermediate.int_dates limit 10;

-- marts: view — always reflects latest intermediate data
select * from astro.marts.mart_dates limit 10;
```

### Check logs
Airflow UI → DAG → click a task → Logs  
Look for `Rows affected:` to confirm SQL executed.

### Run DAG integrity tests
```powershell
astro dev pytest tests/
```

---

## 8. Tradeoffs & Architecture Notes

**`create or replace` vs incremental loads**
- This guide uses `create or replace` (full refresh) — simple and reliable for date dimensions which are small and static-ish.
- For large or frequently updated tables, consider incremental `merge` statements to reduce Snowflake compute costs.

**SnowflakeOperator vs dbt via Cosmos**
- SnowflakeOperator: simpler, fewer dependencies, full SQL control, no dbt overhead.
- dbt via Cosmos: better lineage, testing framework, documentation generation, ref() for dependency management.
- Use SnowflakeOperator when you want pure SQL control. Use dbt when you need a mature transformation framework.

**External SQL files vs inline SQL**
- External files (this pattern) are easier to review in PRs, testable outside Airflow, and reusable.
- Inline SQL is faster to prototype but becomes unmaintainable at scale.

**Sequential vs parallel layer execution**
- Sequential (this pattern) is safer — each layer is guaranteed to be complete before the next starts.
- Parallel is faster but only safe when layers are truly independent, which they are not here (each layer reads from the previous).

---

## 9. Points of Failure Reference

| Failure | Symptom | Fix |
|---|---|---|
| Wrong Snowflake account format | Connection test fails | Use `select current_account(), current_region()` to derive correct string |
| Typo in `snowflake_conn_id` | `AirflowNotFoundException` | Confirm connection ID matches exactly in UI and DAG |
| `template_searchpath` missing | `FileNotFoundError` for SQL | Add `template_searchpath="/usr/local/airflow/include/sql"` to DAG |
| Target schema doesn't exist | `Schema not found` error | Each SQL file creates its own schema — confirm `create schema if not exists` ran |
| `load_ts` varchar format is bad | `cast` fails at staging | Wrap in `try_cast(load_ts as timestamp_ntz)` to surface nulls instead of erroring |
| `load_ts` has nulls in raw | Nulls propagate through all layers | Add `where load_ts is not null` in stg_dates.sql |
| Intermediate not built before marts | View returns error at query time | DAG enforces order — don't run mart task independently |
| Warehouse auto-resume off | Timeout on first task | Enable auto-resume on Snowflake warehouse |
| Docker not running | `astro dev start` fails | Start Docker Desktop before running Astro CLI commands |
| Port 8080 conflict | `Address already in use` | `astro dev start --port 8081` |
