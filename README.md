# Astronomer Airflow + dbt + Cosmos + Snowflake Setup Guide

A step-by-step guide to orchestrating dbt projects with Apache Airflow using Astronomer's Cosmos package.

## Table of Contents

- [Overview](#overview)
- [Prerequisites](#prerequisites)
- [Step 1: Create Astro Project](#step-1-create-astro-project)
- [Step 2: Prepare Your dbt Project](#step-2-prepare-your-dbt-project)
- [Step 3: Copy dbt Project into Astro](#step-3-copy-dbt-project-into-astro)
- [Step 4: Configure Dockerfile](#step-4-configure-dockerfile)
- [Step 5: Configure requirements.txt](#step-5-configure-requirementstxt)
- [Step 6: Create the DAG](#step-6-create-the-dag)
- [Step 7: Build and Start Airflow](#step-7-build-and-start-airflow)
- [Step 8: Configure Snowflake Connection](#step-8-configure-snowflake-connection)
- [Step 9: Trigger the DAG](#step-9-trigger-the-dag)
- [Common Commands](#common-commands)
- [Troubleshooting](#troubleshooting)
- [Pre-Flight Checklist](#pre-flight-checklist)
- [Key Concepts](#key-concepts)

---

## Overview

Cosmos automatically parses your dbt project and creates Airflow tasks from your models, respecting the `ref()` dependencies. This eliminates the need to manually define task dependencies in Airflow.

### Stack

| Component | Purpose |
|-----------|---------|
| Astronomer Airflow | Workflow orchestration platform |
| dbt-core | Data transformation framework |
| Cosmos | dbt-to-Airflow integration |
| Snowflake | Data warehouse |
| Docker | Containerization |

### How It Works

1. Cosmos reads your dbt project structure
2. Parses `ref()` statements to determine dependencies
3. Creates Airflow tasks for each model
4. Runs `dbt deps` and `dbt run` commands automatically

---

## Prerequisites

- [ ] Docker Desktop installed and running
- [ ] Astro CLI installed
- [ ] Existing dbt project tested locally
- [ ] Snowflake account with credentials

### Installing Astro CLI

**Windows:**
```bash
winget install -e --id Astronomer.Astro
```

**Mac:**
```bash
brew install astro
```

**Linux:**
```bash
curl -sSL install.astronomer.io | sudo bash -s
```

---

## Step 1: Create Astro Project

```bash
mkdir your_project_airflow
cd your_project_airflow
astro dev init
```

This creates the base Airflow project structure with default files.

---

## Step 2: Prepare Your dbt Project

Before copying your dbt project, clean up generated folders that cause permission issues during Docker build:

```bash
cd /path/to/your/dbt_project
rm -rf target logs dbt_packages
```

> **Why?** These folders are generated at runtime. Including them causes permission conflicts in Docker and increases build time unnecessarily.

---

## Step 3: Copy dbt Project into Astro

From your Astro project root:

```bash
mkdir dbt
cp -r /path/to/your/dbt_project dbt/
```

### Final Project Structure

```
your_project_airflow/
├── dags/
│   └── dbt_dag.py              # Your DAG file
├── dbt/
│   └── your_dbt_project/       # Your dbt project
│       ├── dbt_project.yml
│       ├── packages.yml
│       ├── models/
│       │   ├── stg/
│       │   ├── int/
│       │   └── marts/
│       └── macros/
├── include/
├── Dockerfile                   # Custom Dockerfile
├── requirements.txt             # Python dependencies
└── packages.txt                 # System packages (optional)
```

---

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

```text
# ============================================================================
# requirements.txt - Python Dependencies
# ============================================================================
# 
# astronomer-cosmos:
#   - Orchestrates dbt projects as Airflow DAGs
#   - Parses ref() to build task dependencies
#   - Provides DbtDag and DbtTaskGroup classes
#
# apache-airflow-providers-snowflake:
#   - Enables Snowflake connection type in Airflow UI
#   - Provides SnowflakeOperator (optional, not used by Cosmos)
#   - Required for Cosmos profile mapping
# ============================================================================

astronomer-cosmos==1.8.0
apache-airflow-providers-snowflake==6.0.0
```

### Version Compatibility

| Package | Version | Compatibility |
|---------|---------|---------------|
| astronomer-cosmos | 1.8.0 | Astro Runtime 12.x |
| apache-airflow-providers-snowflake | 6.0.0 | Airflow 2.x |
| dbt-snowflake | 1.11.2 | dbt-core 1.11.x |

> **Tip:** Pin exact versions to avoid dependency resolution issues.

---

## Step 6: Create the DAG

Create `dags/dbt_dag.py`:

```python
# ============================================================================
# dbt_dag.py - dbt Orchestration DAG
# ============================================================================
# Purpose: Runs dbt models via Airflow using Cosmos
# Schedule: Daily at 6am UTC
# 
# How it works:
#   - Cosmos reads ref() statements and builds task dependencies
#   - install_deps=True runs dbt deps before each task
#   - Models run in dependency order based on ref()
#
# Task Flow Example:
#   stg_model -> int_model -> fct_model
#
# Configuration:
#   - Update DBT_PROJECT_PATH to match your project folder
#   - Update profile_name to match dbt_project.yml
#   - Update profile_args with your Snowflake details
#
# Potential Failures:
#   - Snowflake connection not configured (Admin -> Connections)
#   - dbt packages not installing (check install_deps=True)
#   - Permission errors (ensure COPY --chown in Dockerfile)
# ============================================================================

from datetime import datetime
from pathlib import Path

from cosmos import DbtDag, ProjectConfig, ProfileConfig, ExecutionConfig, RenderConfig
from cosmos.profiles import SnowflakeUserPasswordProfileMapping

# =============================================================================
# CONFIGURATION - Update these values for your project
# =============================================================================

# Path to dbt project inside container
DBT_PROJECT_PATH = Path("/usr/local/airflow/dbt/your_dbt_project")

# Profile configuration - maps Airflow connection to dbt profile
profile_config = ProfileConfig(
    profile_name="your_dbt_project",  # Must match name in dbt_project.yml
    target_name="prod",
    profile_mapping=SnowflakeUserPasswordProfileMapping(
        conn_id="snowflake_default",  # Must match Airflow connection ID
        profile_args={
            "database": "your_database",
            "schema": "your_schema",
            "warehouse": "your_warehouse",
            "role": "your_role",
        },
    ),
)

# =============================================================================
# DAG DEFINITION
# =============================================================================

dbt_dag = DbtDag(
    # Project settings
    project_config=ProjectConfig(
        dbt_project_path=DBT_PROJECT_PATH,
    ),
    
    # Profile settings
    profile_config=profile_config,
    
    # Execution settings
    execution_config=ExecutionConfig(
        dbt_executable_path="/usr/local/airflow/dbt_venv/bin/dbt",
    ),
    
    # Render settings
    render_config=RenderConfig(
        emit_datasets=False,
    ),
    
    # Operator settings
    operator_args={
        "install_deps": True,  # Critical: runs dbt deps before each task
    },
    
    # Schedule settings
    schedule_interval="0 6 * * *",  # Daily at 6am UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    
    # DAG settings
    dag_id="dbt_dag",
    default_args={"retries": 2},
)
```

### Configuration Checklist

Update these values before running:

- [ ] `DBT_PROJECT_PATH` - Your dbt project folder name
- [ ] `profile_name` - Must match `name:` in your `dbt_project.yml`
- [ ] `database` - Your Snowflake database
- [ ] `schema` - Your Snowflake schema
- [ ] `warehouse` - Your Snowflake warehouse
- [ ] `role` - Your Snowflake role
- [ ] `dag_id` - Your preferred DAG name

---

## Step 7: Build and Start Airflow

```bash
astro dev start
```

### What Happens

1. Docker builds the image (5-10 minutes first time)
2. Installs Python dependencies from `requirements.txt`
3. Creates dbt virtual environment
4. Starts Airflow webserver, scheduler, and database

### Expected Output

```
Airflow is starting up...
Project is running! All components are now available.

Airflow Webserver: http://localhost:8080
Postgres Database: localhost:5432/postgres
The default Airflow UI credentials are: admin:admin
```

---

## Step 8: Configure Snowflake Connection

1. Open http://localhost:8080
2. Login: `admin` / `admin`
3. Navigate to **Admin → Connections**
4. Click **+ Add a new record**
5. Fill in the form:

| Field | Value | Notes |
|-------|-------|-------|
| Connection Id | `snowflake_default` | Must match `conn_id` in DAG |
| Connection Type | `Snowflake` | Select from dropdown |
| Account | `abc12345.us-east-1` | Your Snowflake account identifier |
| Login | `your_username` | Snowflake username |
| Password | `your_password` | Snowflake password |
| Schema | `your_schema` | Default schema |
| Database | `your_database` | Snowflake database |
| Warehouse | `your_warehouse` | Compute warehouse |
| Role | `your_role` | Snowflake role |

6. Click **Save**

> **Finding Your Account ID:** In Snowflake, run `SELECT CURRENT_ACCOUNT();` or check your Snowflake URL.

---

## Step 9: Trigger the DAG

1. Go to **DAGs** page (home)
2. Find your DAG in the list
3. Toggle the switch **On** (left side)
4. Click the **Play button** → **Trigger DAG** (right side)
5. Click on the DAG name to view task progress

### Monitoring

- **Green** = Success
- **Red** = Failed
- **Yellow** = Running
- **Grey** = Queued

Click on any task → **Logs** to view detailed output.

---

## Common Commands

| Command | Purpose |
|---------|---------|
| `astro dev start` | Start Airflow containers |
| `astro dev stop` | Stop Airflow containers |
| `astro dev restart` | Restart and reload DAGs |
| `astro dev kill` | Force stop all containers |
| `astro dev bash` | Shell into scheduler container |
| `astro dev logs` | View container logs |
| `astro dev ps` | List running containers |

### Useful Shell Commands

```bash
# Check dbt version in container
astro dev bash
/usr/local/airflow/dbt_venv/bin/dbt --version

# Manually run dbt deps
/usr/local/airflow/dbt_venv/bin/dbt deps --project-dir /usr/local/airflow/dbt/your_project

# Test dbt connection
/usr/local/airflow/dbt_venv/bin/dbt debug --project-dir /usr/local/airflow/dbt/your_project
```

---

## Troubleshooting

### Port 8080 Already in Use

```bash
astro dev kill
docker rm -f $(docker ps -aq)
docker network prune -f
astro dev start
```

If still failing:

```bash
# Find process using port
netstat -ano | findstr :8080

# Kill the process (Windows CMD, not Git Bash)
taskkill /PID <pid_number> /F
```

### DAG Not Appearing

1. Check for import errors at top of DAGs page
2. Wait 30 seconds for Airflow to parse
3. Force reload:
   ```bash
   astro dev restart
   ```

### dbt Package Errors

If you see "dbt found X package(s) specified but only 0 installed":

```bash
astro dev bash
/usr/local/airflow/dbt_venv/bin/dbt deps --project-dir /usr/local/airflow/dbt/your_project
exit
```

Then trigger the DAG again.

### Permission Errors During Build

1. Delete generated folders from dbt project:
   ```bash
   rm -rf dbt/your_project/target
   rm -rf dbt/your_project/logs
   rm -rf dbt/your_project/dbt_packages
   ```

2. Ensure Dockerfile uses `COPY --chown=astro:0`

3. Rebuild:
   ```bash
   astro dev restart
   ```

### Dependency Resolution Errors

If pip hangs or fails with "ResolutionTooDeep":

1. Use exact version pins in `requirements.txt`
2. Keep dependencies minimal
3. Clear Docker cache:
   ```bash
   docker system prune -a
   astro dev start
   ```

### Docker Not Running

1. Start Docker Desktop from Start menu
2. Wait for whale icon to stop animating (30-60 seconds)
3. Then run `astro dev start`

---

## Pre-Flight Checklist

Before running `astro dev start`:

- [ ] Docker Desktop is running
- [ ] `dbt/your_project/` exists with your dbt project
- [ ] `target/`, `logs/`, `dbt_packages/` deleted from dbt project
- [ ] `Dockerfile` updated with correct paths
- [ ] `requirements.txt` has cosmos and snowflake provider
- [ ] DAG file created with correct configuration
- [ ] All placeholder values updated in DAG

After Airflow starts:

- [ ] No import errors on DAGs page
- [ ] Snowflake connection configured in Admin → Connections
- [ ] DAG toggled On
- [ ] Test run triggered successfully

---

## Key Concepts

| Concept | Description |
|---------|-------------|
| **Cosmos** | Parses dbt project and creates Airflow tasks from models |
| **DbtDag** | Creates a full DAG from dbt project automatically |
| **install_deps** | Runs `dbt deps` before each task to install packages |
| **Virtual Environment** | Isolates dbt dependencies from Airflow |
| **Profile Mapping** | Connects Airflow connection to dbt profile at runtime |
| **ref() Dependencies** | Cosmos reads these to determine task execution order |

### Why Virtual Environment?

dbt and Airflow can have conflicting dependencies. Installing dbt in a separate virtual environment:

- Prevents version conflicts
- Allows different dbt versions per project
- Isolates dbt updates from Airflow stability

### Why install_deps=True?

Cosmos clones your dbt project to a temp directory for each run. The `dbt_packages` folder doesn't persist, so `install_deps=True` ensures packages are installed before each task runs.

---

## Additional Resources

- [Astronomer Cosmos Documentation](https://astronomer.github.io/astronomer-cosmos/)
- [Astro CLI Documentation](https://docs.astronomer.io/astro/cli/overview)
- [dbt Documentation](https://docs.getdbt.com/)
- [Snowflake dbt Setup](https://docs.getdbt.com/docs/core/connect-data-platform/snowflake-setup)

---

## Version History

| Date | Version | Changes |
|------|---------|---------|
| 2026-02-17 | 1.0 | Initial guide |

---

## License

This guide is provided as-is for personal reference.
