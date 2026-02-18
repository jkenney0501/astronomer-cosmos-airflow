# Astronomer + Snowflake — Deployment Quickstart Guide

**Stack:** Astronomer CLI · Apache Airflow 3.1 · SnowflakeOperator · Snowflake  
**Environment:** Windows PowerShell · Docker Desktop

---

## Phase 1 — Create Your Astronomer Account & Workspace

**Step 1:** Sign up at https://cloud.astronomer.io

**Step 2:** When prompted, create an **Organization** (e.g. `my-company`)

**Step 3:** In the left sidebar go to **Workspaces → + New Workspace** and name it (e.g. `data-engineering`)

---

## Phase 2 — Create a Deployment

**Step 1:** Inside your workspace click **Deployments → + Deployment**

**Step 2:** Choose a deployment template
- Select **Development** — lowest cost (~$0.35/hr with hibernation)
- Pre-Production and Production are for scaled workloads

**Step 3:** Configure Wake Schedules
- Set a wake window around your DAG's run time
- For a daily midnight DAG, a 30-minute window around midnight is sufficient

**Step 4:** Choose Cluster settings
- Select **Standard Cluster**
- Provider: **AWS**
- Region: match your Snowflake account region (e.g. `us-east-2`)

> **Note:** Matching the region to your Snowflake account minimizes latency and avoids cross-region transfer costs.

**Step 5:** Click **Create Deployment** and wait for **Healthy** status (3–5 minutes)

---

## Phase 3 — Authenticate the Astro CLI

**Step 1:** Log in
```powershell
astro login cloud.astronomer.io
```
Your browser will open — complete the login flow. Your default workspace is automatically set on login.

**Step 2:** Verify connection
```powershell
astro workspace list
```

---

## Phase 4 — Configure Snowflake Connection in Airflow UI

**Step 1:** In Astronomer UI → your Deployment → click **Open Airflow**

**Step 2:** Go to **Admin → Connections → + Add** and fill in:

| Field | Value |
|---|---|
| Connection ID | `snowflake_default` |
| Connection Type | `Snowflake` |
| Login | Your Snowflake username |
| Password | Your Snowflake password |
| Account | Your account identifier (e.g. `evwgapw-twb76185`) |
| Database | `astro` |
| Schema | `raw_date` |
| Warehouse | Your warehouse name (e.g. `compute_wh`) |
| Role | Your Snowflake role |
| Region | Leave blank — already included in account identifier |

> **Note:** The Snowflake connection must be configured separately in the cloud Airflow UI — it does not carry over from your local environment.

**Step 3:** Click **Test** to confirm connectivity, then click **Save**

---

## Phase 5 — Deploy Your Project

**Step 1:** Commit your changes to git
```powershell
git add .
git commit -m "feat: initial astronomer deployment"
git push origin main
```

**Step 2:** Navigate to your project root (the folder containing `Dockerfile`, `dags/`, `include/`)
```powershell
cd <your-project-path>
```
> If you can't find it run: `Get-ChildItem -Path C:\Users\<you> -Recurse -Filter Dockerfile 2>$null`

**Step 3:** If the deployment is hibernating, wake it first
- Go to Astronomer UI → your Deployment → click **Wake Up**
- Wait for **Healthy** status before continuing

**Step 4:** Deploy
```powershell
astro deploy
```
Select your deployment from the list. The CLI builds the Docker image, pushes it to Astronomer's registry, and restarts the deployment (2–4 minutes).

---

## Phase 6 — Trigger & Verify

**Step 1:** Open the Airflow UI from Astronomer UI → your Deployment → **Open Airflow**

**Step 2:** Find `raw_dates_pipeline` in the DAG list and toggle it **on**

**Step 3:** Click **▶ Trigger DAG** then open **Graph view** to watch tasks run sequentially:
```
staging__stg_dates  →  intermediate__int_dates  →  marts__mart_dates
```

**Step 4:** Verify outputs in Snowflake
```sql
select * from astro.staging.stg_dates limit 10;
select * from astro.intermediate.int_dates limit 10;
select * from astro.marts.mart_dates limit 10;
```

---

## Troubleshooting Reference

| Error / Symptom | Fix |
|---|---|
| Port 5432 conflict on `astro dev start` | Add `postgres: port: 5433` to `.astro/config.yaml` |
| `TypeError: unexpected keyword argument 'schedule_interval'` | Replace `schedule_interval` with `schedule` in DAG definition |
| `ModuleNotFoundError: airflow.providers.snowflake` | Set `apache-airflow-providers-snowflake>=5.7.0` in `requirements.txt` |
| Deploy blocked — `HIBERNATING state` | Wake the deployment in Astronomer UI, then redeploy |
| `astro workspace switch` — invalid selection | Workspace auto-sets on login. Skip switch and run `astro deploy` directly |
| Can't find project path on `cd` | Run `Get-ChildItem -Recurse -Filter Dockerfile` to locate project root |
| Snowflake connection test fails | Verify account identifier format — do not append region separately |
| DAG not appearing after deploy | Check **DAG Import Errors** in Airflow UI — usually a Python import issue |
| Tasks fail immediately after trigger | Snowflake connection not set in cloud Airflow UI — add `snowflake_default` under Admin → Connections |
