# Car manufacturing analytics dashboard

A separate, read-only Streamlit presentation layer for the existing data engineering project. It does not run, change or deploy the ingestion/cleaning/Gold pipeline.

## What it displays

- Business overview: production orders and units, hours/unit, inspection coverage and known-only first-pass yield, active invoice lines, revenue and selling price (currency-specific), plant/model/dealer/region and date breakdowns, historical snapshots; gross revenue, discount, sales realization, known defects/rework, known cycle time, matched production-to-sale lead time and unsold aging proxy.
- Pipeline monitoring: canonical CDC accounting by batch/source/load date; source/Silver/Gold production and sales reconciliation; run/attempt and checkpoint evidence; replay skips; quarantine summary; unresolved references; controlled backfills; cloud cleaning audit.
- Two modes: **Local preview** reconstructs the company reference data using the existing pure-Python pipeline functions; **Live Databricks** queries deployed Gold/control tables. Preview timestamps are simulated and the preview is not independent cloud reconciliation. No cloud cleaning or backfill history is fabricated.

## 1. Add only the new files to the existing project

Extract the delivery ZIP into a temporary folder. In VS Code open the existing project root (the folder containing notebooks, data and README.md). In its PowerShell terminal, check git status and coordinate with your teammates before updating your branch:

```powershell
git status
git switch dashboard-and-demo
git pull --ff-only origin dashboard-and-demo
```

If you have uncommitted work, first commit or safely preserve it on its own branch. Do not discard changes. If a dashboard SQL enhancement branch is already under review, coordinate with the team and branch from the appropriate current branch instead.

Copy the ZIP's dashboard/ and requirements-dashboard.txt to the project root. Merge the project_docs/dashboard_queries/ subfolder into existing project_docs/. The operational KPI update replaces queries 01 and 02 and adds query 15; do not replace unrelated docs. Leave notebooks, data, tests and the existing root README unchanged.

## 2. Run from VS Code (Windows PowerShell)

Open a terminal in the project root. Use Python 3.10–3.12, ideally a fresh virtual environment; reuse your existing virtualenv if appropriate.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dashboard.txt
.\.venv\Scripts\python.exe -m unittest discover -s dashboard -p "test_dashboard.py"
.\.venv\Scripts\python.exe -m streamlit run dashboard/app.py
```

Your browser should open the URL printed by Streamlit (normally http://localhost:8501). Keep the terminal running. Stop with Ctrl+C. Select Local preview and switch between Business overview and Pipeline monitoring. The supplied reference files must remain at data/day1, data/day2, data/day3. Check Day 3 totals before using live mode: 19 completed orders, 19 units, 15 active invoice lines, INR 22,059,000 net revenue, 21.05% quality coverage, 25% known-only first-pass yield, 9.67 days average lead time, 62.06 known cycle hours, 4 unsold completed VINs and 19.25 days average unsold age proxy. Tick the replay option to see Day 2 reprocessing after Day 3: 7 skipped records, unchanged Gold totals and unchanged canonical batch progression.

## 3. Connect to the deployed cloud project (when ready)

Request the following from your deployment teammate:
- Databricks SQL warehouse server hostname and HTTP path (from its Connection details).
- Catalog name containing car_company_gold and car_company_control.
- Access for your own Databricks identity: warehouse CAN USE, USE CATALOG, USE SCHEMA and SELECT on required tables (or approved equivalent). Keep the dashboard identity read-only.
- Confirmation that Day 1, Day 2, Day 3 and the reconciliation job completed and control tables are initialized.

```powershell
Copy-Item dashboard/.env.example dashboard/.env
```

Open dashboard/.env in VS Code and replace the placeholder hostname, path and catalog with the real values. Use oauth (default) for user-to-machine authentication; complete the browser sign-in prompt when required. If OAuth is unavailable and your company explicitly permits personal access tokens, set DATABRICKS_AUTH_TYPE=pat and DATABRICKS_TOKEN to your own token. Do not send a token in chat, paste it into app.py, or commit it. Use only approved credentials. Restart Streamlit after editing .env. Select Live Databricks and wait for the queries. If a query fails, verify the warehouse, permissions, catalog and project tables. The application never silently substitutes local data.

The dashboard runs locally on your laptop. A Git push updates source code, not your Databricks job or a public dashboard deployment. Your teammate does not need to change the cloud pipeline, provided the expected tables and columns exist. If company data is restricted, do not expose this application publicly or share screenshots containing restricted data. Refresh after a successful cloud job completes; independent SELECT queries are not an atomic snapshot.

## 4. Commit and push

After the local test and browser checks, run from the root:
```powershell
git status --short
git check-ignore dashboard/.env
git add dashboard/ project_docs/dashboard_queries/ requirements-dashboard.txt
git diff --cached --stat
git status --short
git commit -m "Add read-only manufacturing KPI and pipeline monitoring dashboard"
git push origin dashboard-and-demo
```
If .env exists, git check-ignore must confirm it is ignored. Review the staged files; neither .env nor company data should be staged. Open a GitHub pull request from dashboard-and-demo to main after the tests/screenshots have been checked. Resolve permissions using the correct account and repository access, not by sharing credentials. Commit further real improvements as you make and test them.

## Source map

- app.py: application entry, navigation, data source selection, refresh and session-local results.
- data_access.py: fixed read-only SQL query loader and Databricks connector.
- local_preview.py: reference pipeline reconstruction in memory, using existing notebooks logic.
- business_analytics.py: Gold KPI cards and charts.
- pipeline_monitoring.py: control-table evidence and reconciliation displays.
- test_dashboard.py: tests on actual supplied reference data and SQL guards.
- .env.example: credentials-free connection template.
- project_docs/dashboard_queries/: 15 fixed SELECT/CTE SQL datasets.
- requirements-dashboard.txt: isolated dashboard dependencies.

## Validation scope

The automated local tests cover all 15 query datasets using SQLite, expected reference totals, Day 2 replay after Day 3, reconciliation and query guards. The dashboard itself must be launched and checked in your local browser. Live SQL execution must be checked against the deployed Databricks warehouse. No fabricated cloud validation is claimed.
