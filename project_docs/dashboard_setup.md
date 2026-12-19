# Dashboard and demonstration enhancement guide

## Scope
This is an additive reporting improvement for the verified existing car manufacturing project. No notebook or business schema changes, new source services, sample transactions, or extra Gold tables. Only read-only SQL and documentation are included. Use the approved workspace and catalog and do not publish private company data, outputs, or dashboard screenshots without permission.

## 1. Prepare your repo
From VS Code, review git status and ensure you have no unsaved changes. When the working tree is clean and team changes have been merged, run git switch main, then git pull --ff-only origin main, then git switch -c dashboard-and-demo. Stop if switching or pulling reports a conflict. Copy this pack's project_docs/dashboard_queries/ and project_docs/dashboard_setup.md into the corresponding project_docs folder in your repo. Do not replace any existing notebooks. Use your project owner's workflow if you do not have merge permission.

## 2. Wait for deployed data
Ask the deployment member for the workspace URL, catalog, and access to query the Gold + control schemas and the approved SQL warehouse. Minimum is appropriate workspace SQL access, warehouse CAN USE, USE CATALOG, USE SCHEMA and SELECT on relevant tables. Do not use an administrator role merely to view the dashboard. Start after Day 1 has run (ultimately verify after Day 3), and test each SQL query. Every file assumes catalog main; replace it consistently if your catalog is different. Queries contain one SELECT (or SELECT with CTE) and no schema writes.

## 3. Create the business dashboard
In the Databricks workspace: Dashboards > Create dashboard (AI/BI); name it ABC Motors — Business overview. On Data, create a SQL dataset for each required query below. Paste one query in each dataset, choose the approved warehouse, run and inspect it. On Canvas, add visualizations and select the relevant dataset and fields. Save the draft, then publish/share only to team members or approved reviewers.

| File / Dataset | Visual | Field configuration |
| --- | --- | --- |
| 01_production_kpis | Counters | production_units, avg_hours_per_unit, quality_coverage_pct, first_pass_yield_pct_known (one counter each) |
| 02_sales_kpis | Counters | units_sold, net_revenue, active_sales_lines (use INR filter for supplied data) |
| 03_production_breakdown | Bar chart | X plant_name, Y SUM(production_units); separate model and date breakdowns |
| 04_sales_breakdown | Bar chart | X model_name or dealer_name; Y SUM(net_revenue), filter currency INR |
| 05_batch_progress | Grouped column chart and separate revenue line | X batch_id, Y completed_orders/active_sales_lines on first chart; net_revenue on second. Label all as current state after batch, not daily totals; use INR filter. |

Add date, plant, model filters to production breakdown charts; date, dealer, model, region, currency filters to sales breakdown charts. Link filters only to datasets containing the applicable fields. Summary counter datasets are unfiltered overall current-state totals; label them as such. Do not average group percentages: compute yield as first_pass_count / inspected count and average hours as total hours / units. Do not join raw Production and Sales fact tables at VIN grain to aggregate unrelated measures. Distinguish transaction dates and load/batch dates.

Batch progress is historical reconciliation evidence. It picks the earliest PASS for the exact day1, day1/day2 or day1/day2/day3 state, and does not treat a replay of Day 2 after Day 3 as historical Day 2. It does not independently prove the full Databricks job completed; check job history. All provided data is INR; never total different currencies. If future data has several currencies, isolate them.

## 4. Create the monitoring dashboard
Create ABC Motors — Pipeline reliability. Start with 06–11, add 12–14 if time permits. Use the same private access setup.

| File / Dataset | Visual |
| --- | --- |
| 06_latest_attempt_status | Single-row table showing reconciliation and checkpoint status |
| 07_cdc_operations | Table and grouped bars; filter batch_id and source, SUM(inserted/updated/deleted_cancelled/quarantined), canonical counts |
| 08_latest_production_reconciliation | Table or grouped bars: compare source_orders, silver_orders, gold_orders and status |
| 09_latest_sales_reconciliation | Table per invoice_date and currency: source/silver/gold lines and net; status visible |
| 10_quarantine_summary | Counter quarantined_rows |
| 11_audit_attempts | Table with run_id/run_ts, source, operation counts and skipped records on replay |
| 12_reference_issues | Table by reason and field; QUALITY_NOT_SUPPLIED is not the same as REFERENCE_NOT_FOUND |
| 13_dimension_backfills | Table grouped by batch, field and status; may be empty with actual source data |
| 14_cleaning_audit | Table showing raw_records, normalized_records and normalized_fields |

Dashboard status is not a substitute for job success: a Bronze error can happen before Silver audit exists, or the job can fail between tables. Treat job history + reconciliation and successful_batches as the acceptance gate. Do not claim business dashboards are certified during a partially failed run. Current Gold charts can update before checks finish, so review/publish results after job success. Check data freshness/refresh after load. No public sharing or permission widening without approval.

## 5. Evidence to capture
After the deployment member runs Day 1 -> Day 2 -> Day 3, check:
- Completed production 18 -> 20 -> 19; active sales lines 13 -> 14 -> 15.
- Net revenue INR 18,478,500 -> 20,376,000 -> 22,059,000.
- Coverage on Day 3: 4 / 19 inspected records (21.05%); first-pass yield within the known subset 25%.
- Source / Silver / Gold reconciliation passes. Replaying Day 2 after Day 3 should leave current production and net revenue unchanged. The batch history does not rewrite Day 2.
- Run python tests/run_all.py locally for the existing negative checks: wrong money, missing production row, invalid record, duplicate, late master, audit and replay. Never corrupt actual production company data to make a demo. Save authorized screenshots or sanitized summaries privately.

## 6. Git and submission
All 14 SELECT queries passed a local SQLite-compatible smoke test with state reconstructed from the original CSV batches, including a replay. This is not a Databricks SQL runtime test; verify the actual queries on your approved SQL warehouse after deployment. Stage just the new dashboard SQL and guide. Review first. Commit with 'Add business KPI and pipeline reliability dashboard queries' and push your feature branch. Open PR. Do not stage data/, docs/, results/, credentials, or private screenshots in a public repository. Dashboard definitions live in the workspace; these SQL files are version-controlled recipes, not a deployed dashboard. Add screenshots and execution proof only when authorized. Further meaningful commits can document actual validation or fixes. No need to manufacture commit history. In the README use an overview, architecture, star schema, exact setup steps, tests and limitations, team contributions, cloud execution proof after actual success, and a sanitized dashboard summary.

## 7. Optional follow-up
Use a separate synthetic, explicitly fictional data fixture for GitHub Actions if time permits. Existing local tests require real private inputs, so do not publish those datasets just to make CI run. Do not add ML, streaming or a new web app solely for appearance.
