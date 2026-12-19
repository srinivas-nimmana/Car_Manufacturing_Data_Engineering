# ABC Motors — company-data implementation (pre-deployment hardened)

This is the updated project for the actual company-supplied **Car Manufacturing Use cases.zip**. The data files and company Day 2/3 README files are copied unchanged into day1/day2/day3 folders. The implementation uses real supplied synthetic records, not the previous hand-made demo. Source document is retained privately in docs/. See [data model and audit dictionary](project_docs/data_model.md), [acceptance and cloud cleaning guide](project_docs/predeployment_validation.md) and [cloud validation SQL](project_docs/cloud_checks.sql).

## 1. Important findings from the supplied files

- **Day 1 is the baseline**: 7 CSVs, including 20 vehicles, 20 production orders (18 completed, 2 in progress), 13 invoice lines, and 75 calendar dates.
- **Day 2**: two fact-level incremental CSVs, 3 production changes and 4 sales changes.
- **Day 3**: two fact-level incremental CSVs, 3 production changes and 4 sales changes.
- Day 2 and Day 3 have separate processing dates (Dec 16 and Dec 17, 2026) and transaction dates. Use the transaction dates in facts and change timestamps for CDC ordering.
- **Company README discrepancy:** Day 3 text says 14 sales rows; the actual data yields **15** (= Day 2's 14 + 2 INSERTs - 1 DELETE). A correction UPDATE does not change the count. Use the actual data and explain this discrepancy.
- No separate Day 1 quality inspection JSON or defect master is provided. Do not invent defect counts, inspection outcomes, severity or rework. Day 1 quality is NULL/unknown, not zero. Day 2/3 after-images contain known quality values for some production orders; NONE maps to No Defect, PAINT to Paint, unknown to a separate dimension member. Severity not provided remains NULL.
- Day 2/3 production after-images provide completion date, not time. Keep the original timestamp only if an existing Day 1 completed order has a matching date. New PO19/PO20 have no precise completion timestamp, so elapsed cycle hours remain NULL for them. Lead time uses completion date and is available.
- All currency is INR. No FX dataset is supplied; other currencies will be quarantined. Timestamps without offsets are assumed to be on the same source clock; runtime treats them as UTC for consistency.

## 2. Simple architecture and owners

| Owner | Files / responsibility | Output |
|---|---|---|
| Member 1 | data/, 01_bronze.py; load_raw() in logic.py | Raw company CSVs + immutable Bronze raw_events, source counts and schema notices |
| Member 2 | 02_silver.py; normalize() and apply_batch() | Clean typed Silver entities, rejected records, duplicate control and timestamp-ordered CDC |
| Member 3 | 03_gold.py; make_gold() and KPI SQL in 04_reports_and_checks.py | Exactly 5 conformed dimensions + 2 facts, stable keys, date/quality handling |
| Member 4 | 00_setup.py, runtime.py, 04_reports_and_checks.py, tests/ | Job dependencies, reconciliation, outputs, local tests and demonstration |

logic.py is shared; coordinate updates to different functions. Run notebooks in order; keep one job and one workspace.

```text
company files → Bronze raw_events → Silver latest state
             → Gold 5 dimensions / 2 facts → reconciliation → SQL reports
```

## 3. Source files and mapping

| Batch | Actual company file | Destination / transformation |
|---|---|---|
| Day 1 | vehicle_master.csv | Silver vehicle; VIN key, model code reference |
| Day 1 | model_catalog.csv | Silver model; joins into Dim_Vehicle |
| Day 1 | plant_master.csv | Silver plant; daily_capacity_units → capacity |
| Day 1 | dealer_master.csv | Silver dealer |
| Day 1 | calendar.csv | Silver calendar; Dim_Date uses **all 75 provided dates** |
| Day 1 | production_orders_cdc.csv | Silver production; normalize status, preserve timestamps, completion_date derived from actual_completion; 20 orders retained but only 18 COMPLETED in Gold |
| Day 1 | dealer_sales.csv | Silver sales; invoice_line_no as line key; quantity → units_sold; gross_sales_amount → gross_amount |
| Days 2 and 3 | fact_production_dayX_incremental.csv | Silver current production fact state; use operation/change_timestamp, native completion_date, quality after-image |
| Days 2 and 3 | fact_sales_dayX_incremental.csv | Silver current sales state; use operation/change_timestamp and amount after-image |

Stable keys: production = (production_order_id, vin); sales = (invoice_id, invoice_line_no) **as specified by the company READMEs**. A fact row still includes VIN. Baseline day1 gets INSERT and per-key version zero (not an invented source timestamp). Later versions use the supplied change_timestamp. DELETE keeps a tombstone in Silver, physically removes active Gold fact; replay cannot resurrect old records.

PO19/PO20 existed in Silver as IN_PROGRESS on Day 1. Day 2 company INSERTs are new **completed Gold** facts; their Silver rows are updated, while the source CDC audit correctly counts 2 INSERTs.

## 4. How to execute locally (Windows/VS Code)

Download/extract the project and open its root folder in VS Code. Python standard library is sufficient to execute the business logic tests.

```powershell
python --version
python tests/run_all.py
```

Expected final lines: PASS for all five local acceptance suites: actual company batches, audit columns, detailed reconciliation (including deliberate failure tests), controlled late-reference CSV/backfill, cleaning, and replay. Cloud Spark/Delta tests remain pending. The original raw files are not mutated; artificial invalid and duplicate rows are created only in test memory.

The reference outputs are in results/company_kpis.csv and results/company_audit.csv. They were computed locally from the supplied input and can be compared against the cloud output.

## 5. Cloud execution (Azure Databricks)

Use a company-approved Databricks workspace with Unity Catalog, an existing catalog where you have permissions to create schemas/volumes/Delta tables, and compatible compute with workspace Python modules (e.g. Databricks Runtime 14.3 LTS or newer). No credentials included. The cloud notebooks have not been run in your workspace; local Python tests and source code syntax checks have passed.

1. Push the **code only** to the repository (see Git below). Clone the approved Git repository into a Databricks Git folder (Workspace → Create → Git folder).
2. In the cloned folder, open notebooks/00_setup.py. Set catalog widget to your existing approved catalog (main is only the example), batch to day1. Run.
3. New, separate schema names: car_company_bronze, car_company_silver, car_company_gold, car_company_control. They deliberately do not reuse the previous demo's car_* schemas. Use a clean dedicated project catalog/schema set to avoid conflicting tables.
4. Open Catalog Explorer, navigate to car_company_bronze.inputs managed volume, create folders day1/day2/day3 and upload each local data folder's contents. Required path example:
   /Volumes/<catalog>/car_company_bronze/inputs/day1/vehicle_master.csv
   Do not upload a nested day1/day1 directory. Original input files must stay immutable. The README_Day2.txt and README_Day3.txt are documentation, not processed.
5. For batch=day1 and same catalog, run all four notebooks in this order:
   01_bronze.py → 02_silver.py → 03_gold.py → 04_reports_and_checks.py.
6. Change the batch widget to day2 in every notebook and repeat. Then day3, then replay day2. Cloud checks require the previous batch to have succeeded before applying a later batch.
7. Configure one Databricks job with four notebook tasks in that dependency order and catalog/batch task parameters; run one batch at a time (max concurrent = 1).
8. Use the final report notebook result grids/charts, or use the same SQL queries in a simple SQL dashboard. No extra app is required.

The Silver notebook performs PySpark DataFrame normalization in the cloud, then uses small-record Python typed validation and per-key CDC logic. Delta tables/SQL persist/report the result. Audit timestamps and content hashes are persisted; unchanged Gold rows are not rewritten on replay. The runtime rejects mismatched pre-existing table schemas; use clean dedicated project schemas if an older demo was already deployed. Gold reconstructs a small desired snapshot from latest Silver state and Delta MERGE inserts/updates/deletes active facts. It is safe to rerun, but is not a distributed production-scale design or atomic multi-table publish service.

## 6. What each notebook does

### 01 — Bronze (Member 1)
Reads only the exact supplied files for each batch. Records input file, source, batch id, row number, payload and stable raw_id. Raw originals stay in the managed volume. MERGE inserts new raw IDs once; changing a landed batch raises an error. Missing required file/header fails explicitly; extra named source columns are retained and logged.

### 02 — Silver (Member 2)
Validates VIN format/length, keys, status, dates, numbers, amounts and INR currency. The actual file columns are mapped to typed columns. Separates invalid rows and duplicates. Applies insert/update/delete using per-key change_timestamp, preserves tombstones and lineage, and rejects conflicting changes. Audit classifies source operation counts, including skipped/stale on replay. Day 1 quality missing stays NULL.
Reference records use the supplied files; no fabricated defect master or new dimension sources are required. A genuine delayed master can be ingested as a reference-only immutable ref_YYYYMMDDHHMMSS batch after Day 1, with explicit UTC version time. See project_docs/predeployment_validation.md.

### 03 — Gold (Member 3)
Uses exactly Dim_Date, Dim_Vehicle, Dim_Plant, Dim_Dealer and Dim_Defect, plus Fact_Production and Fact_Sales. Date and vehicle are shared by both facts. Dimensions are merged first. Unknown stable IDs protect missing references; when a reference becomes known, rebuilding the snapshot and MERGE backfills affected keys. The two fact keys are the company keys. In-progress/deleted orders and deleted invoices are excluded. Silver keeps original fact detail and Bronze keeps change history. A Gold physical DELETE is produced by MERGE when the key is no longer active in current Silver.
No separate inspection-level file is available, so detailed inspection aggregation is not claimed; supplied CDC quality measures are already at production/order grain.

### 04 — Reconciliation and reporting (Member 4)
Reconstructs source latest state from raw accepted Bronze batches, compares state keys and versions with Silver, and reconciles completed production count/units/hours and sales count/units/monetary totals by invoice date/currency. Checks Gold business-key uniqueness, row-level business values and dimension references. Persists canonical CDC, production_reconciliation, sales_reconciliation and PASS/FAIL evidence in the control schema. Compares raw batch counts with per-attempt audit classification totals. Publishes monotonic progress watermarks and success checkpoints only after checks/reports pass. Verify any failed job in Databricks job logs; retry same immutable input. Reports all required KPIs and source change counts.

## 7. Expected verified company results

| KPI | Day 1 | Day 2 | Day 3 |
|---|---:|---:|---:|
| Completed production rows / units | 18 | 20 | 19 |
| Active sales lines / units | 13 | 14 | **15** |
| Total actual hours | 298.8 | 338.2 | 325.4 |
| Average actual hours / produced unit | 16.60 | 16.91 | 17.13 |
| Gross sales INR | 19,050,000 | 21,000,000 | 22,750,000 |
| Discount INR | 571,500 | 624,000 | 691,000 |
| Net sales INR | 18,478,500 | 20,376,000 | 22,059,000 |
| Quality-known completed records | 0 | 3 | 4 |
| First-pass % (known records only) | N/A | 33.33% | 25.00% |
| Quality coverage | 0% | 15% | 21.05% |
| Known defect count | N/A | 2 | 5 |
| Known rework hours | N/A | 3.0 | 7.5 |
| Average selling price INR | 1,421,423.08 | 1,455,428.57 | 1,470,600.00 |
| Discount rate | 3.00% | 2.97% | 3.04% |
| Average production-to-sale lead days (matched VINs) | 7.38 | 8.57 | 9.67 |

Full-population defects/100 produced and rework hours per vehicle are **N/A** when quality coverage is incomplete; display the inspected-subset rate separately, explicitly labelled. FPY is based only on inspected/quality-known completed orders. Do not report 0% defect on Day 1. Cycle hours use exact timestamps only, not invented completion times. Inventory aging proxy uses unsold completed VINs as of latest transaction date, not calendar end/processing date. Sales realization is net/gross (explicit interpretation). Positive posted sales only for ASP, signed returns if later supplied, and lead-time excludes returned VINs to avoid double counting. The company fixture has no returns.

| Batch | Production I/U/D | Sales I/U/D |
|---|---|---|
| Day 2 | 2 / 1 / 0 | 2 / 1 / 1 |
| Day 3 | 0 / 2 / 1 | 2 / 1 / 1 |

Replay Day 2 after Day 3: 0 new/upd/deletes; 19 completed production records, 15 sales lines, net ₹22,059,000 stays unchanged. **Day 3 sales total 15 overrides the erroneous 14 in README_Day3.txt**; source documentation itself is unchanged.

## 8. Push code to GitHub from VS Code

The company source files and derived results are included for your private project work. **Do not push them or the company use-case document to a public GitHub repo unless the company permits it.** .gitignore excludes data/, docs/ and results/ by default. Keep them locally and upload source files to the approved private volume. If company authorizes sharing in a private repo, explicitly stage those files.

If you already cloned the repository, copy updated notebooks/, tests/, README.md and .gitignore into your existing clone. Keep the hidden .git folder; preserve your previous work in a branch. If not yet cloned:

```powershell
git clone https://github.com/srinivas-nimmana/Car_Manufacturing_Data_Engineering.git
cd Car_Manufacturing_Data_Engineering
code .
```

Copy the extracted project contents into that clone. If the repo already has work, create a branch before committing:

```powershell
git switch -c company-data-update
python tests/run_all.py
git status
git add notebooks/ tests/ project_docs/ README.md .gitignore
git diff --cached --stat
git commit -m "Adapt pipeline to company Day 1-3 data"
git push -u origin company-data-update
```

If still empty, initial team lead can commit and then `git branch -M main` and `git push -u origin main`. Review the staged file list before pushing. If source files were already committed in an earlier repo version, .gitignore alone does not remove tracked files: stop and coordinate permissions/removal with team owner. Do not force-push or publish private data.

Each team member should pull main, create a branch (member1-bronze, member2-silver, member3-gold, member4-integration), commit their updated files, push the branch and open a PR. Merge after the local tests pass and cloud notebook run is verified.

Useful documentation: https://code.visualstudio.com/docs/sourcecontrol/overview ; https://learn.microsoft.com/en-us/azure/databricks/repos/git-operations-with-repos ; https://learn.microsoft.com/en-us/azure/databricks/volumes/volume-files ; https://learn.microsoft.com/en-us/azure/databricks/delta/merge .

## 9. Before calling the project complete

See project_docs/predeployment_validation.md for the requirement checklist, local tests, Databricks acceptance steps and known limitations. Company data and derived metrics must remain private unless sharing is authorized. Do not manufacture commit history; use real incremental commits for tested work and document any cloud failures/fixes.

## Interactive Analytics Dashboard

The project includes a read-only Streamlit dashboard connected
to the Gold and Control layers.

### Business Analytics
- Production and sales KPIs
- Revenue and discount analysis
- Quality coverage and first-pass yield
- Defects and rework analysis
- Production-to-sale lead time
- Cycle time and inventory aging proxy

### Pipeline Monitoring
- Day-over-day CDC reconciliation
- Source, Silver and Gold reconciliation
- Audit logs and replay monitoring
- Quarantined records
- Late-arriving dimensions and backfill evidence
- Cloud cleaning audit

### Run the Dashboard

```bash
pip install -r requirements-dashboard.txt
python -m streamlit run dashboard/app.py
```

The dashboard supports a local reference-data preview and
live Databricks connectivity.

For detailed configuration, see [Dashboard Guide](dashboard/README.md).

Original company datasets must be obtained through the
authorized private delivery channel.

Deployed on Azure Databricks, validated Day 1-3.

## End-to-End Architecture

```mermaid
flowchart TD
    A[Azure Storage - Source Data] --> B[Bronze Layer]
    B --> C[Silver Layer - Cleaning and CDC]
    C --> D[Gold Layer - Facts and Dimensions]
    C --> E[Control Tables]
    D --> F[Reconciliation]
    E --> F
    F --> E2[Audit and Success Evidence]
    D --> G[Databricks SQL Warehouse]
    E2 --> G
    G --> H[Streamlit Dashboard]
    H --> I[Business Analytics]
    H --> J[Pipeline Monitoring]
```
