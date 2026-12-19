# Requirement acceptance and cloud cleaning guide

## Acceptance matrix

| Requirement | Implemented by | Evidence / test |
|---|---|---|
| Day-over-day CDC reconciliation by source/load date | 02_silver.py, audit.py, 04_reports_and_checks.py, reconciliation.py | audit (attempts), cdc_reconciliation (canonical received, I/U/D, invalid, duplicate, quarantined, skipped, accounted), test_audit, test_reconciliation |
| Source completed VIN/order count vs Silver vs Gold | reconciliation.py | production_reconciliation records source_orders/source_vins, silver_orders/silver_vins, gold_orders/gold_vins, units/hours, status; negative missing-row test |
| Invoice-line counts + monetary totals by invoice date/currency | reconciliation.py | sales_reconciliation, full set of dates/currencies from all three layers; negative monetary test |
| Late-arriving dimensions | logic.py, 03_gold.py, backfill.py | reference-only file load, unresolved_fact_refs, dimension_backfills PLANNED→RESOLVED; actual CSV simulated late delivery test |
| Idempotency | logic.py, runtime.py, audit.py, 04_reports_and_checks.py | deterministic raw_id, business keys, source_seq, fingerprint, tombstones, record_hash, preserved timestamps, checkpoints, exception logs; replay Day 1/2/3 and reference data |
| Audit columns | audit.py + logic.py + runtime.py | audit dictionary in data_model.md; local test_audit |
| Data modeling | logic.py + 03_gold.py + documentation | exactly seven Gold tables; shared dimensions, key/FK checks, grain, Type 1 behavior |
| Cloud cleaning | cloud_clean.py + 02_silver.py + logic.py | PySpark expression-based normalization, cleaning_audit, typed validation, quarantine, local tests and optional Spark smoke test |

One quarantine row per invalid/duplicate raw_id retains original payload, source filename, first-ingested timestamp and reason. Quarantined = invalid + duplicate; it is a subtotal, not an extra term in the equation. The canonical equation for each source load is received = inserted + updated + deleted/cancelled + invalid + duplicate + skipped. Attempt logs use actual execution timestamps and replay shows skipped. Original source load date is based on first Bronze ingestion (UTC); company processing change_timestamp and invoice/production dates are different concepts.

## What cloud data cleaning actually does

1. Bronze preserves the raw CSV source files in a private Azure-backed Unity Catalog volume and stores raw_payload plus line metadata.
2. In Silver, PySpark creates a DataFrame from the Bronze Delta table, filters the selected batch and parses each supplied source's JSON payload with a source-specific schema.
3. Spark expressions normalize leading/trailing whitespace, convert blank strings to NULL, uppercase VIN, invoice/order IDs and reference/currency/operation codes. Raw_payload remains unchanged; normalized content is clean_payload. The Spark cleaning audit records count of raw rows, normalized rows and normalized fields. Structural CSV mistakes remain marked for rejection.
4. Python business-rule validation running inside Databricks converts typed dates, timestamps, integer units and Decimal(18,2) monetary amounts; validates mandatory keys, 17-character VIN, status, sign, date order, quality flags and net= gross-discount. It must not remove valid no-reference fact rows.
5. The per-key CDC state machine deduplicates, orders by timestamp, rejects conflicting updates with the same sequence and invalid data, writes one current Silver entity record, and quarantines invalid/duplicate copies. A DELETE creates a tombstone. Lower or same-event versions are skipped.
6. Gold resolves validated records against dimensions; no referenced dimension means UNKNOWN. This is not an invalid fact unless its required business key/data is itself invalid.
7. Gold MERGEs and produces evidence tables; the reports notebook reconstructs the valid source state from Bronze and checks it against actual Silver and Gold. Reports/checkpoints are marked successful only after source-to-target checks pass.

This small fixture uses Spark expressions for cloud text cleanup but collects the normalized records to the Databricks driver for the testable Python business-rule/CDC engine. It is not a fully distributed production-grade Spark CDC algorithm. In a large implementation, move those state operations into distributed Spark SQL/Delta processes. The raw source-to-Silver reconstruction uses the same documented validation rules, not a separate independent business implementation; fixed company expected-count tests and injected corruption tests provide independent sanity checks. A job must run sequentially with max concurrent runs=1. Multi-table Delta commits are not atomic as a set; use the success marker/report run status when deciding what to present.

## Controlled late-arriving dimension example

All actual company reference masters arrive Day 1. Day 2 and Day 3 do NOT require fake new references. Demonstrate the case separately in tests: temporarily remove one dealer reference from an in-memory baseline, preserve the Sales fact under UNKNOWN, then create a separate temporary dealer_master.csv late-reference file. The test applies the actual reference loader and proves backfill, unchanged counts/revenue, and replay stability.

In Databricks if an approved reference really arrives late:
- Finish Day 1 successfully, and do not edit already-landed input files.
- Create a new immutable volume folder such as ref_20261218090000. The suffix is the explicit UTC arrival/version time (YYYYMMDDHHMMSS). Include one or more supplied-format vehicle_master.csv, model_catalog.csv, plant_master.csv, dealer_master.csv or calendar.csv. Reference files only; fact CSVs are rejected in this mode. No fictional reference file is required for the company run.
- Use the same four notebook tasks, batch=ref_20261218090000. The reference row UPSERT is classified as insert or update. Earlier versions cannot overwrite newer ones.
- Silver stores the arriving reference. Gold computes the same stable dimension hash and updates existing affected fact foreign keys; counts/revenue are unchanged. PLANNED and then RESOLVED events record the old/new key and time. Remaining unresolved rows and quality-not-supplied rows remain visible. Run the reconciliation notebook. Replaying the reference batch produces no duplicate facts.
- Model-name backfill uses the Type 1 Dim_Vehicle join when model catalog arrives; the vehicle surrogate itself remains stable.

## Pre-deployment local run

```powershell
python tests/run_all.py
python -m compileall -q notebooks tests
```

This runs five local suites against unmodified company files:
- baseline/CDC/replay + actual expected KPI checks;
- immutable audit lineage and no timestamp changes on replay;
- positive and negative source/Silver/Gold reconciliation, including tampered counts and sales amount;
- actual temporary reference CSV, unresolved/backfill, unchanged KPI and replay;
- text cleanup, blank VIN, normalized duplicate, net amount constraint and original exception payload.

Optional Spark smoke test: python tests/test_spark_cleaning.py (requires PySpark + Java, or run in compatible Databricks workspace with company data volume accessible/adapt input path). In environments without PySpark it explicitly reports SKIP. The full cloud Delta execution has not been verified locally; do not equate local unit tests with deployment.

## Cloud acceptance run (after local tests pass)

Use a dedicated/clean catalog schema set. If the old notebook version already created tables, ask the admin for a new dedicated catalog or an approved schema migration; the runtime deliberately fails on schema mismatch rather than silently altering old tables. Do not drop unrelated tables. No cloud setup has been run by the author.

1. Set up and upload the untouched Day 1/2/3 company files to the approved private volume as documented.
2. Run 01_bronze → 02_silver → 03_gold → 04_reports_and_checks for Day 1, Day 2, Day 3.
3. Compare expected completed order counts 18→20→19; sales 13→14→15 and net INR 18,478,500→20,376,000→22,059,000. Day 3 README has an arithmetic discrepancy: actual data gives 15, not 14.
4. Inspect cdc_reconciliation (Day 2 production 2/1/0, sales 2/1/1; Day 3 production 0/2/1, sales 2/1/1). Check status PASS and no unexpected quarantine. Check production_reconciliation and sales_reconciliation have PASS and same totals in all three layers.
5. Replay Day 2 after Day 3. Expect zero new inserts/updates/deletes, skipped events in attempt audit, canonical original Day 2 counts unchanged, 19/15 business facts, same revenue and record_hash / updated_at. Source watermark cannot regress.
6. Confirm unresolved_fact_refs quality reason remains distinct from missing reference; full-population quality KPIs remain NULL if coverage incomplete. Use the separate unit test for backfill if company supplied no delayed master. Do not alter real company records to manufacture a demo.
7. Save cloud screenshots/query outputs in your private submission materials; only publish if authorized. All local tests passing is not a substitute for this actual run.

Example SQL queries are in cloud_checks.sql; set your approved catalog first.
