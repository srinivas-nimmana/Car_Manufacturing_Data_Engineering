# ABC Motors dimensional data model

## Modeling decision

We use a star schema in Gold: exactly five conformed dimensions and two fact tables. Date and Vehicle are shared (conformed) between the production and sales stars, so both reports use the same dates and vehicle attributes. Each fact has a deliberately defined grain; do not join fact tables directly at non-unique VIN grain or double count.

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_PRODUCTION : completion_date_key
    DIM_DATE ||--o{ FACT_SALES : invoice_date_key
    DIM_VEHICLE ||--o{ FACT_PRODUCTION : vehicle_key
    DIM_VEHICLE ||--o{ FACT_SALES : vehicle_key
    DIM_PLANT ||--o{ FACT_PRODUCTION : plant_key
    DIM_DEFECT ||--o{ FACT_PRODUCTION : defect_key
    DIM_DEALER ||--o{ FACT_SALES : dealer_key
```

## Gold table dictionary

| Table | Grain and stable key | Main columns |
|---|---|---|
| Dim_Date | One calendar date; date_key YYYYMMDD | full_date, day, month, quarter, year, week, day_name |
| Dim_Vehicle | One VIN; vehicle_key = deterministic hash of VIN + entity namespace | vin, model_code, model_name, variant, fuel_type, model_year |
| Dim_Plant | One plant_code; plant_key = deterministic hash | plant_code, plant_name, city, state, country, capacity |
| Dim_Dealer | One dealer_code; dealer_key = deterministic hash | dealer_code, dealer_name, region, city, state |
| Dim_Defect | One defect code; defect_key = deterministic hash or special member | defect_code, defect_category, severity, defect_description |
| Fact_Production | One completed production order + VIN; composite business key (production_order_id, vin) | date_key, vehicle_key, plant_key, defect_key, units_produced, actual_hours, rework_hours, defect_count, first_pass_flag, inspected_flag, completion_date, actual_completion, cycle_hours |
| Fact_Sales | One active invoice line; composite business key (invoice_id, invoice_line_no), as explicitly specified by the company | date_key, vehicle_key, dealer_key, vin, units_sold, gross_amount, discount_amount, net_sales_amount, invoice_date, currency |

Both facts contain source_batch_id/source_raw_id. All seven Gold tables also contain source_refs, record_hash, created_at, updated_at and last_processed_batch_id. source_refs identifies direct source rows for vehicle/model, plant, dealer, calendar, and facts; generated calendar/defect members have no direct raw reference. It is not a substitute for Bronze history. The active fact business keys determine MERGE; the foreign keys resolve against stable surrogate keys. Unknown members are explicit `UNKNOWN`; No Defect is a separate `NO_DEFECT` member. Never interpret UNKNOWN inspection as zero defects.

Business keys originate in the source system. Surrogate dimension keys are stable namespaced hashes, not a random number generated per run. Date uses a deterministic integer date key. We validate uniqueness and referential integrity in reconciliation; do not claim a physical foreign-key enforcement constraint in Delta. The hash is truncated to 20 hex characters for this small fixture, and key uniqueness is verified.

This is a current-state (Type 1) design for dimension attributes, not SCD Type 2. A legitimate new reference update replaces attributes while keeping the same surrogate key. Original Bronze events and Silver provenance retain lineage, but there is no separate historical dimension version table. Gold deletion removes an inactive fact; Silver tombstones and Bronze preserve audit. Calendar includes all supplied dates; a valid additional fact date can be generated deterministically. Model catalog is flattened into Dim_Vehicle, not an eighth Gold table. Defect severity is NULL when unavailable. No separate quality inspection file was supplied. Silver facts remain at the supplied order/invoice grain.

## Bronze and Silver

- Bronze raw_events: one immutable file row, deterministic raw_id from batch + file + row number, raw_payload and payload_hash.
- Silver: vehicle, model, plant, dealer, calendar, production and sales as current typed entities. Each Silver entity's business key is the matching natural/composite source key. Per-key sequence + tombstone retain replay state.
- Gold: current desired snapshot MERGE, so completed orders and active invoice lines are published once. Full snapshot is deliberately safe for this small exercise, not a claim of scalable incremental recomputation.

## Control schema (outside Gold)

Control tables do not count toward the five dimensions/two facts:

| Table | Function |
|---|---|
| schema_notices | Extra input columns retained in Bronze |
| cleaning_audit | Spark normalization counts per execution/source |
| quarantine | Rejected original row and reason, first quarantine time |
| audit | Every Silver attempt's I/U/D, invalid, duplicate, skipped, quarantine counts |
| cdc_reconciliation | Canonical classified source counts, source file and first load date |
| production_reconciliation | Source reconstructed vs Silver vs Gold counts, VIN counts, units and hours |
| sales_reconciliation | Source vs Silver vs Gold counts, quantities and gross/discount/net by invoice date and currency |
| reconciliation_runs | PASS/FAIL plus reason, run and state-as-of batches |
| unresolved_fact_refs | Current missing references, natural keys and quality-not-supplied distinction |
| dimension_backfills | Planned/resolved UNKNOWN-to-known updates |
| watermarks | Latest observed per-source sequence (progress visibility) and last verification |
| successful_batches | First success and later verification time; retry/dependency prerequisite |

## Audit columns: what happens on insert, update and replay

| Layer | Column(s) | Purpose |
|---|---|---|
| Bronze | raw_id, batch_id, source, input_file, row_number | Identify the exact immutable source row |
| Bronze | raw_payload, payload_hash, ingested_at | Original record, SHA-256 content fingerprint, first UTC landing timestamp |
| Silver | raw_id, source_file, source_row_number, source_ingested_at, source_payload_hash, batch_id | Trace current record back to Bronze |
| Silver | source_seq, change_timestamp, op, is_deleted, fingerprint | Determine newer events, preserve deletes and reject duplicate/same-version conflicts |
| Silver | created_at, updated_at | First accepted load and most recent accepted change; preserved on replay |
| Gold facts | source_batch_id, source_raw_id | Fact event lineage |
| Gold all tables | source_refs, record_hash | Input lineage and deterministic business-content hash |
| Gold all tables | created_at, updated_at, last_processed_batch_id | Set on insert or actual changed content only; unchanged by a no-op replay |
| Control | run_id, run_ts, load_date, attempt_date, status and counts | Record each attempt separately from original load date and source change timestamp |

For a newer CDC event, Silver merges by business key and fingerprint. For Gold, conditional MERGE tests content hash, so unchanged rows are not updated just because the job ran again. created_at is preserved on update. A physical Gold delete does not erase the Silver tombstone or immutable Bronze source. The audit run logs intentionally accrue on replay; business facts and dimension rows do not duplicate. The watermark is not a global rejection rule: a valid late record for one key can be older than another key.
