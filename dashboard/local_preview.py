"""Build an in-memory preview from the existing reference-data pipeline.

This is a local reconstruction, NOT a Spark run or independent validation of cloud
state. Monetary values are converted to SQLite REAL for preview display only.
"""
from datetime import date, datetime
from decimal import Decimal
import sqlite3
import sys

from data_access import ROOT


def value(v):
    if isinstance(v, (date, datetime)):
        return v.isoformat()
    if isinstance(v, Decimal):
        return float(v)
    return v


def build_preview(replay=False):
    sys.path.insert(0, str(ROOT / "notebooks"))
    from logic import (ENTITY, GOLD, load_raw, apply_batch, make_gold, fields,
                       ERROR_SCHEMA, AUDIT_SCHEMA, batch_order)
    from reconciliation import (evidence, canonical_cdc, CDC_SCHEMA,
                                PRODUCTION_SCHEMA, SALES_SCHEMA, RUN_SCHEMA)
    from backfill import unresolved_references, UNKNOWN_SCHEMA, BACKFILL_SCHEMA
    from audit import audit_rows

    for batch in ("day1", "day2", "day3"):
        if not (ROOT / "data" / batch).is_dir():
            raise FileNotFoundError("Reference folders data/day1, data/day2 and data/day3 are required.")
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("ATTACH DATABASE ':memory:' AS gold")
        conn.execute("ATTACH DATABASE ':memory:' AS control")
        conn.create_function("TRY_DIVIDE", 2, lambda x, y: None if x is None or y in (None, 0) else x/y)

        def datediff(end, start):
            if end is None or start is None:
                return None
            return (date.fromisoformat(str(end)[:10]) - date.fromisoformat(str(start)[:10])).days

        conn.create_function("DATEDIFF", 2, datediff)

        def create(schema, name, definition):
            columns = fields(definition)
            types = []
            for col, typ in columns:
                t = ("INTEGER" if typ in ("INT", "LONG", "BOOLEAN") else "REAL"
                     if typ.startswith(("DECIMAL", "DOUBLE")) else "TEXT")
                types.append(f'"{col}" {t}')
            conn.execute(f'CREATE TABLE {schema}."{name}" ({", ".join(types)})')
            return [col for col, _ in columns]

        def put(schema, name, cols, rows):
            placeholders = ",".join("?" for _ in cols)
            conn.executemany(
                f'INSERT INTO {schema}."{name}" VALUES ({placeholders})',
                [[value(row.get(col)) for col in cols] for row in rows]
            )

        defs = {
            "audit": AUDIT_SCHEMA, "quarantine": ERROR_SCHEMA,
            "cdc_reconciliation": CDC_SCHEMA,
            "production_reconciliation": PRODUCTION_SCHEMA,
            "sales_reconciliation": SALES_SCHEMA, "reconciliation_runs": RUN_SCHEMA,
            "unresolved_fact_refs": UNKNOWN_SCHEMA,
            "dimension_backfills": BACKFILL_SCHEMA,
            "cleaning_audit": "run_id STRING, batch_id STRING, source STRING, attempt_ts TIMESTAMP, raw_records LONG, normalized_records LONG, normalized_fields LONG",
            "successful_batches": "batch_id STRING, first_completed_at TIMESTAMP, last_verified_at TIMESTAMP, last_run_id STRING, status STRING",
        }
        control = {name: create("control", name, definition) for name, definition in defs.items()}
        goldcols = {name: create("gold", name, definition) for name, (_, definition) in GOLD.items()}

        def add(name, rows):
            put("control", name, control[name], rows)

        state = {s: [] for s in ENTITY}
        success, canonical, raw_by_batch, quarantine = {}, {}, {}, {}
        batches = ["day1", "day2", "day3"] + (["day2"] if replay else [])
        for i, batch in enumerate(batches, 1):
            # Explicitly simulated ingestion/attempt dates, not real cloud timestamps.
            now = datetime(2026, 1, i, 9)
            if batch not in raw_by_batch:
                raw_by_batch[batch] = load_raw(ROOT / "data" / batch, batch, now)
            raw = raw_by_batch[batch]
            state, _, errors, counts = apply_batch(raw, state, now)
            for err in errors:
                quarantine[err["raw_id"]] = err
            run = f"preview-run-{i}"
            gold = make_gold(state)
            as_of = ",".join(batch_order(set(success) | {batch}))
            p, s, problems = evidence(state, state, gold, run, batch, as_of, now)
            status = "FAIL" if problems else "PASS"
            add("production_reconciliation", [p])
            add("sales_reconciliation", s)
            add("reconciliation_runs", [dict(
                run_id=run, requested_batch=batch, state_as_of=as_of, checked_at=now,
                status=status, details="; ".join(problems) if problems else "Local checks passed",
            )])
            add("audit", audit_rows(raw, counts, run, now))
            if batch not in canonical:
                canonical[batch] = canonical_cdc(raw, counts, now)
            if problems:
                raise RuntimeError("Reference reconstruction failed local checks.")
            success[batch] = dict(
                batch_id=batch, first_completed_at=success.get(batch, {}).get("first_completed_at", now),
                last_verified_at=now, last_run_id=run, status="SUCCESS",
            )
        for table, records in gold.items():
            put("gold", table, goldcols[table], records)
        for rows in canonical.values():
            add("cdc_reconciliation", rows)
        add("quarantine", quarantine.values())
        add("successful_batches", success.values())
        add("unresolved_fact_refs", unresolved_references(gold, state, now))
        # No made-up cloud cleaning or backfill history in preview.
        conn.commit()
        return conn
    except BaseException:
        conn.close()
        raise
