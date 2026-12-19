"""Read-only data access. No pipeline writes, no cross-user result cache."""
from contextlib import closing
from dataclasses import dataclass, field
import os
from pathlib import Path
import re

import pandas as pd
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
QUERY_DIR = ROOT / "project_docs" / "dashboard_queries"
BUSINESS = (
    "01_production_kpis", "02_sales_kpis", "03_production_breakdown",
    "04_sales_breakdown", "05_batch_progress", "15_operational_kpis",
)
MONITORING = (
    "06_latest_attempt_status", "07_cdc_operations",
    "08_latest_production_reconciliation", "09_latest_sales_reconciliation",
    "10_quarantine_summary", "11_audit_attempts", "12_reference_issues",
    "13_dimension_backfills", "14_cleaning_audit",
)
ALL_QUERIES = BUSINESS + MONITORING


@dataclass(frozen=True)
class ConnectionConfig:
    hostname: str
    http_path: str
    catalog: str
    auth_type: str = "oauth"
    token: str = field(default="", repr=False)


def get_config():
    load_dotenv(ROOT / "dashboard" / ".env", override=False)
    config = ConnectionConfig(
        os.getenv("DATABRICKS_SERVER_HOSTNAME", "").strip(),
        os.getenv("DATABRICKS_HTTP_PATH", "").strip(),
        os.getenv("DATABRICKS_CATALOG", "main").strip(),
        os.getenv("DATABRICKS_AUTH_TYPE", "oauth").strip().lower(),
        os.getenv("DATABRICKS_TOKEN", "").strip(),
    )
    if not re.fullmatch(r"[a-zA-Z0-9.-]+", config.hostname):
        raise ValueError("Set the warehouse server hostname without https://.")
    if not re.fullmatch(r"/sql/1\.0/warehouses/[A-Za-z0-9_-]+", config.http_path):
        raise ValueError("Set the SQL warehouse HTTP path.")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", config.catalog):
        raise ValueError("Use a simple catalog name (letters, numbers, underscores).")
    if config.auth_type not in ("oauth", "pat"):
        raise ValueError("Use oauth or pat authentication.")
    if config.auth_type == "pat" and not config.token:
        raise ValueError("PAT authentication requires DATABRICKS_TOKEN.")
    return config


def query_text(name, catalog="main", preview=False):
    if name not in ALL_QUERIES:
        raise ValueError("Unknown dashboard query.")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid catalog.")
    query = (QUERY_DIR / (name + ".sql")).read_text(encoding="utf-8")
    if preview:
        return query.replace("main.car_company_gold.", "gold.").replace(
            "main.car_company_control.", "control.")
    return query.replace("main.car_company_gold.", f"{catalog}.car_company_gold.").replace(
        "main.car_company_control.", f"{catalog}.car_company_control.")


def live_results(names):
    from databricks import sql

    config = get_config()
    auth = ({"auth_type": "databricks-oauth"} if config.auth_type == "oauth"
            else {"access_token": config.token})
    results = {}
    with sql.connect(server_hostname=config.hostname, http_path=config.http_path, **auth) as conn:
        with conn.cursor() as cursor:
            for name in names:
                cursor.execute(query_text(name, catalog=config.catalog))
                columns = [column[0] for column in cursor.description]
                results[name] = pd.DataFrame.from_records(
                    [tuple(row) for row in cursor.fetchall()], columns=columns
                )
    return results


def preview_results(names, replay=False):
    from local_preview import build_preview

    with closing(build_preview(replay=replay)) as connection:
        return {
            name: pd.read_sql_query(query_text(name, preview=True), connection)
            for name in names
        }
