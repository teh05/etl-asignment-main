"""Pipeline steps shared by the Airflow DAG and the command line.

CLI (inside the Airflow container, or locally with AW_DW_URI set):
    python -m etl.pipeline                       # full or incremental, whatever is due
    python -m etl.pipeline --until "2025-01-01"  # demo: load history only up to a cut-off
"""
from __future__ import annotations

import argparse
import json

from etl import db, dq_checks, extract

DIMENSION_SQL = "transform/10_dimensions.sql"
FACT_SQL = {
    "fact_work_order": "transform/21_fact_work_order.sql",
    "fact_production_routing": "transform/22_fact_production_routing.sql",
    "fact_shipment": "transform/23_fact_shipment.sql",
    "fact_purchase_order_line": "transform/24_fact_purchase_order_line.sql",
}


def load_dimensions(batch_id: int) -> None:
    db.run_sql_file(DIMENSION_SQL, batch_id)


def load_fact(batch_id: int, fact: str) -> int:
    return db.run_sql_file(FACT_SQL[fact], batch_id)


def table_counts(batch_id: int) -> dict:
    out = {}
    with db.connect() as conn, conn.cursor() as cur:
        for fact in FACT_SQL:
            cur.execute(f"SELECT count(*) FROM dw.{fact} WHERE batch_id = %s", (batch_id,))
            out[fact] = cur.fetchone()[0]
        for dim in ("dim_product", "dim_vendor", "dim_location", "dim_scrap_reason",
                    "dim_ship_method", "dim_territory", "dim_customer", "dim_date"):
            cur.execute(f"SELECT count(*) FROM dw.{dim}")
            out[dim] = cur.fetchone()[0]
    return out


def finish(batch_id: int, ok: bool, error: str | None = None) -> None:
    db.update_batch(batch_id, status="SUCCESS" if ok else "FAILED",
                    rows_loaded=table_counts(batch_id), error_message=error,
                    finished_at=__import__("datetime").datetime.now())


def run(until: str | None = None) -> dict:
    info = extract.extract_to_staging(until)
    b = info["batch_id"]
    try:
        load_dimensions(b)
        for fact in FACT_SQL:
            load_fact(b, fact)
        info["dq"] = dq_checks.run_checks(b)
        finish(b, True)
    except Exception as exc:  # record failure in audit, then re-raise
        finish(b, False, str(exc)[:2000])
        raise
    info["rows_loaded"] = table_counts(b)
    return info


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--until", help="only extract rows with modified_date <= this timestamp")
    print(json.dumps(run(ap.parse_args().until), indent=2, default=str))
