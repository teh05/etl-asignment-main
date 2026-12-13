"""DATA QUALITY gate (Implementation Governance, TOGAF Phase G).

Each check returns the number of failing rows. CRITICAL failures fail the batch;
WARNING failures are logged to audit.dq_result for the report (Bab 2.1 / 3.2).
Dimensions follow the DAMA view of quality: completeness, uniqueness, validity,
consistency and integrity.
"""
from __future__ import annotations

from etl import db

# (check_name, target_object, severity, SQL returning failing-row count)
CHECKS = [
    ("uniqueness: duplicate record_id in staging", "stg.integrated_raw", "CRITICAL",
     "SELECT count(*) - count(DISTINCT record_id) FROM stg.integrated_raw"),
    ("completeness: staging rows without product", "stg.integrated_raw", "CRITICAL",
     "SELECT count(*) FROM stg.integrated_raw WHERE product_id IS NULL"),
    ("reconciliation: work orders staged vs loaded", "dw.fact_work_order", "CRITICAL",
     """SELECT abs((SELECT count(DISTINCT document_id) FROM stg.v_clean WHERE process_type='PRODUCTION')
             - (SELECT count(*) FROM dw.fact_work_order WHERE batch_id={b}))"""),
    ("reconciliation: routing rows staged vs loaded", "dw.fact_production_routing", "CRITICAL",
     """SELECT abs((SELECT count(*) FROM stg.v_clean WHERE process_type='PRODUCTION' AND line_no > 0)
             - (SELECT count(*) FROM dw.fact_production_routing WHERE batch_id={b}))"""),
    ("reconciliation: shipment lines staged vs loaded", "dw.fact_shipment", "CRITICAL",
     """SELECT abs((SELECT count(*) FROM stg.v_clean WHERE process_type='SHIPMENT')
             - (SELECT count(*) FROM dw.fact_shipment WHERE batch_id={b}))"""),
    ("reconciliation: PO lines staged vs loaded", "dw.fact_purchase_order_line", "CRITICAL",
     """SELECT abs((SELECT count(*) FROM stg.v_clean WHERE process_type='PURCHASING')
             - (SELECT count(*) FROM dw.fact_purchase_order_line WHERE batch_id={b}))"""),
    ("reconciliation: shipment amount staged vs loaded", "dw.fact_shipment", "CRITICAL",
     """SELECT CASE WHEN abs(coalesce((SELECT sum(line_amount) FROM stg.v_clean WHERE process_type='SHIPMENT'),0)
             - coalesce((SELECT sum(line_amount) FROM dw.fact_shipment WHERE batch_id={b}),0)) < 1
             THEN 0 ELSE 1 END"""),
    ("integrity: facts with unknown product", "dw.fact_*", "WARNING",
     """SELECT (SELECT count(*) FROM dw.fact_work_order WHERE batch_id={b} AND product_key=-1)
             + (SELECT count(*) FROM dw.fact_shipment WHERE batch_id={b} AND product_key=-1)
             + (SELECT count(*) FROM dw.fact_purchase_order_line WHERE batch_id={b} AND product_key=-1)"""),
    ("integrity: shipments with unknown territory", "dw.fact_shipment", "WARNING",
     "SELECT count(*) FROM dw.fact_shipment WHERE batch_id={b} AND territory_key=-1"),
    ("integrity: PO lines with unknown vendor", "dw.fact_purchase_order_line", "WARNING",
     "SELECT count(*) FROM dw.fact_purchase_order_line WHERE batch_id={b} AND vendor_key=-1"),
    ("validity: unknown (missing) dates in facts", "dw.fact_*", "WARNING",
     """SELECT (SELECT count(*) FROM dw.fact_work_order WHERE batch_id={b}
                AND 19000101 IN (start_date_key, due_date_key, end_date_key))
             + (SELECT count(*) FROM dw.fact_shipment WHERE batch_id={b}
                AND 19000101 IN (order_date_key, due_date_key, ship_date_key))"""),
    ("validity: received qty exceeds ordered qty", "dw.fact_purchase_order_line", "WARNING",
     "SELECT count(*) FROM dw.fact_purchase_order_line WHERE batch_id={b} AND received_qty > order_qty"),
    ("validity: rejected qty exceeds received qty", "dw.fact_purchase_order_line", "WARNING",
     "SELECT count(*) FROM dw.fact_purchase_order_line WHERE batch_id={b} AND rejected_qty > received_qty"),
    ("completeness: PO lines without vendor standard price", "dw.fact_purchase_order_line", "WARNING",
     "SELECT count(*) FROM dw.fact_purchase_order_line WHERE batch_id={b} AND vendor_standard_price IS NULL"),
    ("consistency: routing actual end before actual start", "dw.fact_production_routing", "WARNING",
     "SELECT count(*) FROM dw.fact_production_routing WHERE batch_id={b} AND actual_days < 0"),
    ("consistency: SCD2 more than one current row per key", "dw.dim_product/dim_vendor", "CRITICAL",
     """SELECT (SELECT count(*) FROM (SELECT product_id FROM dw.dim_product WHERE is_current
                GROUP BY product_id HAVING count(*) > 1) x)
             + (SELECT count(*) FROM (SELECT vendor_id FROM dw.dim_vendor WHERE is_current
                GROUP BY vendor_id HAVING count(*) > 1) y)"""),
]


def run_checks(batch_id: int) -> dict:
    results, critical_failures = [], []
    with db.connect() as conn, conn.cursor() as cur:
        for name, target, severity, sql in CHECKS:
            cur.execute(sql.format(b=int(batch_id)))
            failed = int(cur.fetchone()[0] or 0)
            passed = failed == 0
            cur.execute("""INSERT INTO audit.dq_result
                           (batch_id, check_name, target_object, severity, failed_rows, passed)
                           VALUES (%s, %s, %s, %s, %s, %s)""",
                        (batch_id, name, target, severity, failed, passed))
            results.append({"check": name, "severity": severity, "failed_rows": failed})
            if severity == "CRITICAL" and not passed:
                critical_failures.append(name)
    if critical_failures:
        raise RuntimeError(f"Critical data-quality checks failed: {critical_failures}")
    return {"checks": len(results), "warnings": [r for r in results if r["failed_rows"]]}
