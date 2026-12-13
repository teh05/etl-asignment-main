"""Database helpers: connection, SQL-file execution, ETL batch audit log."""
from __future__ import annotations

import json
import os
from contextlib import contextmanager
from pathlib import Path

import psycopg2

PROJECT_ROOT = Path(os.environ.get("AW_PROJECT_ROOT", Path(__file__).resolve().parents[1]))
SQL_DIR = PROJECT_ROOT / "sql"
DW_URI = os.environ.get("AW_DW_URI", "postgresql://dw:dw@localhost:5432/aw_dw")
PIPELINE_NAME = "aw_dw_pipeline"


@contextmanager
def connect():
    conn = psycopg2.connect(DW_URI)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def run_sql_file(rel_path: str, batch_id: int) -> int:
    """Execute a transform SQL file; `{{batch_id}}` is substituted with the integer batch id.
    Returns the row count of the last statement."""
    sql = (SQL_DIR / rel_path).read_text(encoding="utf-8").replace("{{batch_id}}", str(int(batch_id)))
    with connect() as conn, conn.cursor() as cur:
        cur.execute(sql)
        return cur.rowcount


def last_watermark() -> str | None:
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""SELECT max(watermark_to) FROM audit.etl_batch
                       WHERE pipeline_name = %s AND status = 'SUCCESS'""", (PIPELINE_NAME,))
        wm = cur.fetchone()[0]
        return wm.isoformat(sep=" ") if wm else None


def start_batch(load_type: str, watermark_from: str | None) -> int:
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""INSERT INTO audit.etl_batch (pipeline_name, load_type, watermark_from)
                       VALUES (%s, %s, %s) RETURNING batch_id""",
                    (PIPELINE_NAME, load_type, watermark_from))
        return cur.fetchone()[0]


def update_batch(batch_id: int, **fields) -> None:
    if "rows_loaded" in fields and not isinstance(fields["rows_loaded"], str):
        fields["rows_loaded"] = json.dumps(fields["rows_loaded"])
    cols = ", ".join(f"{k} = %({k})s" for k in fields)
    with connect() as conn, conn.cursor() as cur:
        cur.execute(f"UPDATE audit.etl_batch SET {cols} WHERE batch_id = %(batch_id)s",
                    {**fields, "batch_id": batch_id})
