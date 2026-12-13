"""EXTRACT: read the integrated flat file, apply the incremental watermark, land in stg.

Incremental strategy (Kimball & Caserta, 2004): high-water mark on `modified_date`.
The first run is FULL; later runs pick up only rows changed after the last successful batch.
`until` lets a demo split history into two loads (FULL up to a cut-off, then INCREMENTAL).
"""
from __future__ import annotations

import io

import pandas as pd

from etl import db

SOURCE_FILE = db.PROJECT_ROOT / "data" / "integrated" / "aw_manufacturing_ops_integrated.csv"


def extract_to_staging(until: str | None = None) -> dict:
    watermark = db.last_watermark()
    load_type = "INCREMENTAL" if watermark else "FULL"

    df = pd.read_csv(SOURCE_FILE, dtype=str, keep_default_na=False, na_values=[""])
    ts = pd.to_datetime(df["modified_date"])
    mask = pd.Series(True, index=df.index)
    if watermark:
        mask &= ts > pd.Timestamp(watermark)
    if until:
        mask &= ts <= pd.Timestamp(until)
    inc = df[mask]

    batch_id = db.start_batch(load_type, watermark)
    new_wm = ts[mask].max() if len(inc) else (pd.Timestamp(watermark) if watermark else None)
    inc = inc.assign(batch_id=batch_id)

    buf = io.StringIO()
    inc.to_csv(buf, index=False, header=False)
    buf.seek(0)
    cols = ",".join(inc.columns)
    with db.connect() as conn, conn.cursor() as cur:
        cur.execute("TRUNCATE stg.integrated_raw")           # stg holds the current increment only
        cur.copy_expert(f"COPY stg.integrated_raw ({cols}) FROM STDIN WITH (FORMAT csv)", buf)

    db.update_batch(batch_id, rows_extracted=len(inc),
                    watermark_to=new_wm.to_pydatetime() if new_wm is not None else None)
    return {"batch_id": batch_id, "load_type": load_type, "rows_extracted": len(inc),
            "watermark_from": watermark, "watermark_to": str(new_wm)}
