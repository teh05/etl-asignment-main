-- =====================================================================
-- 01  Schemas, audit layer, staging layer
-- Runs automatically on first start of dw-postgres (docker-entrypoint-initdb.d)
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS stg;    -- raw landing, all TEXT, as-is from source
CREATE SCHEMA IF NOT EXISTS dw;     -- dimensional star schema (Kimball)
CREATE SCHEMA IF NOT EXISTS audit;  -- ETL batch log, watermark, data-quality results

-- ---------------------------------------------------------------- audit
CREATE TABLE IF NOT EXISTS audit.etl_batch (
    batch_id        BIGSERIAL PRIMARY KEY,
    pipeline_name   VARCHAR(100) NOT NULL,
    load_type       VARCHAR(12)  NOT NULL CHECK (load_type IN ('FULL','INCREMENTAL')),
    status          VARCHAR(12)  NOT NULL DEFAULT 'RUNNING'
                    CHECK (status IN ('RUNNING','SUCCESS','FAILED')),
    watermark_from  TIMESTAMP,
    watermark_to    TIMESTAMP,
    rows_extracted  INTEGER,
    rows_loaded     JSONB,                 -- rows per target table
    started_at      TIMESTAMP NOT NULL DEFAULT now(),
    finished_at     TIMESTAMP,
    error_message   TEXT
);

CREATE TABLE IF NOT EXISTS audit.dq_result (
    dq_id           BIGSERIAL PRIMARY KEY,
    batch_id        BIGINT NOT NULL REFERENCES audit.etl_batch(batch_id),
    check_name      VARCHAR(120) NOT NULL,
    target_object   VARCHAR(120) NOT NULL,
    severity        VARCHAR(8)   NOT NULL CHECK (severity IN ('CRITICAL','WARNING')),
    failed_rows     BIGINT       NOT NULL,
    passed          BOOLEAN      NOT NULL,
    checked_at      TIMESTAMP    NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------- staging
-- One wide landing table mirroring the integrated dataset (50 source columns).
CREATE TABLE IF NOT EXISTS stg.integrated_raw (
    record_id TEXT, process_type TEXT, document_id TEXT, line_no TEXT, product_id TEXT,
    event_date TEXT, due_date TEXT, completion_date TEXT, partner_type TEXT, work_center TEXT,
    qty_ordered TEXT, qty_good TEXT, qty_scrapped_or_rejected TEXT, scrap_reason TEXT,
    scheduled_start TEXT, scheduled_end TEXT, actual_start TEXT, actual_end TEXT,
    actual_resource_hrs TEXT, planned_cost TEXT, actual_cost TEXT, modified_date TEXT,
    partner_id TEXT, territory TEXT, country_code TEXT, territory_group TEXT, ship_method TEXT,
    order_status TEXT, online_order_flag TEXT, unit_price TEXT, unit_price_discount TEXT,
    line_amount TEXT, header_freight TEXT, header_subtotal TEXT, carrier_tracking_number TEXT,
    partner_name TEXT, vendor_credit_rating TEXT, vendor_preferred_flag TEXT,
    vendor_avg_lead_time_days TEXT, vendor_standard_price TEXT, qty_received TEXT,
    product_number TEXT, product_name TEXT, make_flag TEXT, standard_cost TEXT, list_price TEXT,
    product_subcategory TEXT, product_category TEXT, is_export TEXT, is_service_part TEXT,
    -- lineage
    batch_id   BIGINT,
    loaded_at  TIMESTAMP DEFAULT now()
);
