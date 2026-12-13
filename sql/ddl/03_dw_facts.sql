-- =====================================================================
-- 03  Fact tables — declarative RANGE partitioning by year on the main date key
-- Partition key must be part of the PK in PostgreSQL, hence (natural key, date_key).
-- =====================================================================

-- BP1a  Production: one row per work order (quantity & schedule measures)
CREATE TABLE IF NOT EXISTS dw.fact_work_order (
    work_order_id       INTEGER  NOT NULL,                -- degenerate dimension
    start_date_key      INTEGER  NOT NULL REFERENCES dw.dim_date(date_key),
    due_date_key        INTEGER  NOT NULL REFERENCES dw.dim_date(date_key),
    end_date_key        INTEGER  NOT NULL REFERENCES dw.dim_date(date_key),
    product_key         INTEGER  NOT NULL REFERENCES dw.dim_product(product_key),
    scrap_reason_key    INTEGER  NOT NULL REFERENCES dw.dim_scrap_reason(scrap_reason_key),
    order_qty           INTEGER  NOT NULL CHECK (order_qty >= 0),
    stocked_qty         INTEGER  NOT NULL CHECK (stocked_qty >= 0),
    scrapped_qty        SMALLINT NOT NULL CHECK (scrapped_qty >= 0),
    production_days     SMALLINT NOT NULL,                -- end - start
    days_late           SMALLINT NOT NULL,                -- max(end - due, 0)
    is_on_time          BOOLEAN  NOT NULL,
    routing_steps       SMALLINT NOT NULL,
    batch_id            BIGINT   NOT NULL,
    PRIMARY KEY (work_order_id, start_date_key)
) PARTITION BY RANGE (start_date_key);

-- BP1b  Production: one row per work order x routing operation (cost & hours)
CREATE TABLE IF NOT EXISTS dw.fact_production_routing (
    work_order_id           INTEGER  NOT NULL,
    operation_sequence      SMALLINT NOT NULL,
    start_date_key          INTEGER  NOT NULL REFERENCES dw.dim_date(date_key), -- WO start (partition)
    sched_start_date_key    INTEGER  NOT NULL REFERENCES dw.dim_date(date_key),
    sched_end_date_key      INTEGER  NOT NULL REFERENCES dw.dim_date(date_key),
    actual_start_date_key   INTEGER  NOT NULL REFERENCES dw.dim_date(date_key),
    actual_end_date_key     INTEGER  NOT NULL REFERENCES dw.dim_date(date_key),
    product_key             INTEGER  NOT NULL REFERENCES dw.dim_product(product_key),
    location_key            INTEGER  NOT NULL REFERENCES dw.dim_location(location_key),
    planned_cost            NUMERIC(19,4) NOT NULL,
    actual_cost             NUMERIC(19,4) NOT NULL,
    cost_variance           NUMERIC(19,4) NOT NULL,       -- actual - planned
    actual_resource_hrs     NUMERIC(9,4)  NOT NULL,
    scheduled_days          SMALLINT NOT NULL,
    actual_days             SMALLINT NOT NULL,
    schedule_slip_days      SMALLINT NOT NULL,            -- actual_end - scheduled_end
    batch_id                BIGINT   NOT NULL,
    PRIMARY KEY (work_order_id, operation_sequence, start_date_key)
) PARTITION BY RANGE (start_date_key);

-- BP2  Logistics: one row per sales-order line shipped (export & domestic, flagged)
CREATE TABLE IF NOT EXISTS dw.fact_shipment (
    sales_order_id          INTEGER  NOT NULL,            -- degenerate
    sales_order_line_id     INTEGER  NOT NULL,
    order_date_key          INTEGER  NOT NULL REFERENCES dw.dim_date(date_key),
    due_date_key            INTEGER  NOT NULL REFERENCES dw.dim_date(date_key),
    ship_date_key           INTEGER  NOT NULL REFERENCES dw.dim_date(date_key),
    product_key             INTEGER  NOT NULL REFERENCES dw.dim_product(product_key),
    customer_key            INTEGER  NOT NULL REFERENCES dw.dim_customer(customer_key),
    territory_key           INTEGER  NOT NULL REFERENCES dw.dim_territory(territory_key),
    ship_method_key         INTEGER  NOT NULL REFERENCES dw.dim_ship_method(ship_method_key),
    is_export               BOOLEAN  NOT NULL,
    is_service_part         BOOLEAN  NOT NULL,
    is_online_order         BOOLEAN  NOT NULL,
    order_qty               SMALLINT NOT NULL CHECK (order_qty > 0),
    unit_price              NUMERIC(19,4) NOT NULL,
    unit_price_discount     NUMERIC(19,4) NOT NULL,
    line_amount             NUMERIC(19,4) NOT NULL,
    freight_allocated       NUMERIC(19,4) NOT NULL,       -- header freight x line share
    lead_time_days          SMALLINT NOT NULL,            -- ship - order
    days_before_due         SMALLINT NOT NULL,            -- due - ship
    is_on_time              BOOLEAN  NOT NULL,
    batch_id                BIGINT   NOT NULL,
    PRIMARY KEY (sales_order_id, sales_order_line_id, order_date_key)
) PARTITION BY RANGE (order_date_key);

-- BP3  Supply chain: one row per purchase-order line
CREATE TABLE IF NOT EXISTS dw.fact_purchase_order_line (
    purchase_order_id       INTEGER  NOT NULL,            -- degenerate
    purchase_order_line_id  INTEGER  NOT NULL,
    order_date_key          INTEGER  NOT NULL REFERENCES dw.dim_date(date_key),
    due_date_key            INTEGER  NOT NULL REFERENCES dw.dim_date(date_key),
    ship_date_key           INTEGER  NOT NULL REFERENCES dw.dim_date(date_key),
    product_key             INTEGER  NOT NULL REFERENCES dw.dim_product(product_key),
    vendor_key              INTEGER  NOT NULL REFERENCES dw.dim_vendor(vendor_key),
    ship_method_key         INTEGER  NOT NULL REFERENCES dw.dim_ship_method(ship_method_key),
    order_status            VARCHAR(12) NOT NULL,
    order_qty               SMALLINT NOT NULL CHECK (order_qty > 0),
    received_qty            NUMERIC(8,2) NOT NULL,
    rejected_qty            NUMERIC(8,2) NOT NULL,
    stocked_qty             NUMERIC(9,2) NOT NULL,
    unit_price              NUMERIC(19,4) NOT NULL,
    vendor_standard_price   NUMERIC(19,4),                 -- NULL when no price agreement
    line_amount             NUMERIC(19,4) NOT NULL,
    price_variance_amount   NUMERIC(19,4),                 -- (unit - standard) x qty
    freight_allocated       NUMERIC(19,4) NOT NULL,
    lead_time_days          SMALLINT NOT NULL,             -- ship - order
    vendor_avg_lead_time    SMALLINT,
    is_on_time              BOOLEAN  NOT NULL,             -- ship <= due
    batch_id                BIGINT   NOT NULL,
    PRIMARY KEY (purchase_order_id, purchase_order_line_id, order_date_key)
) PARTITION BY RANGE (order_date_key);

-- Yearly partitions 2022-2026 + DEFAULT (catches unknown 19000101 / out-of-range)
DO $$
DECLARE t TEXT; y INT;
BEGIN
  FOREACH t IN ARRAY ARRAY['fact_work_order','fact_production_routing','fact_shipment',
                           'fact_purchase_order_line'] LOOP
    FOR y IN 2022..2026 LOOP
      EXECUTE format('CREATE TABLE IF NOT EXISTS dw.%I PARTITION OF dw.%I FOR VALUES FROM (%s) TO (%s)',
                     t || '_y' || y, t, y * 10000 + 101, (y + 1) * 10000 + 101);
    END LOOP;
    EXECUTE format('CREATE TABLE IF NOT EXISTS dw.%I PARTITION OF dw.%I DEFAULT', t || '_default', t);
  END LOOP;
END $$;
