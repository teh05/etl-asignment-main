-- =====================================================================
-- 04  Indexes for star-join performance
-- B-tree on every fact FK (created on the partitioned parent -> propagated to partitions)
-- BRIN on the partition date key: tiny, effective for date-ordered appends
-- =====================================================================
CREATE INDEX IF NOT EXISTS ix_fwo_product   ON dw.fact_work_order (product_key);
CREATE INDEX IF NOT EXISTS ix_fwo_scrap     ON dw.fact_work_order (scrap_reason_key);
CREATE INDEX IF NOT EXISTS ix_fwo_due       ON dw.fact_work_order (due_date_key);
CREATE INDEX IF NOT EXISTS brin_fwo_start   ON dw.fact_work_order USING brin (start_date_key);

CREATE INDEX IF NOT EXISTS ix_fpr_product   ON dw.fact_production_routing (product_key);
CREATE INDEX IF NOT EXISTS ix_fpr_location  ON dw.fact_production_routing (location_key);
CREATE INDEX IF NOT EXISTS brin_fpr_start   ON dw.fact_production_routing USING brin (start_date_key);

CREATE INDEX IF NOT EXISTS ix_fsh_product   ON dw.fact_shipment (product_key);
CREATE INDEX IF NOT EXISTS ix_fsh_customer  ON dw.fact_shipment (customer_key);
CREATE INDEX IF NOT EXISTS ix_fsh_territory ON dw.fact_shipment (territory_key);
CREATE INDEX IF NOT EXISTS ix_fsh_shipmeth  ON dw.fact_shipment (ship_method_key);
CREATE INDEX IF NOT EXISTS ix_fsh_export    ON dw.fact_shipment (is_export, is_service_part);
CREATE INDEX IF NOT EXISTS brin_fsh_order   ON dw.fact_shipment USING brin (order_date_key);

CREATE INDEX IF NOT EXISTS ix_fpo_product   ON dw.fact_purchase_order_line (product_key);
CREATE INDEX IF NOT EXISTS ix_fpo_vendor    ON dw.fact_purchase_order_line (vendor_key);
CREATE INDEX IF NOT EXISTS ix_fpo_shipmeth  ON dw.fact_purchase_order_line (ship_method_key);
CREATE INDEX IF NOT EXISTS brin_fpo_order   ON dw.fact_purchase_order_line USING brin (order_date_key);

CREATE INDEX IF NOT EXISTS ix_dim_product_cat ON dw.dim_product (product_category, product_subcategory);
CREATE INDEX IF NOT EXISTS ix_stg_process     ON stg.integrated_raw (process_type);
