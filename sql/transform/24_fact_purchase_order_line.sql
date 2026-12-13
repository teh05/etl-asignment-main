-- =====================================================================
-- TRANSFORM layer 3 + LOAD: facts (surrogate-key lookup, derived measures, upsert)
-- Upsert on the natural key makes every batch idempotent and incremental-safe.
-- Unknown members (-1 / 19000101) replace failed lookups so no fact row is dropped.
-- =====================================================================

-- BP3 fact_purchase_order_line (grain: PO line) ------------------------------------
INSERT INTO dw.fact_purchase_order_line AS f
SELECT c.document_id, c.line_no,
       coalesce(to_char(c.event_date, 'YYYYMMDD')::int, 19000101),
       coalesce(to_char(c.due_date, 'YYYYMMDD')::int, 19000101),
       coalesce(to_char(c.completion_date, 'YYYYMMDD')::int, 19000101),
       coalesce(p.product_key, -1), coalesce(v.vendor_key, -1), coalesce(sm.ship_method_key, -1),
       c.order_status, c.qty_ordered, c.qty_received, c.qty_scrapped_or_rejected, c.qty_good,
       c.unit_price, c.vendor_standard_price, c.line_amount,
       round((c.unit_price - c.vendor_standard_price) * c.qty_ordered, 4),
       round(coalesce(c.header_freight * c.line_amount / c.header_subtotal, 0), 4),
       (c.completion_date - c.event_date), c.vendor_avg_lead_time,
       (c.completion_date <= c.due_date),
       {{batch_id}}
FROM stg.v_clean c
LEFT JOIN dw.dim_product p      ON p.product_id = c.product_id AND p.is_current
LEFT JOIN dw.dim_vendor v       ON v.vendor_id = c.partner_id AND v.is_current
LEFT JOIN dw.dim_ship_method sm ON sm.ship_method = c.ship_method
WHERE c.process_type = 'PURCHASING'
ON CONFLICT (purchase_order_id, purchase_order_line_id, order_date_key) DO UPDATE SET
       due_date_key = EXCLUDED.due_date_key, ship_date_key = EXCLUDED.ship_date_key,
       product_key = EXCLUDED.product_key, vendor_key = EXCLUDED.vendor_key,
       ship_method_key = EXCLUDED.ship_method_key, order_status = EXCLUDED.order_status,
       order_qty = EXCLUDED.order_qty, received_qty = EXCLUDED.received_qty,
       rejected_qty = EXCLUDED.rejected_qty, stocked_qty = EXCLUDED.stocked_qty,
       unit_price = EXCLUDED.unit_price, vendor_standard_price = EXCLUDED.vendor_standard_price,
       line_amount = EXCLUDED.line_amount, price_variance_amount = EXCLUDED.price_variance_amount,
       freight_allocated = EXCLUDED.freight_allocated, lead_time_days = EXCLUDED.lead_time_days,
       vendor_avg_lead_time = EXCLUDED.vendor_avg_lead_time, is_on_time = EXCLUDED.is_on_time,
       batch_id = EXCLUDED.batch_id;
