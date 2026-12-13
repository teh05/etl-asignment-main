-- =====================================================================
-- TRANSFORM layer 3 + LOAD: facts (surrogate-key lookup, derived measures, upsert)
-- Upsert on the natural key makes every batch idempotent and incremental-safe.
-- Unknown members (-1 / 19000101) replace failed lookups so no fact row is dropped.
-- =====================================================================

-- BP2 fact_shipment (grain: sales-order line) ---------------------------------------
INSERT INTO dw.fact_shipment AS f
SELECT c.document_id, c.line_no,
       coalesce(to_char(c.event_date, 'YYYYMMDD')::int, 19000101),
       coalesce(to_char(c.due_date, 'YYYYMMDD')::int, 19000101),
       coalesce(to_char(c.completion_date, 'YYYYMMDD')::int, 19000101),
       coalesce(p.product_key, -1), coalesce(cu.customer_key, -1),
       coalesce(t.territory_key, -1), coalesce(sm.ship_method_key, -1),
       coalesce(c.is_export, FALSE), coalesce(c.is_service_part, FALSE), c.is_online_order,
       c.qty_ordered, c.unit_price, c.unit_price_discount, c.line_amount,
       round(coalesce(c.header_freight * c.line_amount / c.header_subtotal, 0), 4),
       (c.completion_date - c.event_date), (c.due_date - c.completion_date),
       (c.completion_date <= c.due_date),
       {{batch_id}}
FROM stg.v_clean c
LEFT JOIN dw.dim_product p      ON p.product_id = c.product_id AND p.is_current
LEFT JOIN dw.dim_customer cu    ON cu.customer_id = c.partner_id
LEFT JOIN dw.dim_territory t    ON t.territory_name = c.territory
LEFT JOIN dw.dim_ship_method sm ON sm.ship_method = c.ship_method
WHERE c.process_type = 'SHIPMENT'
ON CONFLICT (sales_order_id, sales_order_line_id, order_date_key) DO UPDATE SET
       due_date_key = EXCLUDED.due_date_key, ship_date_key = EXCLUDED.ship_date_key,
       product_key = EXCLUDED.product_key, customer_key = EXCLUDED.customer_key,
       territory_key = EXCLUDED.territory_key, ship_method_key = EXCLUDED.ship_method_key,
       is_export = EXCLUDED.is_export, is_service_part = EXCLUDED.is_service_part,
       is_online_order = EXCLUDED.is_online_order, order_qty = EXCLUDED.order_qty,
       unit_price = EXCLUDED.unit_price, unit_price_discount = EXCLUDED.unit_price_discount,
       line_amount = EXCLUDED.line_amount, freight_allocated = EXCLUDED.freight_allocated,
       lead_time_days = EXCLUDED.lead_time_days, days_before_due = EXCLUDED.days_before_due,
       is_on_time = EXCLUDED.is_on_time, batch_id = EXCLUDED.batch_id;

