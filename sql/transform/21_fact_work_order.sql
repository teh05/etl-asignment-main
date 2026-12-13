-- =====================================================================
-- TRANSFORM layer 3 + LOAD: facts (surrogate-key lookup, derived measures, upsert)
-- Upsert on the natural key makes every batch idempotent and incremental-safe.
-- Unknown members (-1 / 19000101) replace failed lookups so no fact row is dropped.
-- =====================================================================

-- BP1a fact_work_order (grain: 1 work order) --------------------------------------
INSERT INTO dw.fact_work_order AS f
SELECT w.document_id,
       coalesce(to_char(w.event_date, 'YYYYMMDD')::int, 19000101),
       coalesce(to_char(w.due_date, 'YYYYMMDD')::int, 19000101),
       coalesce(to_char(w.completion_date, 'YYYYMMDD')::int, 19000101),
       coalesce(p.product_key, -1),
       coalesce(sr.scrap_reason_key, -1),
       w.qty_ordered, w.qty_good, w.qty_scrapped_or_rejected,
       (w.completion_date - w.event_date),
       greatest(w.completion_date - w.due_date, 0),
       (w.completion_date <= w.due_date),
       w.routing_steps,
       {{batch_id}}
FROM (SELECT DISTINCT ON (document_id) c.*,
             count(*) FILTER (WHERE line_no > 0) OVER (PARTITION BY document_id) AS routing_steps
      FROM stg.v_clean c WHERE process_type = 'PRODUCTION'
      ORDER BY document_id, line_no) w
LEFT JOIN dw.dim_product p       ON p.product_id = w.product_id AND p.is_current
LEFT JOIN dw.dim_scrap_reason sr ON sr.scrap_reason = w.scrap_reason
ON CONFLICT (work_order_id, start_date_key) DO UPDATE SET
       due_date_key = EXCLUDED.due_date_key, end_date_key = EXCLUDED.end_date_key,
       product_key = EXCLUDED.product_key, scrap_reason_key = EXCLUDED.scrap_reason_key,
       order_qty = EXCLUDED.order_qty, stocked_qty = EXCLUDED.stocked_qty,
       scrapped_qty = EXCLUDED.scrapped_qty, production_days = EXCLUDED.production_days,
       days_late = EXCLUDED.days_late, is_on_time = EXCLUDED.is_on_time,
       routing_steps = EXCLUDED.routing_steps, batch_id = EXCLUDED.batch_id;

