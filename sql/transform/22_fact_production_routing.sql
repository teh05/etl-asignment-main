-- =====================================================================
-- TRANSFORM layer 3 + LOAD: facts (surrogate-key lookup, derived measures, upsert)
-- Upsert on the natural key makes every batch idempotent and incremental-safe.
-- Unknown members (-1 / 19000101) replace failed lookups so no fact row is dropped.
-- =====================================================================

-- BP1b fact_production_routing (grain: work order x operation) ---------------------
INSERT INTO dw.fact_production_routing AS f
SELECT c.document_id, c.line_no,
       coalesce(to_char(c.event_date, 'YYYYMMDD')::int, 19000101),
       coalesce(to_char(c.scheduled_start, 'YYYYMMDD')::int, 19000101),
       coalesce(to_char(c.scheduled_end, 'YYYYMMDD')::int, 19000101),
       coalesce(to_char(c.actual_start, 'YYYYMMDD')::int, 19000101),
       coalesce(to_char(c.actual_end, 'YYYYMMDD')::int, 19000101),
       coalesce(p.product_key, -1), coalesce(l.location_key, -1),
       c.planned_cost, c.actual_cost, c.actual_cost - c.planned_cost, c.actual_resource_hrs,
       (c.scheduled_end - c.scheduled_start), coalesce(c.actual_end - c.actual_start, 0),
       coalesce(c.actual_end - c.scheduled_end, 0),
       {{batch_id}}
FROM stg.v_clean c
LEFT JOIN dw.dim_product p  ON p.product_id = c.product_id AND p.is_current
LEFT JOIN dw.dim_location l ON l.work_center = c.work_center
WHERE c.process_type = 'PRODUCTION' AND c.line_no > 0
ON CONFLICT (work_order_id, operation_sequence, start_date_key) DO UPDATE SET
       sched_start_date_key = EXCLUDED.sched_start_date_key, sched_end_date_key = EXCLUDED.sched_end_date_key,
       actual_start_date_key = EXCLUDED.actual_start_date_key, actual_end_date_key = EXCLUDED.actual_end_date_key,
       product_key = EXCLUDED.product_key, location_key = EXCLUDED.location_key,
       planned_cost = EXCLUDED.planned_cost, actual_cost = EXCLUDED.actual_cost,
       cost_variance = EXCLUDED.cost_variance, actual_resource_hrs = EXCLUDED.actual_resource_hrs,
       scheduled_days = EXCLUDED.scheduled_days, actual_days = EXCLUDED.actual_days,
       schedule_slip_days = EXCLUDED.schedule_slip_days, batch_id = EXCLUDED.batch_id;

