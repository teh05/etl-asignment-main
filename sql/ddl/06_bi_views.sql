-- =====================================================================
-- 06  Presentation layer for Power BI (schema bi)
-- Thin views over dw: hide ETL lineage columns, add sort/label helpers.
-- Power BI imports ONLY from bi.* so the DW can evolve without breaking the report.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS bi;

CREATE OR REPLACE VIEW bi.dim_date AS
SELECT date_key, full_date, day_of_month, day_name, day_of_week, is_weekend, week_of_year,
       month_num, left(month_name, 3) AS month_short, month_name, year_month,
       quarter_num, year_quarter, year_num,
       date_trunc('month', full_date)::date AS month_start   -- continuous monthly axis in Power BI
FROM dw.dim_date
WHERE full_date BETWEEN '2022-01-01' AND '2025-12-31';  -- data range; DQ confirms no fact key outside it

CREATE OR REPLACE VIEW bi.dim_product AS
SELECT product_key, product_id, product_number, product_name, product_subcategory,
       product_category, make_or_buy, is_service_part,
       CASE WHEN is_service_part THEN 'Service part' ELSE 'Non service part' END AS service_part_label,
       standard_cost, list_price, is_current, valid_from, valid_to
FROM dw.dim_product;

CREATE OR REPLACE VIEW bi.dim_vendor AS
SELECT vendor_key, vendor_id, vendor_name, credit_rating, credit_rating_desc, is_preferred,
       CASE WHEN is_preferred THEN 'Preferred' ELSE 'Non preferred' END AS preferred_label,
       is_current, valid_from, valid_to
FROM dw.dim_vendor;

CREATE OR REPLACE VIEW bi.dim_location     AS SELECT location_key, work_center FROM dw.dim_location;
CREATE OR REPLACE VIEW bi.dim_scrap_reason AS SELECT scrap_reason_key, scrap_reason, has_scrap FROM dw.dim_scrap_reason;
CREATE OR REPLACE VIEW bi.dim_ship_method  AS SELECT ship_method_key, ship_method, transport_mode FROM dw.dim_ship_method;
CREATE OR REPLACE VIEW bi.dim_territory    AS
SELECT territory_key, territory_name, country_code, country_name, territory_group, is_export,
       CASE WHEN is_export THEN 'Export' ELSE 'Domestic (US)' END AS market_label
FROM dw.dim_territory;
CREATE OR REPLACE VIEW bi.dim_customer     AS SELECT customer_key, customer_id, customer_label FROM dw.dim_customer;

CREATE OR REPLACE VIEW bi.fact_work_order AS
SELECT work_order_id, start_date_key, due_date_key, end_date_key, product_key, scrap_reason_key,
       order_qty, stocked_qty, scrapped_qty, production_days, days_late, is_on_time, routing_steps
FROM dw.fact_work_order;

CREATE OR REPLACE VIEW bi.fact_production_routing AS
SELECT work_order_id, operation_sequence, start_date_key, sched_end_date_key, actual_end_date_key,
       product_key, location_key, planned_cost, actual_cost, cost_variance, actual_resource_hrs,
       scheduled_days, actual_days, schedule_slip_days
FROM dw.fact_production_routing;

CREATE OR REPLACE VIEW bi.fact_shipment AS
SELECT sales_order_id, sales_order_line_id, order_date_key, due_date_key, ship_date_key,
       product_key, customer_key, territory_key, ship_method_key, is_export, is_service_part,
       is_online_order, order_qty, unit_price, unit_price_discount, line_amount,
       freight_allocated, lead_time_days, days_before_due, is_on_time
FROM dw.fact_shipment;

CREATE OR REPLACE VIEW bi.fact_purchase_order_line AS
SELECT purchase_order_id, purchase_order_line_id, order_date_key, due_date_key, ship_date_key,
       product_key, vendor_key, ship_method_key, order_status, order_qty, received_qty,
       rejected_qty, stocked_qty, unit_price, vendor_standard_price, line_amount,
       price_variance_amount, freight_allocated, lead_time_days, vendor_avg_lead_time, is_on_time
FROM dw.fact_purchase_order_line;
