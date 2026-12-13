-- =====================================================================
-- 05  TRANSFORM layer 1: cleansing & formatting view over the staging table
--     T1 type casting (TEXT -> DATE/NUMERIC/INT/BOOLEAN)
--     T2 trimming / standardising text, upper-case codes
--     T3 NULL handling: missing category -> 'Subassembly (In-house)' / 'Raw Material'
--     T4 decoding codes (PO status, credit rating, flags)
--     T5 derived attributes (transport mode, country name, make/buy, service part)
-- =====================================================================
CREATE OR REPLACE VIEW stg.v_clean AS
SELECT
    r.record_id,
    upper(trim(r.process_type))                                   AS process_type,
    r.document_id::int                                            AS document_id,
    nullif(r.line_no, '')::numeric::int                           AS line_no,
    r.product_id::int                                             AS product_id,
    r.event_date::timestamp::date                                 AS event_date,
    r.due_date::timestamp::date                                   AS due_date,
    r.completion_date::timestamp::date                            AS completion_date,
    trim(r.work_center)                                           AS work_center,
    r.qty_ordered::numeric                                        AS qty_ordered,
    coalesce(r.qty_good::numeric, 0)                              AS qty_good,
    coalesce(r.qty_scrapped_or_rejected::numeric, 0)              AS qty_scrapped_or_rejected,
    coalesce(nullif(trim(r.scrap_reason), ''), 'No scrap')        AS scrap_reason,
    r.scheduled_start::timestamp::date                            AS scheduled_start,
    r.scheduled_end::timestamp::date                              AS scheduled_end,
    r.actual_start::timestamp::date                               AS actual_start,
    r.actual_end::timestamp::date                                 AS actual_end,
    coalesce(r.actual_resource_hrs::numeric, 0)                   AS actual_resource_hrs,
    coalesce(r.planned_cost::numeric, 0)                          AS planned_cost,
    coalesce(r.actual_cost::numeric, 0)                           AS actual_cost,
    r.modified_date::timestamp                                    AS modified_date,
    r.partner_id::numeric::int                                    AS partner_id,
    trim(r.territory)                                             AS territory,
    upper(trim(r.country_code))                                   AS country_code,
    CASE upper(trim(r.country_code))
        WHEN 'US' THEN 'United States' WHEN 'CA' THEN 'Canada' WHEN 'FR' THEN 'France'
        WHEN 'DE' THEN 'Germany' WHEN 'AU' THEN 'Australia' WHEN 'GB' THEN 'United Kingdom'
        ELSE 'Unknown' END                                        AS country_name,
    trim(r.territory_group)                                       AS territory_group,
    upper(trim(r.ship_method))                                    AS ship_method,
    CASE upper(trim(r.ship_method))
        WHEN 'OVERSEAS - DELUXE'  THEN 'SEA'
        WHEN 'CARGO TRANSPORT 5'  THEN 'CARGO'
        WHEN 'OVERNIGHT J-FAST'   THEN 'AIR'
        WHEN 'ZY - EXPRESS'       THEN 'EXPRESS'
        WHEN 'XRQ - TRUCK GROUND' THEN 'ROAD'
        ELSE 'UNKNOWN' END                                        AS transport_mode,
    CASE WHEN r.process_type = 'PURCHASING' THEN
        CASE r.order_status WHEN '1' THEN 'Pending' WHEN '2' THEN 'Approved'
             WHEN '3' THEN 'Rejected' WHEN '4' THEN 'Complete' ELSE 'Unknown' END
         WHEN r.process_type = 'SHIPMENT' THEN
        CASE r.order_status WHEN '5' THEN 'Shipped' WHEN '6' THEN 'Cancelled' ELSE 'In process' END
    END                                                           AS order_status,
    (r.online_order_flag = '1')                                   AS is_online_order,
    coalesce(r.unit_price::numeric, 0)                            AS unit_price,
    coalesce(r.unit_price_discount::numeric, 0)                   AS unit_price_discount,
    coalesce(r.line_amount::numeric, 0)                           AS line_amount,
    coalesce(r.header_freight::numeric, 0)                        AS header_freight,
    nullif(r.header_subtotal::numeric, 0)                         AS header_subtotal,
    trim(r.partner_name)                                          AS vendor_name,
    r.vendor_credit_rating::int                                   AS credit_rating,
    CASE r.vendor_credit_rating WHEN '1' THEN 'Superior' WHEN '2' THEN 'Excellent'
        WHEN '3' THEN 'Above average' WHEN '4' THEN 'Average' WHEN '5' THEN 'Below average'
        ELSE 'Unknown' END                                        AS credit_rating_desc,
    (r.vendor_preferred_flag = '1')                               AS is_preferred_vendor,
    r.vendor_avg_lead_time_days::numeric::int                     AS vendor_avg_lead_time,
    r.vendor_standard_price::numeric                              AS vendor_standard_price,
    coalesce(r.qty_received::numeric, 0)                          AS qty_received,
    upper(trim(r.product_number))                                 AS product_number,
    trim(r.product_name)                                          AS product_name,
    CASE WHEN r.product_category IS NOT NULL THEN trim(r.product_subcategory)
         WHEN r.make_flag = '1' THEN 'Subassembly (In-house)' ELSE 'Raw Material' END
                                                                  AS product_subcategory,
    CASE WHEN r.product_category IS NOT NULL THEN trim(r.product_category)
         WHEN r.make_flag = '1' THEN 'Subassembly (In-house)' ELSE 'Raw Material' END
                                                                  AS product_category,
    CASE r.make_flag WHEN '1' THEN 'MAKE' WHEN '0' THEN 'BUY' ELSE 'N/A' END AS make_or_buy,
    coalesce(r.standard_cost::numeric, 0)                         AS standard_cost,
    coalesce(r.list_price::numeric, 0)                            AS list_price,
    (r.is_export = 'True')                                        AS is_export,
    (trim(r.product_category) IN ('Components', 'Accessories'))   AS is_service_part,
    r.batch_id
FROM stg.integrated_raw r;
