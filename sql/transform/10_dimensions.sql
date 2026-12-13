-- =====================================================================
-- TRANSFORM layer 2 + LOAD: conformed dimensions (idempotent, run every batch)
-- =====================================================================

-- dim_date: calendar 2022-01-01 .. 2026-12-31 (covers all source dates)
INSERT INTO dw.dim_date
SELECT to_char(d, 'YYYYMMDD')::int, d::date, extract(day FROM d), trim(to_char(d, 'Day')),
       extract(isodow FROM d), extract(isodow FROM d) IN (6, 7), extract(week FROM d),
       extract(month FROM d), trim(to_char(d, 'Month')), to_char(d, 'YYYY-MM'),
       extract(quarter FROM d), to_char(d, 'YYYY') || '-Q' || extract(quarter FROM d),
       extract(year FROM d)
FROM generate_series('2022-01-01'::date, '2026-12-31'::date, interval '1 day') d
ON CONFLICT (date_key) DO NOTHING;

-- SCD1 dimensions --------------------------------------------------------------
INSERT INTO dw.dim_location (work_center)
SELECT DISTINCT work_center FROM stg.v_clean WHERE work_center IS NOT NULL
ON CONFLICT (work_center) DO NOTHING;

INSERT INTO dw.dim_scrap_reason (scrap_reason, has_scrap)
SELECT DISTINCT scrap_reason, scrap_reason <> 'No scrap' FROM stg.v_clean
WHERE process_type = 'PRODUCTION' AND scrap_reason <> 'No scrap'
ON CONFLICT (scrap_reason) DO NOTHING;

INSERT INTO dw.dim_ship_method (ship_method, transport_mode)
SELECT DISTINCT ship_method, transport_mode FROM stg.v_clean WHERE ship_method IS NOT NULL
ON CONFLICT (ship_method) DO UPDATE SET transport_mode = EXCLUDED.transport_mode;

INSERT INTO dw.dim_territory (territory_name, country_code, country_name, territory_group, is_export)
SELECT DISTINCT territory, country_code, country_name, territory_group, country_code <> 'US'
FROM stg.v_clean WHERE territory IS NOT NULL
ON CONFLICT (territory_name) DO UPDATE
   SET country_code = EXCLUDED.country_code, country_name = EXCLUDED.country_name,
       territory_group = EXCLUDED.territory_group, is_export = EXCLUDED.is_export;

INSERT INTO dw.dim_customer (customer_id, customer_label)
SELECT DISTINCT partner_id, 'CUST-' || lpad(partner_id::text, 6, '0')
FROM stg.v_clean WHERE process_type = 'SHIPMENT' AND partner_id IS NOT NULL
ON CONFLICT (customer_id) DO NOTHING;

-- SCD2: dim_product ---------------------------------------------------------------
CREATE TEMP TABLE src_product ON COMMIT DROP AS
SELECT DISTINCT ON (product_id)
       product_id, product_number, product_name, product_subcategory, product_category,
       make_or_buy, is_service_part, standard_cost, list_price,
       md5(concat_ws('|', product_number, product_name, product_subcategory, product_category,
                     make_or_buy, standard_cost, list_price)) AS row_hash
FROM stg.v_clean ORDER BY product_id, modified_date DESC;

UPDATE dw.dim_product d SET valid_to = now(), is_current = FALSE         -- expire changed rows
FROM src_product s
WHERE d.product_id = s.product_id AND d.is_current AND d.row_hash <> s.row_hash;

INSERT INTO dw.dim_product (product_id, product_number, product_name, product_subcategory,
       product_category, make_or_buy, is_service_part, standard_cost, list_price, row_hash, valid_from)
SELECT s.product_id, s.product_number, s.product_name, s.product_subcategory, s.product_category,
       s.make_or_buy, coalesce(s.is_service_part, FALSE), s.standard_cost, s.list_price, s.row_hash,
       CASE WHEN EXISTS (SELECT 1 FROM dw.dim_product x WHERE x.product_id = s.product_id)
            THEN now() ELSE '2022-01-01'::timestamp END
FROM src_product s
WHERE NOT EXISTS (SELECT 1 FROM dw.dim_product d WHERE d.product_id = s.product_id AND d.is_current);

-- SCD2: dim_vendor ----------------------------------------------------------------
CREATE TEMP TABLE src_vendor ON COMMIT DROP AS
SELECT DISTINCT ON (partner_id)
       partner_id AS vendor_id, vendor_name, credit_rating, credit_rating_desc, is_preferred_vendor,
       md5(concat_ws('|', vendor_name, credit_rating, is_preferred_vendor)) AS row_hash
FROM stg.v_clean WHERE process_type = 'PURCHASING'
ORDER BY partner_id, modified_date DESC;

UPDATE dw.dim_vendor d SET valid_to = now(), is_current = FALSE
FROM src_vendor s
WHERE d.vendor_id = s.vendor_id AND d.is_current AND d.row_hash <> s.row_hash;

INSERT INTO dw.dim_vendor (vendor_id, vendor_name, credit_rating, credit_rating_desc, is_preferred,
       row_hash, valid_from)
SELECT s.vendor_id, s.vendor_name, s.credit_rating, s.credit_rating_desc, s.is_preferred_vendor, s.row_hash,
       CASE WHEN EXISTS (SELECT 1 FROM dw.dim_vendor x WHERE x.vendor_id = s.vendor_id)
            THEN now() ELSE '2022-01-01'::timestamp END
FROM src_vendor s
WHERE NOT EXISTS (SELECT 1 FROM dw.dim_vendor d WHERE d.vendor_id = s.vendor_id AND d.is_current);
