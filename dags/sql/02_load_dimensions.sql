-- =====================================================================
-- STEP 3: TRANSFORM + LOAD the dimension tables (full load of small master data)
--
-- "UPSERT" = INSERT ... ON CONFLICT DO UPDATE
--   new id      -> insert a row
--   existing id -> update the row
-- Running it twice never creates duplicates  ->  IDEMPOTENT.
-- =====================================================================

-- Customers: clean the messy city names on the way in
--   ' mumbai '  -> 'Mumbai'      (trim spaces, fix capitals)
--   'Bangalore' -> 'Bengaluru'   (same city, two spellings -> one)
INSERT INTO dw.dim_customer (customer_id, customer_name, city)
SELECT
    UPPER(TRIM(customer_id)),
    TRIM(customer_name),
    CASE WHEN INITCAP(TRIM(city)) = 'Bangalore' THEN 'Bengaluru'
         ELSE INITCAP(TRIM(city))
    END
FROM staging.customers_raw
ON CONFLICT (customer_id) DO UPDATE
    SET customer_name = EXCLUDED.customer_name,
        city          = EXCLUDED.city;


INSERT INTO dw.dim_product (product_id, product_name, category, list_price)
SELECT UPPER(TRIM(product_id)), TRIM(product_name), TRIM(category), TRIM(list_price)::NUMERIC
FROM staging.products_raw
ON CONFLICT (product_id) DO UPDATE
    SET product_name = EXCLUDED.product_name,
        category     = EXCLUDED.category,
        list_price   = EXCLUDED.list_price;


INSERT INTO dw.dim_store (store_id, store_name, city)
SELECT UPPER(TRIM(store_id)), TRIM(store_name), INITCAP(TRIM(city))
FROM staging.stores_raw
ON CONFLICT (store_id) DO UPDATE
    SET store_name = EXCLUDED.store_name,
        city       = EXCLUDED.city;


-- Date dimension: one row for every day of 2026 (generated, not loaded from a file)
INSERT INTO dw.dim_date (date_key, day, month, month_name, year, day_name, is_weekend)
SELECT
    d::DATE,
    EXTRACT(DAY   FROM d),
    EXTRACT(MONTH FROM d),
    TRIM(TO_CHAR(d, 'Month')),
    EXTRACT(YEAR  FROM d),
    TRIM(TO_CHAR(d, 'Day')),
    EXTRACT(ISODOW FROM d) IN (6, 7)
FROM generate_series('2026-01-01'::DATE, '2026-12-31'::DATE, INTERVAL '1 day') AS d
ON CONFLICT (date_key) DO NOTHING;
